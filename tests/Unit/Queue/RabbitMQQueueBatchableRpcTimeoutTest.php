<?php

namespace Salesmessage\LibRabbitMQ\Tests\Unit\Queue;

use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use Illuminate\Events\CallQueuedListener;
use Illuminate\Support\Carbon;
use Mockery;
use Mockery\Adapter\Phpunit\MockeryPHPUnitIntegration;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPRuntimeException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\IO\AbstractIO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Salesmessage\LibRabbitMQ\Contracts\RabbitMQConsumable;
use Salesmessage\LibRabbitMQ\Queue\QueueConfigFactory;
use Salesmessage\LibRabbitMQ\Queue\RabbitMQQueue;
use Salesmessage\LibRabbitMQ\Queue\RabbitMQQueueBatchable;
use Salesmessage\LibRabbitMQ\Services\GroupsService;
use Salesmessage\LibRabbitMQ\Services\InternalStorageManager;
use Salesmessage\LibRabbitMQ\Services\Lock\LockService;
use Salesmessage\LibRabbitMQ\Services\VhostsService;

/**
 * SWR-27032: a connection that stays open but whose peer no longer answers. Every call that needs a reply waits for
 * the RPC timeout; a new connection is the only way out, and a message already written must not go out twice.
 */
class RabbitMQQueueBatchableRpcTimeoutTest extends TestCase
{
    use MockeryPHPUnitIntegration;

    private const LISTENER = 'App\\Listeners\\SendHubSpotTimelineEvent';

    private const QUEUE = 'hubspot-listener';

    private Container $container;

    private int $generation = 1;

    /** @var list<int> connections (counted from 1) that answer nothing */
    private array $silent = [];

    /** @var list<int> connections that open channels but do not answer a queue declaration */
    private array $silentOnDeclare = [];

    private bool $confirmNeverArrives = false;

    private bool $readNeverAnswered = false;

    /** php-amqplib reports a wait without a reply as a missed heartbeat when it received nothing for 2 x heartbeat. */
    private bool $reportsMissedHeartbeat = false;

    private bool $connected = true;

    /** @var list<int> connections whose peer closes them on the next channel */
    private array $closedByPeer = [];

    /** @var list<int> reconnects (counted from 1) that fail */
    private array $refused = [];

    private ?\Exception $reconnectFailure = null;

    private int $reconnects = 0;

    private ?\Throwable $writeFailure = null;

    /** @var array<int, true> */
    private array $closedChannels = [];

    /** @var list<string|null> the jobs written, in order */
    private array $writtenJobs = [];

    /** How many times the publisher waited for the whole RPC timeout. */
    private int $waits = 0;

    private int $openChannels = 0;

    private int $channels = 0;

    private float $lastActivity;

    /** @var list<int> the connection each message was written to */
    private array $writtenTo = [];

    protected function setUp(): void
    {
        parent::setUp();

        Carbon::setTestNow(Carbon::parse('2026-12-24 12:00:00'));
        $this->idleFor(1);

        $this->container = new Container;
        $this->container->instance('config', new Repository([]));
        $this->container->instance(InternalStorageManager::class, Mockery::mock(InternalStorageManager::class));
        $this->container->instance(GroupsService::class, Mockery::mock(GroupsService::class));
        $this->container->instance(VhostsService::class, Mockery::mock(VhostsService::class));
        $this->container->instance(LockService::class, Mockery::mock(LockService::class));
        $this->container->instance(LoggerInterface::class, Mockery::spy(LoggerInterface::class));
        Container::setInstance($this->container);
    }

    protected function tearDown(): void
    {
        Carbon::setTestNow();
        Container::setInstance(null);

        parent::tearDown();
    }

    public static function publishPaths(): array
    {
        $payload = json_encode(['displayName' => self::LISTENER, 'id' => 'job-id']);

        return [
            'push' => [fn (RabbitMQQueueBatchable $queue) => $queue->push(new CallQueuedListener(self::LISTENER, 'handle', []), '', self::QUEUE)],
            'pushRaw' => [fn (RabbitMQQueueBatchable $queue) => $queue->pushRaw($payload, self::QUEUE)],
            'bulk' => [fn (RabbitMQQueueBatchable $queue) => $queue->bulk([new CallQueuedListener(self::LISTENER, 'handle', [])], '', self::QUEUE)],
            'laterRaw with a delay' => [fn (RabbitMQQueueBatchable $queue) => $queue->laterRaw(30, $payload, self::QUEUE)],
        ];
    }

    #[DataProvider('publishPaths')]
    public function test_publish_on_an_idle_connection_that_stopped_answering_goes_out_on_a_new_one(callable $publish): void
    {
        $queue = $this->queue();
        $publish($queue);
        $this->writtenTo = [];
        $this->idleFor(45);
        $this->silent = [1];

        $publish($queue);

        $this->assertSame([2], $this->writtenTo);
        $this->assertSame(1, $this->waits);
    }

    #[DataProvider('publishPaths')]
    public function test_publish_whose_queue_declaration_gets_no_answer_goes_out_on_a_new_connection(callable $publish): void
    {
        $this->silentOnDeclare = [1];

        $publish($this->queue());

        $this->assertSame([2], $this->writtenTo);
    }

    public static function silentConnections(): array
    {
        return [
            'in use' => [1, false],
            'idle, checked before the publish' => [45, false],
            'in use, nothing received for long' => [1, true],
            'idle, nothing received for long' => [45, true],
        ];
    }

    #[DataProvider('silentConnections')]
    public function test_publish_gives_up_after_two_new_connections_that_do_not_answer_either(int $idleSeconds, bool $reportsMissedHeartbeat): void
    {
        $this->reportsMissedHeartbeat = $reportsMissedHeartbeat;
        $this->silent = [1, 2, 3, 4, 5];
        $this->idleFor($idleSeconds);

        try {
            self::publishPaths()['push'][0]($this->queue());
            $this->fail('A publish that got no answer must throw.');
        } catch (AMQPTimeoutException) {
        }

        $this->assertSame(3, $this->waits);
        $this->assertSame(3, $this->generation);
        $this->assertSame([], $this->writtenTo);
    }

    #[DataProvider('silentConnections')]
    public function test_number_of_new_connections_is_configurable(int $idleSeconds, bool $reportsMissedHeartbeat): void
    {
        $this->reportsMissedHeartbeat = $reportsMissedHeartbeat;
        $this->silent = [1, 2, 3, 4, 5];
        $this->idleFor($idleSeconds);

        try {
            self::publishPaths()['push'][0]($this->queue(['rpc_timeout_reconnects' => 0]));
            $this->fail('A publish that got no answer must throw.');
        } catch (AMQPTimeoutException) {
        }

        $this->assertSame(1, $this->waits);
        $this->assertSame(1, $this->generation);
    }

    public function test_next_publish_does_not_use_the_connection_a_publish_gave_up_on(): void
    {
        $queue = $this->queue();
        $publish = self::publishPaths()['push'][0];
        $this->silent = [1, 2, 3];
        try {
            $publish($queue);
            $this->fail('A publish that got no answer must throw.');
        } catch (AMQPTimeoutException) {
        }
        $this->silent = [];

        $publish($queue);

        $this->assertSame([4], $this->writtenTo);
    }

    #[DataProvider('missingConfirms')]
    public function test_message_whose_confirm_never_arrives_is_not_sent_again(bool $reportsMissedHeartbeat): void
    {
        $this->confirmNeverArrives = true;
        $this->reportsMissedHeartbeat = $reportsMissedHeartbeat;

        $this->publishFails($this->queue(), new RpcTimeoutTestConfirmedJob);

        $this->assertSame([1], $this->writtenTo);
    }

    public static function missingConfirms(): array
    {
        return ['timeout' => [false], 'reported as a missed heartbeat' => [true]];
    }

    public function test_publish_after_a_missing_confirm_leaves_a_connection_that_no_longer_answers(): void
    {
        $queue = $this->queue();
        $this->confirmNeverArrives = true;
        $this->publishFails($queue, new RpcTimeoutTestConfirmedJob);
        $this->silent = [1];
        $this->writtenTo = [];

        self::publishPaths()['push'][0]($queue);

        $this->assertSame([2], $this->writtenTo);
    }

    public function test_publish_after_a_late_confirm_keeps_the_connection_a_consumer_may_share(): void
    {
        $queue = $this->queue();
        $this->confirmNeverArrives = true;
        $this->publishFails($queue, new RpcTimeoutTestConfirmedJob);

        self::publishPaths()['push'][0]($queue);

        $this->assertSame([1, 1], $this->writtenTo);
        $this->assertTrue($this->connected);
    }

    public function test_batch_whose_write_timed_out_is_not_sent_with_the_next_one(): void
    {
        $queue = $this->queue();
        $this->writeFailure = AMQPTimeoutException::writeTimeout(10);
        try {
            $queue->bulk([new CallQueuedListener('First', 'handle', [])], '', self::QUEUE);
            $this->fail('A write timeout must throw.');
        } catch (AMQPTimeoutException) {
        }

        $queue->bulk([new CallQueuedListener('Second', 'handle', [])], '', self::QUEUE);

        $this->assertSame(['Second'], $this->writtenJobs);
        $this->assertSame([2], $this->writtenTo);
    }

    public function test_publish_is_sent_again_when_the_check_before_the_write_finds_the_connection_dead(): void
    {
        // The same exception as a wait without a reply, but nothing was written.
        $this->writeFailure = new AMQPHeartbeatMissedException('Missed server heartbeat');

        self::publishPaths()['push'][0]($this->queue());

        $this->assertSame([2], $this->writtenTo);
    }

    public function test_publish_fails_when_no_reconnect_can_connect(): void
    {
        $this->silent = [1];
        $this->refused = [1, 2, 3, 4];

        try {
            self::publishPaths()['push'][0]($this->queue());
            $this->fail('A publish without a connection must throw.');
        } catch (AMQPIOException) {
        }

        $this->assertSame(2, $this->reconnects);
    }

    public function test_timeouts_do_not_use_up_the_retries_after_a_closed_connection(): void
    {
        $this->silent = [1, 2];
        $this->closedByPeer = [3];

        $this->queue()->getChannel(true);

        $this->assertSame(4, $this->generation);
    }

    public static function failingReconnects(): array
    {
        return [
            'cannot connect' => [new AMQPIOException('stream_socket_client(): Unable to connect (Connection refused)')],
            'no answer to the handshake' => [new AMQPTimeoutException('The connection timed out after 3 sec while awaiting incoming data')],
            'closed by a proxy during the handshake' => [new AMQPConnectionClosedException('Broken pipe or closed connection')],
        ];
    }

    #[DataProvider('failingReconnects')]
    public function test_reconnect_that_fails_after_a_timeout_is_tried_again(\Exception $failure): void
    {
        $this->silent = [1];
        $this->refused = [1];
        $this->reconnectFailure = $failure;

        self::publishPaths()['push'][0]($this->queue());

        $this->assertSame([2], $this->writtenTo);
        $this->assertSame(2, $this->reconnects);
    }

    #[DataProvider('failingReconnects')]
    public function test_reconnect_that_fails_after_a_closed_connection_is_tried_again(\Exception $failure): void
    {
        $this->closedByPeer = [1];
        $this->refused = [1, 2];
        $this->reconnectFailure = $failure;

        self::publishPaths()['push'][0]($this->queue());

        $this->assertSame([2], $this->writtenTo);
        $this->assertSame(3, $this->reconnects);
    }

    public function test_reconnect_that_fails_after_the_idle_check_found_the_connection_closed_is_tried_again(): void
    {
        $this->idleFor(45);
        $this->closedByPeer = [1];
        $this->refused = [1, 2];

        self::publishPaths()['push'][0]($this->queue());

        $this->assertSame([2], $this->writtenTo);
    }

    public function test_worker_is_not_told_that_its_vhost_failed_when_a_proxy_closes_the_handshakes(): void
    {
        // An AMQPConnectionClosedException would take the vhost out of the index.
        $this->silent = [1];
        $this->refused = [1, 2, 3, 4];
        $this->reconnectFailure = new AMQPConnectionClosedException('Broken pipe or closed connection');

        $this->expectException(AMQPTimeoutException::class);
        $this->queue()->getChannel(true);
    }

    public function test_worker_is_told_that_its_vhost_failed_when_the_broker_says_so_in_the_handshake(): void
    {
        $this->silent = [1];
        $this->refused = [1];
        $this->reconnectFailure = new AMQPConnectionClosedException("NOT_ALLOWED - access to vhost 'organization_1' refused for user 'u': vhost 'organization_1' is down", 530);

        $this->expectExceptionObject($this->reconnectFailure);
        $this->queue()->getChannel(true);
    }

    public static function queueClasses(): array
    {
        return [[RabbitMQQueueBatchable::class], [RabbitMQQueue::class]];
    }

    /** @param class-string<RabbitMQQueue> $class */
    #[DataProvider('queueClasses')]
    public function test_confirm_that_never_arrives_does_not_fail_the_next_confirmed_publish(string $class): void
    {
        $queue = $this->queue(class: $class);
        $this->confirmNeverArrives = true;
        $this->publishFails($queue, new RpcTimeoutTestConfirmedJob);

        $queue->push(new RpcTimeoutTestConfirmedJob, '', self::QUEUE);

        $this->assertSame([1, 1], $this->writtenTo);
    }

    public function test_missing_confirms_do_not_pile_up_channels_on_a_connection_that_answers(): void
    {
        $queue = $this->queue();
        $this->confirmNeverArrives = true;
        $this->publishFails($queue, new RpcTimeoutTestConfirmedJob);
        $openChannels = $this->openChannels;

        $this->confirmNeverArrives = true;
        $this->publishFails($queue, new RpcTimeoutTestConfirmedJob);

        $this->assertSame($openChannels, $this->openChannels);
        $this->assertSame([1, 1], $this->writtenTo);
    }

    private function publishFails(RabbitMQQueue $queue, object $job): void
    {
        try {
            $queue->push($job, '', self::QUEUE);
            $this->fail('A publish without its confirm must throw.');
        } catch (AMQPTimeoutException) {
        }
        $this->confirmNeverArrives = false;
    }

    public function test_worker_opens_its_channel_on_a_new_connection_when_the_old_one_stopped_answering(): void
    {
        $this->silent = [1, 2];

        $this->queue()->getChannel(true);

        $this->assertSame(3, $this->generation);
        $this->assertSame(2, $this->waits);
    }

    public function test_worker_reading_a_queue_that_gets_no_answer_reports_a_lost_connection(): void
    {
        $this->readNeverAnswered = true;

        // The phrase Laravel's worker restarts on.
        $this->expectException(AMQPRuntimeException::class);
        $this->expectExceptionMessage('Lost connection');
        try {
            $this->queue()->pop(self::QUEUE);
        } finally {
            $this->assertFalse($this->connected);
        }
    }

    private function idleFor(int $seconds): void
    {
        $this->lastActivity = Carbon::now()->getPreciseTimestamp() / 1_000_000 - $seconds;
    }

    /**
     * @template T of RabbitMQQueue
     *
     * @param  class-string<T>  $class
     * @return T
     */
    private function queue(array $options = [], string $class = RabbitMQQueueBatchable::class): RabbitMQQueue
    {
        $queue = new $class(QueueConfigFactory::make(['options' => $options]));
        $queue->setContainer($this->container);
        $queue->setConnectionName('rabbitmq_cluster:vhost:organization_1');
        $queue->setConnection($this->fakeConnection());

        return $queue;
    }

    private function noAnswer(): never
    {
        $this->waits++;

        if ($this->reportsMissedHeartbeat) {
            $this->connected = false;

            throw new AMQPHeartbeatMissedException('Missed server heartbeat');
        }

        throw new AMQPTimeoutException('The connection timed out after 10 sec while awaiting incoming data');
    }

    /** Stays "connected" for php-amqplib while the peer is silent. */
    private function fakeConnection(): AbstractConnection
    {
        $io = Mockery::mock(AbstractIO::class);
        $io->shouldReceive('close')->andReturnUsing(function (): void {
            $this->lastActivity = 0;
        });

        $connection = Mockery::mock(AbstractConnection::class);
        $connection->channels = [];
        $connection->shouldReceive('getIO')->andReturn($io);
        $connection->shouldReceive('select')->andReturnUsing(function (): never {
            // php-amqplib finds the socket closed and marks the connection and its channels closed.
            $this->connected = false;
            $this->closedChannels = array_fill_keys(range(1, $this->channels), true);
            $this->openChannels = 0;

            throw new AMQPConnectionClosedException('Broken pipe or closed connection');
        });
        $connection->shouldReceive('isConnected')->andReturnUsing(fn () => $this->connected);
        $connection->shouldReceive('getServerProperties')->andReturn(['product' => 'AMQProxy']);
        $connection->shouldReceive('getHeartbeat')->andReturn(30);
        $connection->shouldReceive('getLastActivity')->andReturnUsing(fn () => $this->lastActivity);
        $connection->shouldReceive('reconnect')->andReturnUsing(function (): void {
            // php-amqplib closes a live connection first, waiting for Channel.CloseOk of each open channel.
            if ($this->connected && in_array($this->generation, [...$this->silent, ...$this->silentOnDeclare], true)) {
                $this->waits += $this->openChannels;
            }
            $this->reconnects++;
            if (in_array($this->reconnects, $this->refused, true)) {
                $this->connected = false;

                throw $this->reconnectFailure ?? new AMQPIOException('stream_socket_client(): Unable to connect (Connection refused)');
            }
            $this->openChannels = 0;
            $this->connected = true;
            $this->generation++;
            $this->idleFor(0);
        });
        $connection->shouldReceive('channel')->andReturnUsing(function (): AMQPChannel {
            if (in_array($this->generation, $this->closedByPeer, true)) {
                $this->connected = false;

                throw new AMQPConnectionClosedException('Broken pipe or closed connection');
            }
            if (in_array($this->generation, $this->silent, true)) {
                $this->noAnswer();
            }

            return $this->fakeChannel($this->generation);
        });

        return $connection;
    }

    private function fakeChannel(int $generation): AMQPChannel
    {
        $id = ++$this->channels;
        $this->openChannels++;
        $buffer = [];
        $write = function (AMQPMessage ...$messages) use ($generation): void {
            if ($failure = $this->writeFailure) {
                $this->writeFailure = null;
                if ($failure instanceof AMQPHeartbeatMissedException) {
                    $this->lastActivity = 0;
                    $this->connected = false;
                }

                throw $failure;
            }
            $this->writtenTo[] = $generation;
            foreach ($messages as $message) {
                $this->writtenJobs[] = json_decode($message->getBody(), true)['displayName'] ?? null;
            }
        };

        $channel = Mockery::mock(AMQPChannel::class)->shouldIgnoreMissing();
        $channel->shouldReceive('is_open')->andReturnUsing(fn () => ! isset($this->closedChannels[$id]));
        $channel->shouldReceive('close')->andReturnUsing(function () use ($id): void {
            $this->openChannels--;
            $this->closedChannels[$id] = true;
        });
        $channel->shouldReceive('queue_declare')->andReturnUsing(function (string $name) use ($generation): array {
            if (in_array($generation, $this->silentOnDeclare, true)) {
                $this->noAnswer();
            }

            return [$name, 0, 0];
        });
        $channel->shouldReceive('basic_get')->andReturnUsing(fn () => $this->readNeverAnswered ? $this->noAnswer() : null);
        $channel->shouldReceive('basic_publish')->andReturnUsing(fn (AMQPMessage $message) => $write($message));
        $channel->shouldReceive('batch_basic_publish')->andReturnUsing(function (AMQPMessage $message) use (&$buffer): void {
            $buffer[] = $message;
        });
        // php-amqplib empties its batch only after a successful write.
        $channel->shouldReceive('publish_batch')->andReturnUsing(function () use (&$buffer, $write): void {
            $write(...$buffer);
            $buffer = [];
        });
        // php-amqplib waits until every message published on the channel is confirmed, not only the last one.
        $hasUnconfirmed = false;
        $channel->shouldReceive('wait_for_pending_acks_returns')->andReturnUsing(function () use (&$hasUnconfirmed): void {
            $hasUnconfirmed = $hasUnconfirmed || $this->confirmNeverArrives;
            if ($hasUnconfirmed) {
                $this->noAnswer();
            }
        });

        return $channel;
    }
}

class RpcTimeoutTestConfirmedJob implements RabbitMQConsumable
{
    public function isDuplicated(): bool
    {
        return false;
    }

    public function getQueueType(): string
    {
        return RabbitMQConsumable::MQ_TYPE_QUORUM;
    }

    public function shouldConfirmOnPublish(): bool
    {
        return true;
    }
}
