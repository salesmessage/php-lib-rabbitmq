<?php

namespace Salesmessage\LibRabbitMQ\Tests\Unit\VhostsConsumers;

use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Queue\QueueManager;
use Illuminate\Queue\WorkerOptions;
use Mockery;
use Mockery\Adapter\Phpunit\MockeryPHPUnitIntegration;
use Mockery\MockInterface;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Salesmessage\LibRabbitMQ\Dto\ConsumeVhostsFiltersDto;
use Salesmessage\LibRabbitMQ\Mutex;
use Salesmessage\LibRabbitMQ\Queue\RabbitMQQueue;
use Salesmessage\LibRabbitMQ\Services\Deduplication\TransportLevel\DeduplicationService;
use Salesmessage\LibRabbitMQ\Services\DeliveryLimitService;
use Salesmessage\LibRabbitMQ\Services\FailedJobWriter;
use Salesmessage\LibRabbitMQ\Services\InternalStorageManager;
use Salesmessage\LibRabbitMQ\Services\Scheduler\VhostSchedulerInterface;
use Salesmessage\LibRabbitMQ\Tests\Mocks\TestBatchableJob;
use Salesmessage\LibRabbitMQ\Tests\Support\RecordsProcessedBatches;
use Salesmessage\LibRabbitMQ\VhostsConsumers\AbstractVhostsConsumer;
use Salesmessage\LibRabbitMQ\VhostsConsumers\DirectConsumer;
use Salesmessage\LibRabbitMQ\VhostsConsumers\QueueConsumer;

/**
 * SWR-27032: a worker whose connection stops answering exits, so that it is started again, instead of hanging.
 */
class VhostsConsumerRpcTimeoutTest extends TestCase
{
    use MockeryPHPUnitIntegration;

    private const VHOST = 'organization_1';

    private const QUEUE = 'queue';

    private RabbitMQQueue&MockInterface $queue;

    private VhostSchedulerInterface&MockInterface $scheduler;

    private InternalStorageManager&MockInterface $storage;

    private ExceptionHandler&MockInterface $exceptions;

    private AMQPChannel&MockInterface $channel;

    /** The socket was closed without waiting; kill() would otherwise wait for the silent connection again. */
    private bool $dropped = false;

    protected function setUp(): void
    {
        parent::setUp();

        $this->queue = Mockery::mock(RabbitMQQueue::class);
        $this->queue->shouldReceive('getConnectionName')->andReturn('rabbitmq_vhosts:'.self::VHOST);
        $this->queue->shouldReceive('dropConnection')->andReturnUsing(function (): void {
            $this->dropped = true;
        });
        $this->scheduler = Mockery::mock(VhostSchedulerInterface::class);
        $this->storage = Mockery::mock(InternalStorageManager::class);
        $this->storage->shouldNotReceive('removeVhost');
        $this->exceptions = Mockery::mock(ExceptionHandler::class);
        $this->channel = Mockery::mock(AMQPChannel::class);
        $this->channel->shouldReceive('basic_qos')->byDefault();
        $this->channel->shouldReceive('basic_cancel')->byDefault();
    }

    public static function channelFailures(): array
    {
        $timeout = new AMQPTimeoutException('The connection timed out after 10 sec while awaiting incoming data');

        return [
            'no answer, basic_get' => [DirectConsumer::class, $timeout],
            'no answer, basic_consume' => [QueueConsumer::class, $timeout],
            'cannot connect' => [DirectConsumer::class, new AMQPIOException('Unable to connect (Connection refused)')],
        ];
    }

    #[DataProvider('channelFailures')]
    public function test_worker_that_cannot_open_a_channel_exits_and_leaves_the_vhost_for_later(string $class, \Exception $failure): void
    {
        $this->queue->shouldReceive('getChannel')->with(true)->once()->andThrow($failure);
        $this->exceptions->shouldReceive('report')->once()->with($failure);
        // Marked as just taken: otherwise every restarted worker would begin with the same vhost.
        $this->scheduler->shouldReceive('reserve')->once()->with('g', self::VHOST, self::QUEUE);

        $this->diesAfterDroppingItsConnection($this->consumer($class));
    }

    public function test_worker_whose_prefetch_setting_gets_no_answer_exits(): void
    {
        $this->queue->shouldReceive('getChannel')->with(true)->once()->andReturn($this->channel);
        $this->channel->shouldReceive('basic_qos')->once()->andThrow(new AMQPTimeoutException('no answer'));
        $this->exceptions->shouldReceive('report')->once();
        $this->scheduler->shouldReceive('reserve')->once();

        $this->diesAfterDroppingItsConnection($this->consumer(DirectConsumer::class));
    }

    public function test_worker_whose_subscription_gets_no_answer_exits(): void
    {
        $this->queue->shouldReceive('getChannel')->with(true)->once()->andReturn($this->channel);
        $this->channel->shouldReceive('basic_consume')->once()->andThrow(new AMQPTimeoutException('no answer'));
        $this->exceptions->shouldReceive('report')->once();
        $this->scheduler->shouldReceive('reserve')->once();

        $this->diesAfterDroppingItsConnection($this->consumer(QueueConsumer::class));
    }

    public function test_worker_whose_read_gets_no_answer_exits_without_processing_the_previous_message_again(): void
    {
        $consumer = $this->consumer(DirectConsumer::class);
        $this->consumesThenFails(new AMQPTimeoutException('no answer'));

        try {
            $this->runDaemon($consumer);
            $this->fail('The worker must exit.');
        } catch (WorkerKilled) {
        }

        $this->assertSame([], $consumer->processedBatches);
        $this->assertTrue($this->dropped);
        $this->assertCount(1, array_merge(...array_values((new \ReflectionProperty($consumer, 'batchMessages'))->getValue($consumer))));
    }

    public static function deliveryFailures(): array
    {
        return [
            'a message stops arriving halfway' => [new AMQPTimeoutException('no answer')],
            'missed heartbeat' => [new AMQPHeartbeatMissedException('Missed server heartbeat')],
        ];
    }

    #[DataProvider('deliveryFailures')]
    public function test_subscribed_worker_whose_connection_stops_answering_exits(\Exception $failure): void
    {
        $this->queue->shouldReceive('getChannel')->with(true)->once()->andReturn($this->channel);
        $this->scheduler->shouldReceive('reserve');
        $this->channel->shouldReceive('basic_consume');
        $this->channel->shouldReceive('is_consuming')->andReturnTrue();
        $this->channel->shouldReceive('wait')->once()->andThrow($failure);
        $this->exceptions->shouldReceive('report')->once()->with($failure);

        $this->diesAfterDroppingItsConnection($this->consumer(QueueConsumer::class));
    }

    public function test_worker_leaves_a_connection_that_does_not_answer_the_close_of_its_channel(): void
    {
        $consumer = $this->consumer(DirectConsumer::class);
        $this->setProperty($consumer, 'channel', $this->channel);
        $this->setProperty($consumer, 'connection', $this->queue);
        $this->channel->shouldReceive('close')->once()->andThrow(new AMQPTimeoutException('no answer'));
        $this->queue->shouldReceive('getChannel')->with(true)->once()->andReturnUsing(function (): AMQPChannel {
            $this->assertTrue($this->dropped);

            return $this->channel;
        });

        $this->assertSame($this->queue, (new \ReflectionMethod($consumer, 'initConnection'))->invoke($consumer));
    }

    public function test_message_read_before_a_failed_read_is_processed_once(): void
    {
        $consumer = $this->consumer(DirectConsumer::class);
        $this->consumesThenFails(new \RuntimeException('a failure that does not stop the worker'), $consumer);

        $this->runDaemon($consumer);

        $this->assertSame([[1]], $consumer->processedBatches);
    }

    /** One message, then the failure; $consumer reaches --max-time during the failed read. */
    private function consumesThenFails(\Throwable $failure, ?AbstractVhostsConsumer $consumer = null): void
    {
        $this->queue->shouldReceive('getChannel')->with(true)->andReturn($this->channel);
        $this->scheduler->shouldReceive('reserve');
        $this->exceptions->shouldReceive('report')->once();
        $reads = 0;
        $this->channel->shouldReceive('basic_get')->andReturnUsing(function () use (&$reads, $failure, $consumer): ?AMQPMessage {
            $reads++;
            if ($reads === 1) {
                return $this->message();
            }
            if ($consumer !== null) {
                $this->setProperty($consumer, 'workerOptions', new WorkerOptions(memory: 1024, sleep: 0, maxTime: 1));
                $this->setProperty($consumer, 'startTime', hrtime(true) / 1e9 - 10);
            }

            throw $failure;
        });
    }

    private function message(): AMQPMessage
    {
        $message = new AMQPMessage(json_encode(['data' => ['commandName' => TestBatchableJob::class]]));
        $message->setChannel($this->channel);
        $message->setDeliveryInfo(1, false, '', self::QUEUE);

        return $message;
    }

    /**
     * @param  class-string<AbstractVhostsConsumer>  $class
     */
    private function consumer(string $class): AbstractVhostsConsumer
    {
        $manager = Mockery::mock(QueueManager::class);
        $manager->shouldReceive('connection')->andReturn($this->queue);
        $deliveryLimit = Mockery::mock(DeliveryLimitService::class);
        $deliveryLimit->shouldReceive('isAllowed')->andReturnTrue();
        $events = Mockery::mock(Dispatcher::class);
        $events->shouldReceive('dispatch');

        $arguments = [
            $this->storage,
            Mockery::mock(LoggerInterface::class)->shouldIgnoreMissing(),
            $manager,
            $events,
            $this->exceptions,
            fn () => false,
            Mockery::mock(DeduplicationService::class),
            $deliveryLimit,
            Mockery::mock(FailedJobWriter::class),
        ];
        $consumer = $class === DirectConsumer::class
            ? new class(...$arguments) extends DirectConsumer
            {
                use DiesWhenKilled, RecordsProcessedBatches;
            }
        : new class(...$arguments) extends QueueConsumer
        {
            use DiesWhenKilled, RecordsProcessedBatches;
        };
        $consumer->setFiltersDto(new ConsumeVhostsFiltersDto('g', [], '', [], ''));
        $consumer->setScheduler($this->scheduler);
        $consumer->setBatchSize(10);
        $consumer->setConsumerTag('tag');

        foreach ([
            'connectionMutex' => new Mutex(false),
            'workerOptions' => new WorkerOptions(memory: 1024, sleep: 0),
            'startTime' => hrtime(true) / 1e9,
            'configConnectionName' => 'rabbitmq_vhosts',
            'currentVhostName' => self::VHOST,
            'currentQueueName' => self::QUEUE,
        ] as $property => $value) {
            $this->setProperty($consumer, $property, $value);
        }

        return $consumer;
    }

    private function diesAfterDroppingItsConnection(AbstractVhostsConsumer $consumer): void
    {
        try {
            $this->runDaemon($consumer);
            $this->fail('The worker must exit.');
        } catch (WorkerKilled) {
        }

        $this->assertTrue($this->dropped);
    }

    private function setProperty(object $object, string $property, mixed $value): void
    {
        (new \ReflectionProperty($object, $property))->setValue($object, $value);
    }

    private function runDaemon(AbstractVhostsConsumer $consumer): void
    {
        (new \ReflectionMethod($consumer, 'vhostDaemon'))->invoke($consumer, 'rabbitmq_vhosts', new WorkerOptions(memory: 1024, sleep: 0));
    }
}

class WorkerKilled extends \Error {}

/** kill() never returns in production: it ends the process. */
trait DiesWhenKilled
{
    public function kill($status = 0, $options = null, $reason = null)
    {
        throw new WorkerKilled;
    }

    protected function log(string $message, array $data = [], string $logType = 'info'): void {}
}
