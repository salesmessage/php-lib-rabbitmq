<?php

namespace Salesmessage\LibRabbitMQ\Tests\Feature;

use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use Mockery;
use Mockery\Adapter\Phpunit\MockeryPHPUnitIntegration;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Salesmessage\LibRabbitMQ\Queue\Connection\ConnectionFactory;
use Salesmessage\LibRabbitMQ\Queue\QueueConfigFactory;
use Salesmessage\LibRabbitMQ\Queue\RabbitMQQueueBatchable;
use Salesmessage\LibRabbitMQ\Services\GroupsService;
use Salesmessage\LibRabbitMQ\Services\InternalStorageManager;
use Salesmessage\LibRabbitMQ\Services\Lock\LockService;
use Salesmessage\LibRabbitMQ\Services\VhostsService;

/**
 * Publishing through AMQProxy whose broker accepts connections and never answers (the `amqproxy-upstream-silent`
 * service in docker-compose.yml). The proxy completes the AMQP handshake itself and keeps sending heartbeats, but a
 * channel.open gets no reply (https://github.com/cloudamqp/amqproxy/issues/258).
 */
class AmqproxyUpstreamSilentTest extends TestCase
{
    use MockeryPHPUnitIntegration;

    private const RPC_TIMEOUT = 1.5;

    protected function tearDown(): void
    {
        Container::setInstance(null);

        parent::tearDown();
    }

    public function test_publish_fails_after_three_connections_got_no_answer(): void
    {
        $host = getenv('AMQPROXY_HOST') ?: getenv('HOST');
        $port = (int) getenv('AMQPROXY_SILENT_PORT');
        $socket = @fsockopen($host, $port, $errorCode, $errorMessage, 2);
        if ($socket === false) {
            $message = "AMQProxy is not running on $host:$port ($errorMessage): docker-compose up -d amqproxy-upstream-silent.";
            // In CI the service is started before the tests, so a missing proxy is a failure, not a skip.
            getenv('CI') ? $this->fail($message) : $this->markTestSkipped($message);
        }
        fclose($socket);

        $container = new Container;
        $container->instance('config', new Repository([]));
        $container->instance(InternalStorageManager::class, Mockery::mock(InternalStorageManager::class));
        $container->instance(GroupsService::class, Mockery::mock(GroupsService::class));
        $container->instance(VhostsService::class, Mockery::mock(VhostsService::class));
        $container->instance(LockService::class, Mockery::mock(LockService::class));
        $container->instance(LoggerInterface::class, Mockery::spy(LoggerInterface::class));
        Container::setInstance($container);

        $config = [
            'hosts' => [['host' => $host, 'port' => $port, 'user' => 'guest', 'password' => 'guest', 'vhost' => '/']],
            // Heartbeats arrive every 0.5 s: they must not extend the wait for the reply.
            'options' => ['heartbeat' => 1, 'rpc_timeout' => self::RPC_TIMEOUT],
        ];
        $queue = new RabbitMQQueueBatchable(QueueConfigFactory::make($config));
        $queue->setContainer($container);
        $queue->setConnectionName('rabbitmq:vhost:/');
        $connection = ConnectionFactory::make($config);
        $queue->setConnection($connection);

        $start = microtime(true);
        try {
            $queue->pushRaw(json_encode(['displayName' => 'AmqproxyUpstreamSilentJob', 'id' => 'job']), 'amqproxy-upstream-silent');
            $this->fail('Publishing to a broker that does not answer must throw.');
        } catch (AMQPTimeoutException) {
        }

        $elapsed = microtime(true) - $start;
        $this->assertGreaterThan(3 * self::RPC_TIMEOUT - 0.1, $elapsed);
        $this->assertLessThan(3 * self::RPC_TIMEOUT + 3, $elapsed);
        // Left closed, so that the next publish starts with a new connection.
        $this->assertFalse($connection->isConnected());
    }
}
