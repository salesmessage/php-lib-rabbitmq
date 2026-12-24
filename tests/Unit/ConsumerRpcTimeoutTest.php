<?php

namespace Salesmessage\LibRabbitMQ\Tests\Unit;

use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Queue\QueueManager;
use Illuminate\Queue\WorkerOptions;
use Mockery;
use Mockery\Adapter\Phpunit\MockeryPHPUnitIntegration;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\LoggerInterface;
use Salesmessage\LibRabbitMQ\Consumer;
use Salesmessage\LibRabbitMQ\Queue\Jobs\RabbitMQJob;
use Salesmessage\LibRabbitMQ\Queue\RabbitMQQueue;

/**
 * SWR-27032: a worker of a single queue whose connection stops answering exits instead of reading from it for good.
 */
class ConsumerRpcTimeoutTest extends TestCase
{
    use MockeryPHPUnitIntegration;

    public static function deliveryFailures(): array
    {
        return [
            'a message stops arriving halfway' => [new AMQPTimeoutException('no answer')],
            'missed heartbeat' => [new AMQPHeartbeatMissedException('Missed server heartbeat')],
        ];
    }

    #[DataProvider('deliveryFailures')]
    public function test_worker_whose_connection_stops_answering_exits_without_waiting_for_it_again(\Exception $failure): void
    {
        $steps = [];
        $channel = Mockery::mock(AMQPChannel::class);
        $channel->shouldReceive('basic_qos', 'basic_consume');
        $channel->shouldReceive('is_consuming')->andReturnTrue();
        $channel->shouldReceive('wait')->once()->andThrow($failure);
        $queue = Mockery::mock(RabbitMQQueue::class);
        $queue->shouldReceive('getChannel')->andReturn($channel);
        $queue->shouldReceive('getJobClass')->andReturn(RabbitMQJob::class);
        $queue->shouldReceive('dropConnection')->andReturnUsing(function () use (&$steps): void {
            $steps[] = 'drop connection';
        });
        $manager = Mockery::mock(QueueManager::class);
        $manager->shouldReceive('connection')->andReturn($queue);
        $exceptions = Mockery::mock(ExceptionHandler::class);
        $exceptions->shouldReceive('report')->once()->with($failure);

        $consumer = new class($manager, Mockery::mock(Dispatcher::class)->shouldIgnoreMissing(), $exceptions, fn () => false, Mockery::mock(LoggerInterface::class)) extends Consumer
        {
            protected function supportsAsyncSignals()
            {
                return false;
            }

            /** Never returns in production: it ends the process. */
            public function kill($status = 0, $options = null, $reason = null)
            {
                throw new ConsumerKilled;
            }
        };

        try {
            $consumer->daemon('rabbitmq', 'queue', new WorkerOptions(sleep: 0));
            $this->fail('The worker must exit.');
        } catch (ConsumerKilled) {
            $steps[] = 'exit';
        }

        $this->assertSame(['drop connection', 'exit'], $steps);
    }
}

class ConsumerKilled extends \Error {}
