<?php

namespace Salesmessage\LibRabbitMQ;

use Exception;
use Illuminate\Container\Container;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Contracts\Queue\Factory as QueueManager;
use Illuminate\Queue\Worker;
use Illuminate\Queue\WorkerOptions;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Exception\AMQPRuntimeException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use Psr\Log\LoggerInterface;
use Salesmessage\LibRabbitMQ\Queue\Jobs\RabbitMQJob;
use Salesmessage\LibRabbitMQ\Queue\RabbitMQQueue;
use Salesmessage\LibRabbitMQ\Services\Deduplication\TransportLevel\DeduplicationService;
use Throwable;

class Consumer extends Worker
{
    /** @var Container */
    protected $container;

    /** @var string */
    protected $consumerTag;

    /** @var int */
    protected $prefetchSize;

    /** @var int */
    protected $maxPriority;

    /** @var int */
    protected $prefetchCount;

    /** @var AMQPChannel */
    protected $channel;

    protected $connection;

    /** @var object|null */
    protected $currentJob;

    public function __construct(
        QueueManager $manager,
        Dispatcher $events,
        ExceptionHandler $exceptions,
        callable $isDownForMaintenance,
        private LoggerInterface $logger,
        ?callable $resetScope = null,
    ) {
        parent::__construct($manager, $events, $exceptions, $isDownForMaintenance, $resetScope);
    }

    public function setContainer(Container $value): void
    {
        $this->container = $value;
    }

    public function setConsumerTag(string $value): void
    {
        $this->consumerTag = $value;
    }

    public function setMaxPriority(int $value): void
    {
        $this->maxPriority = $value;
    }

    public function setPrefetchSize(int $value): void
    {
        $this->prefetchSize = $value;
    }

    public function setPrefetchCount(int $value): void
    {
        $this->prefetchCount = $value;
    }

    /**
     * Listen to the given queue in a loop.
     *
     * @param  string  $connectionName
     * @param  string  $queue
     * @return int
     *
     * @throws Throwable
     */
    public function daemon($connectionName, $queue, WorkerOptions $options)
    {
        if ($this->supportsAsyncSignals()) {
            $this->listenForSignals();
        }

        $lastRestart = $this->getTimestampOfLastQueueRestart();

        [$startTime, $jobsProcessed] = [hrtime(true) / 1e9, 0];

        /** @var RabbitMQQueue $connection */
        $connection = $this->manager->connection($connectionName);

        $this->channel = $connection->getChannel();

        $this->channel->basic_qos(
            $this->prefetchSize,
            $this->prefetchCount,
            false
        );

        $jobClass = $connection->getJobClass();
        $arguments = [];
        if ($this->maxPriority) {
            $arguments['priority'] = ['I', $this->maxPriority];
        }

        $this->channel->basic_consume(
            $queue,
            $this->consumerTag,
            false,
            false,
            false,
            false,
            function (AMQPMessage $message) use ($connection, $options, $connectionName, $queue, $jobClass, &$jobsProcessed): void {
                $job = new $jobClass(
                    $this->container,
                    $connection,
                    $message,
                    $connectionName,
                    $queue
                );

                $this->currentJob = $job;

                if ($this->supportsAsyncSignals()) {
                    $this->registerTimeoutHandler($job, $options);
                }

                $jobsProcessed++;

                /** @var DeduplicationService $transportDedupService */
                $transportDedupService = $this->container->make(DeduplicationService::class);
                $transportDedupService->decorateWithDeduplication(
                    function () use ($job, $message, $connectionName, $queue, $options, $transportDedupService) {
                        $this->runJob($job, $connectionName, $options);
                        $this->completeDeduplication($transportDedupService, $job, $message, $queue);
                    },
                    $message,
                    $queue,
                    $connectionName
                );

                if ($this->supportsAsyncSignals()) {
                    $this->resetTimeoutHandler();
                }

                if ($options->rest > 0) {
                    $this->sleep($options->rest);
                }
            },
            null,
            $arguments
        );

        while ($this->channel->is_consuming()) {
            // Before reserving any jobs, we will make sure this queue is not paused and
            // if it is we will just pause this worker for a given amount of time and
            // make sure we do not need to kill this worker process off completely.
            if (! $this->daemonShouldRun($options, $connectionName, $queue)) {
                $this->pauseWorker($options, $lastRestart);

                continue;
            }

            // If the daemon should run (not in maintenance mode, etc.), then we can wait for a job.
            try {
                $this->channel->wait(null, true, (int) $options->timeout);
            } catch (AMQPRuntimeException|AMQPTimeoutException $exception) {
                $this->exceptions->report($exception);

                // kill() closes the connection normally first, which would wait again for one that does not answer.
                $connection->dropConnection();
                $this->kill(self::EXIT_ERROR, $options);
            } catch (Exception|Throwable $exception) {
                $this->exceptions->report($exception);

                $this->stopWorkerIfLostConnection($exception);
            }

            // If no job is got off the queue, we will need to sleep the worker.
            if ($this->currentJob === null) {
                $this->sleep($options->sleep);
            }

            // Finally, we will check to see if we have exceeded our memory limits or if
            // the queue should restart based on other indications. If so, we'll stop
            // this worker and let whatever is "monitoring" it restart the process.
            $stopResult = $this->stopIfNecessary(
                $options,
                $lastRestart,
                $startTime,
                $jobsProcessed,
                $this->currentJob
            );
            $status = is_array($stopResult)
                ? ($stopResult[0] ?? null)
                : $stopResult;
            if (! is_null($status)) {
                return $this->stop($status, $options);
            }

            $this->currentJob = null;
        }
    }

    /**
     * A message requeued because its failed_jobs row was not written comes back with the same id: marking it
     * as processed would make the redelivery acked as a duplicate, so its deduplication key is released instead.
     */
    protected function completeDeduplication(
        DeduplicationService $deduplicationService,
        RabbitMQJob $job,
        AMQPMessage $message,
        ?string $queueName,
    ): void {
        if ($job->isRequeuedAfterFail()) {
            $deduplicationService->release($message, $queueName);

            return;
        }

        $deduplicationService->markAsProcessed($message, $queueName);
    }

    /**
     * Determine if the daemon should process on this iteration.
     *
     * @param  string  $connectionName
     * @param  string  $queue
     */
    protected function daemonShouldRun(WorkerOptions $options, $connectionName, $queue): bool
    {
        return ! ((($this->isDownForMaintenance)() && ! $options->force) || $this->paused);
    }

    /**
     * Stop listening and bail out of the script.
     *
     * @param  int  $status
     * @param  WorkerOptions|null  $options
     * @param  \Illuminate\Queue\WorkerStopReason|null  $reason
     * @return int
     */
    public function stop($status = 0, $options = null, $reason = null)
    {
        // Tell the server you are going to stop consuming.
        // It will finish up the last message and not send you any more.
        try {
            $this->channel?->basic_cancel($this->consumerTag, false, true);
        } catch (\Throwable $e) {
            $this->logger->warning('Consumer. Error on "basic_cancel"', [
                'error' => $e->getMessage(),
                'trace' => $e->getTraceAsString(),
            ]);
        }

        return parent::stop($status, $options, $reason);
    }
}
