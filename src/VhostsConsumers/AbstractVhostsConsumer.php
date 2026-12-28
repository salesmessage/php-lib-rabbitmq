<?php

namespace Salesmessage\LibRabbitMQ\VhostsConsumers;

use Illuminate\Console\OutputStyle;
use Illuminate\Contracts\Debug\ExceptionHandler;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Events\CallQueuedListener;
use Illuminate\Queue\QueueManager;
use Illuminate\Queue\WorkerOptions;
use Illuminate\Support\Facades\Redis;
use Illuminate\Support\Str;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPChannelClosedException;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Message\AMQPMessage;
use Psr\Log\LoggerInterface;
use Salesmessage\LibRabbitMQ\Consumer;
use Salesmessage\LibRabbitMQ\Contracts\RabbitMQConsumable;
use Salesmessage\LibRabbitMQ\Dto\ConnectionNameDto;
use Salesmessage\LibRabbitMQ\Dto\ConsumeVhostsFiltersDto;
use Salesmessage\LibRabbitMQ\Dto\VhostApiDto;
use Salesmessage\LibRabbitMQ\Exceptions\MutexTimeout;
use Salesmessage\LibRabbitMQ\Exceptions\UndecodablePayloadException;
use Salesmessage\LibRabbitMQ\Interfaces\RabbitMQBatchable;
use Salesmessage\LibRabbitMQ\Mutex;
use Salesmessage\LibRabbitMQ\Queue\Jobs\RabbitMQJob;
use Salesmessage\LibRabbitMQ\Queue\RabbitMQQueue;
use Salesmessage\LibRabbitMQ\Queue\VhostFailure;
use Salesmessage\LibRabbitMQ\Services\Deduplication\AppDeduplicationService;
use Salesmessage\LibRabbitMQ\Services\Deduplication\TransportLevel\DeduplicationService as TransportDeduplicationService;
use Salesmessage\LibRabbitMQ\Services\InternalStorageManager;
use Salesmessage\LibRabbitMQ\Services\DeliveryLimitService;
use Salesmessage\LibRabbitMQ\Services\FailedJobWriter;
use Salesmessage\LibRabbitMQ\Services\Scheduler\LastProcessedSchedulerStrategy;
use Salesmessage\LibRabbitMQ\Services\Scheduler\ProcessingTimeSchedulerOptions;
use Salesmessage\LibRabbitMQ\Services\Scheduler\VhostSchedulerInterface;

abstract class AbstractVhostsConsumer extends Consumer
{
    protected const MAIN_HANDLER_LOCK = 'vhost_handler';

    protected const HEALTHCHECK_HANDLER_LOCK = 'healthcheck_vhost_handler';

    protected ?OutputStyle $output = null;

    protected ?ConsumeVhostsFiltersDto $filtersDto = null;

    protected int $batchSize = 100;

    protected string $configConnectionName = '';

    protected string $currentConnectionName = '';

    protected array $vhosts = [];

    /** @var array<string, RabbitMQQueue> by connection name */
    protected array $openedConnections = [];

    protected ?string $currentVhostName = null;

    protected array $vhostQueues = [];

    protected ?string $currentQueueName = null;

    protected ?WorkerOptions $workerOptions = null;

    /** @var array<class-string<RabbitMQBatchable>, array<AMQPMessage>> */
    protected array $batchMessages = [];

    protected ?string $processingUuid = null;

    protected int|float $processingStartedAt = 0;

    protected int $totalJobsProcessed = 0;

    protected int $jobsProcessed = 0;

    protected ?float $startTime = null;

    protected ?int $lastRestart = null;

    protected bool $hadJobs = false;

    protected ?int $stopStatusCode = null;

    protected array $config = [];

    protected bool $asyncMode = false;

    protected bool $accrualInFlight = false;

    protected float $accrualStartedAt = 0.0;

    protected ?Mutex $connectionMutex = null;

    protected VhostSchedulerInterface $scheduler;

    /**
     * @param InternalStorageManager $internalStorageManager
     * @param LoggerInterface $logger
     * @param QueueManager $manager
     * @param Dispatcher $events
     * @param ExceptionHandler $exceptions
     * @param callable $isDownForMaintenance
     * @param TransportDeduplicationService $transportDeduplicationService
     * @param DeliveryLimitService $deliveryLimitService
     * @param FailedJobWriter $failedJobWriter
     * @param callable|null $resetScope
     */
    public function __construct(
        protected InternalStorageManager $internalStorageManager,
        protected LoggerInterface $logger,
        QueueManager $manager,
        Dispatcher $events,
        ExceptionHandler $exceptions,
        callable $isDownForMaintenance,
        protected TransportDeduplicationService $transportDeduplicationService,
        protected DeliveryLimitService $deliveryLimitService,
        protected FailedJobWriter $failedJobWriter,
        ?callable $resetScope = null,
    ) {
        parent::__construct($manager, $events, $exceptions, $isDownForMaintenance, $logger, $resetScope);

        // default to recency-based; the consume command overrides it from CLI options
        $this->scheduler = new LastProcessedSchedulerStrategy($this->internalStorageManager);
    }

    /**
     * @param VhostSchedulerInterface $scheduler
     * @return $this
     */
    public function setScheduler(VhostSchedulerInterface $scheduler): self
    {
        $this->scheduler = $scheduler;
        return $this;
    }

    /**
     * @param OutputStyle $output
     * @return $this
     */
    public function setOutput(OutputStyle $output): self
    {
        $this->output = $output;
        return $this;
    }

    /**
     * @param ConsumeVhostsFiltersDto $filtersDto
     * @return $this
     */
    public function setFiltersDto(ConsumeVhostsFiltersDto $filtersDto): self
    {
        $this->filtersDto = $filtersDto;
        return $this;
    }

    /**
     * @param int $batchSize
     * @return $this
     */
    public function setBatchSize(int $batchSize): self
    {
        $this->batchSize = $batchSize;
        return $this;
    }

    /**
     * @param array $config
     * @return $this
     */
    public function setConfig(array $config): self
    {
        $this->config = $config;
        return $this;
    }

    /**
     * @param bool $asyncMode
     * @return $this
     */
    public function setAsyncMode(bool $asyncMode): self
    {
        $this->asyncMode = $asyncMode;
        return $this;
    }

    public function daemon($connectionName, $queue, WorkerOptions $options)
    {
        if ($this->supportsAsyncSignals()) {
            $this->logInfo('daemon.asyncSignals.supported');
            $this->listenForSignals();
        } else {
            $this->logInfo('daemon.asyncSignals.notSupported');
        }

        $this->startTime = hrtime(true) / 1e9;
        $this->configConnectionName = (string) $connectionName;
        $this->workerOptions = $options;
        $this->lastRestart = $this->getTimestampOfLastQueueRestart();

        $this->internalStorageManager->setConnection($this->configConnectionName);

        $goAhead = $this->goAheadOrWait($options->sleep);
        if ($goAhead === false) {
            return $this->stopStatusCode;
        }

        if ($this->asyncMode) {
            $this->logInfo('daemon.AsyncMode.On');

            $coroutineContextHandler = function () use ($connectionName, $options) {
                $this->logInfo('daemon.AsyncMode.Coroutines.Running');

                // we can't move it outside since Mutex should be created within coroutine context
                $this->connectionMutex = new Mutex(true);

                // dedicated, pool-guarded storage connection so the accrual coroutine
                // can share it with the main loop without multiplexing the socket, and
                // isolated from the application's own Redis connection
                $this->internalStorageManager->usePooledConnection();

                $this->startHeartbeatCheck();
                $this->startProcessingTimeAccrual();
                \go(function () use ($connectionName, $options) {
                    try {
                        $this->vhostDaemon($connectionName, $options);
                    } finally {
                        $this->closeConnections();
                    }
                });
            };

            if (extension_loaded('swoole')) {
                $this->logInfo('daemon.AsyncMode.Swoole');

                // Swoole 6 accepts only the hook flags; Swoole 4/5 treat an int first argument as the flags too
                \Swoole\Runtime::enableCoroutine(SWOOLE_HOOK_ALL);
                \Co\run($coroutineContextHandler);
            } elseif (extension_loaded('openswoole')) {
                $this->logInfo('daemon.AsyncMode.OpenSwoole');

                \OpenSwoole\Runtime::enableCoroutine(true, \OpenSwoole\Runtime::HOOK_ALL);
                \co::run($coroutineContextHandler);
            } else {
                $this->logError('daemon.AsyncMode.IsNotSupported');

                throw new \Exception('Async mode is not supported. Check if Swoole extension is installed');
            }

            return;
        }

        $this->logInfo('daemon.AsyncMode.Off');

        $this->connectionMutex = new Mutex(false);
        $this->startHeartbeatCheck();
        $this->vhostDaemon($connectionName, $options);
    }

    abstract protected function vhostDaemon($connectionName, WorkerOptions $options);

    abstract protected function startConsuming(): ?RabbitMQQueue;

    /**
     * @param AMQPMessage $message
     * @param RabbitMQQueue $connection
     * @return void
     */
    protected function processAmqpMessage(AMQPMessage $message, RabbitMQQueue $connection): void
    {
        if (!$this->deliveryLimitService->isAllowed($message, $this->currentConnectionName, $this->currentQueueName)) {
            $this->logWarning('processAMQPMessage.delivery_limit_reached');
            return;
        }

        $this->hadJobs = true;
        try {
            $job = $this->isSupportBatching($message) ? null : $this->getJobByMessage($message, $connection);
        } catch (UndecodablePayloadException $exception) {
            $this->logWarning('processAMQPMessage.undecodable_payload', [
                'message_id' => $message->get_properties()['message_id'] ?? null,
                'reason' => $exception->getMessage(),
            ]);
            $this->failedJobWriter->rejectMessage(
                $message,
                $this->currentConnectionName,
                (string) $this->currentQueueName,
                $exception
            );
            return;
        }

        if ($job === null) {
            $this->addMessageToBatch($message);
        } else {
            $this->processSingleJob($job, $message);
        }

        $this->jobsProcessed++;
        $this->totalJobsProcessed++;

        $this->logInfo('processAMQPMessage.message_consumed', [
            'processed_jobs_count' => $this->jobsProcessed,
            'is_support_batching' => $job === null ? 'Y' :'N',
        ]);
    }

    /**
     * @return string
     */
    protected function generateProcessingUuid(): string
    {
        return sprintf('%s:%d:%s', $this->filtersDto->getGroup(), time(), Str::random(16));
    }

    /**
     * @param AMQPMessage $message
     * @return class-string
     * @throws UndecodablePayloadException
     */
    protected function getMessageClass(AMQPMessage $message): string
    {
        $body = json_decode($message->getBody(), true);

        $messageClass = (string) ($body['data']['commandName'] ?? '');
        if (empty($messageClass)) {
            throw new UndecodablePayloadException('Message class is not defined');
        }

        if (!class_exists($messageClass)) {
            // the message is stored in failed_jobs, and Postgres text rejects NUL bytes
            throw new UndecodablePayloadException(
                sprintf('Message class %s does not exist', addcslashes($messageClass, "\0"))
            );
        }

        return $messageClass;
    }

    /**
     * @param AMQPMessage $message
     * @return bool
     * @throws UndecodablePayloadException
     */
    protected function isSupportBatching(AMQPMessage $message): bool
    {
        return is_subclass_of($this->getMessageClass($message), RabbitMQBatchable::class);
    }

    /**
     * @param AMQPMessage $message
     * @return void
     */
    protected function addMessageToBatch(AMQPMessage $message): void
    {
        $this->batchMessages[$this->getMessageClass($message)][] = $message;
    }

    /**
     * @param RabbitMQQueue $connection
     * @return void
     * @throws MutexTimeout
     * @throws \Throwable
     */
    protected function processBatch(RabbitMQQueue $connection): void
    {
        if (empty($this->batchMessages)) {
            $this->logDebug('processBatch.noMessagesInBatch');
            return;
        }

        $processingStartedAt = microtime(true);
        $this->beginAccrual($processingStartedAt);
        $singleJobsSeconds = 0.0;

        foreach ($this->batchMessages as $batchJobClass => $batchJobMessages) {
            $isBatchSuccess = false;
            $batchSize = count($batchJobMessages);

            if ($batchSize > 1) {
                $batchTimeStarted = microtime(true);

                $uniqueMessagesForProcessing = [];
                $batchData = [];
                $this->logDebug('processBatch.lockingMessagesForProcessing');
                foreach ($batchJobMessages as $batchMessage) {
                    $this->transportDeduplicationService->decorateWithDeduplication(
                        function () use ($batchMessage, $connection, &$uniqueMessagesForProcessing, &$batchData) {
                            $job = $this->getJobByMessage($batchMessage, $connection);
                            $uniqueMessagesForProcessing[] = $batchMessage;
                            $batchData[] = $job->getPayloadData();
                        },
                        $batchMessage,
                        $this->currentQueueName,
                        $this->currentConnectionName
                    );
                }
                $this->logDebug('processBatch.messagesLockedForProcessing');

                try {
                    if (AppDeduplicationService::isEnabled()) {
                        /** @var RabbitMQBatchable $batchJobClass */
                        $batchData = $batchJobClass::getNotDuplicatedBatchedJobs($batchData);
                    }

                    if (!empty($batchData)) {
                        $this->logInfo('processBatch.start', [
                            'batch_job_class' => $batchJobClass,
                            'batch_size' => $batchSize,
                        ]);

                        if ($this->supportsAsyncSignals()) {
                            $this->registerTimeoutHandlerForBatch($batchJobClass, $this->workerOptions, $batchData);
                        }
                        $batchJobClass::collection($batchData);

                        $this->logInfo('processBatch.finish', [
                            'batch_job_class' => $batchJobClass,
                            'batch_size' => $batchSize,
                            'executive_batch_time_seconds' => microtime(true) - $batchTimeStarted,
                        ]);
                    }

                    $isBatchSuccess = true;
                } catch (\Throwable $exception) {
                    $isBatchSuccess = false;

                    $this->logError('processBatch.exception', [
                        'batch_job_class' => $batchJobClass,
                        'message' => $exception->getMessage(),
                        'trace' => $exception->getTraceAsString(),
                        'error_class' => get_class($exception),
                    ]);

                    foreach ($uniqueMessagesForProcessing as $batchMessage) {
                        $this->transportDeduplicationService->release($batchMessage, $this->currentQueueName);
                    }

                    $this->logDebug('processBatch.exception.messagesReleased');
                } finally {
                    if ($this->supportsAsyncSignals()) {
                        $this->resetTimeoutHandler();
                    }
                }

                unset($batchData);
            } else {
                $uniqueMessagesForProcessing = $batchJobMessages;
            }

            $this->connectionMutex->lock(static::MAIN_HANDLER_LOCK);
            try {
                if ($isBatchSuccess && !empty($uniqueMessagesForProcessing)) {
                    $this->logDebug('processBatch.markingMessagesAsProcessed');
                    foreach ($uniqueMessagesForProcessing as $batchMessage) {
                        $this->transportDeduplicationService?->markAsProcessed($batchMessage, $this->currentQueueName);
                    }
                    $this->logDebug('processBatch.messagesMarkedAsProcessed');

                    $lastBatchMessage = end($uniqueMessagesForProcessing);
                    $this->ackMessage($lastBatchMessage, true);
                } else {
                    foreach ($uniqueMessagesForProcessing as $batchMessage) {
                        $job = $this->getJobByMessage($batchMessage, $connection);
                        // processSingleJob records its own duration, so it is
                        // excluded from this method's total to avoid double counting
                        $singleJobsSeconds += $this->processSingleJob($job, $batchMessage);
                    }
                }
            } finally {
                $this->connectionMutex->unlock(static::MAIN_HANDLER_LOCK);
            }
        }
        $this->recordProcessing(microtime(true) - $processingStartedAt - $singleJobsSeconds);

        $this->batchMessages = [];

        $this->logDebug('processBatch.finished');
    }

    /**
     * @param AMQPMessage $message
     * @param RabbitMQQueue $connection
     * @return RabbitMQJob
     * @throws UndecodablePayloadException
     * @throws \Throwable
     */
    protected function getJobByMessage(AMQPMessage $message, RabbitMQQueue $connection): RabbitMQJob
    {
        $jobClass = $connection->getJobClass();

        $job = new $jobClass(
            $this->container,
            $connection,
            $message,
            $this->currentConnectionName,
            $this->currentQueueName
        );

        $payloadClass = $job->getPayloadClass();
        if (is_a($payloadClass, CallQueuedListener::class, true)) {
            return $job;
        }

        if (!is_subclass_of($payloadClass, RabbitMQConsumable::class)) {
            throw new UndecodablePayloadException(
                sprintf('Job class %s must implement %s', $payloadClass, RabbitMQConsumable::class)
            );
        }

        return $job;
    }

    /**
     * @return float Seconds spent on the job (already recorded to the scheduler).
     */
    protected function processSingleJob(RabbitMQJob $job, AMQPMessage $message): float
    {
        $timeStarted = microtime(true);
        $this->beginAccrual($timeStarted);
        $this->logInfo('processSingleJob.start');

        if ($this->supportsAsyncSignals()) {
            $this->registerTimeoutHandler($job, $this->workerOptions);
        }

        $this->transportDeduplicationService->decorateWithDeduplication(
            function () use ($job, $message) {
                if ($this->isDeduplicationEnabled($job)) {
                    $this->logWarning('processSingleJob.job_is_duplicated');
                    $this->ackMessage($message);

                } else {
                    $this->logDebug('processSingleJob.jobStarted');
                    $this->runJob($job, $this->currentConnectionName, $this->workerOptions);
                    $this->logDebug('processSingleJob.jobFinished');
                }

                $this->completeDeduplication(
                    $this->transportDeduplicationService,
                    $job,
                    $message,
                    $this->currentQueueName
                );
                $this->logDebug('processSingleJob.deduplicationCompleted');
            },
            $message,
            $this->currentQueueName,
            $this->currentConnectionName,
        );

        $duration = microtime(true) - $timeStarted;
        $this->recordProcessing($duration);

        if ($this->supportsAsyncSignals()) {
            $this->resetTimeoutHandler();
        }

        $this->logInfo('processSingleJob.finish', [
            'executive_job_time_seconds' => $duration,
        ]);

        return $duration;
    }

    /**
     * @param RabbitMQJob $job
     * @return bool
     */
    protected function isDeduplicationEnabled(RabbitMQJob $job): bool
    {
        if (false === AppDeduplicationService::isEnabled()) {
            return false;
        }

        $payloadData = $job->getPayloadData();
        if (false === method_exists($payloadData, 'isDuplicated')) {
            return false;
        }

        return $payloadData->isDuplicated();
    }

    /**
     * @param AMQPMessage $message
     * @param bool $multiple
     * @return void
     */
    protected function ackMessage(AMQPMessage $message, bool $multiple = false): void
    {
        $this->logInfo('ackMessage.start', [
            'multiple' => $multiple,
        ]);

        try {
            $message->ack($multiple);
            $this->logDebug('ackMessage.success');
        } catch (\Throwable $exception) {
            $this->logError('ackMessage.exception', [
                'message' => $exception->getMessage(),
                'trace' => $exception->getTraceAsString(),
                'error_class' => get_class($exception),
            ]);
        }
    }

    /**
     * @return void
     * @throws MutexTimeout
     */
    abstract protected function stopConsuming(): void;

    /**
     * @return void
     */
    protected function loadVhosts(): void
    {
        $this->logInfo('loadVhosts.start');

        $group = $this->filtersDto->getGroup();

        $vhosts = $this->scheduler->getOrderedVhosts($group);

        // filter vhosts
        $filterVhosts = $this->filtersDto->getVhosts();
        if (!empty($filterVhosts)) {
            $vhosts = array_filter($vhosts, fn($value) => in_array($value, $filterVhosts, true));
        }

        // filter vhosts mask
        $filterVhostsMask = $this->filtersDto->getVhostsMask();
        if ('' !== $filterVhostsMask) {
            $vhosts = array_filter($vhosts, fn($value) => str_contains($value, $filterVhostsMask));
        }

        // reindex: getNextVhost() walks sequential indexes, filter gaps would truncate the pass
        $this->vhosts = array_values($vhosts);
        $this->vhostQueues = [];

        $this->currentVhostName = null;
        $this->currentQueueName = null;
    }

    /**
     * @return bool
     */
    protected function switchToNextVhost(): bool
    {
        while (true) {
            $nextVhost = $this->getNextVhost();
            if (null === $nextVhost) {
                $this->currentVhostName = null;
                $this->currentQueueName = null;
                return false;
            }

            $this->currentVhostName = $nextVhost;
            $this->loadVhostQueues();

            $nextQueue = $this->getNextQueue();
            if (null === $nextQueue) {
                $this->currentQueueName = null;
                continue;
            }

            $this->currentQueueName = $nextQueue;

            $this->logInfo('switchToNextVhost.success');

            return true;
        }
    }

    /**
     * @return string|null
     */
    protected function getNextVhost(): ?string
    {
        if (null === $this->currentVhostName) {
            return !empty($this->vhosts) ? (string) reset($this->vhosts) : null;
        }

        $currentIndex = array_search($this->currentVhostName, $this->vhosts, true);
        if ((false !== $currentIndex) && isset($this->vhosts[(int) $currentIndex + 1])) {
            return (string) $this->vhosts[(int) $currentIndex + 1];
        }

        return null;
    }

    /**
     * @return void
     */
    protected function loadVhostQueues(): void
    {
        $this->logInfo('loadVhostQueues.start');

        $group = $this->filtersDto->getGroup();

        $vhostQueues = (null !== $this->currentVhostName)
            ? $this->scheduler->getOrderedQueues($group, $this->currentVhostName)
            : [];

        // filter queues
        $filterQueues = $this->filtersDto->getQueues();
        if (!empty($vhostQueues) && !empty($filterQueues)) {
            $vhostQueues = array_filter($vhostQueues, fn($value) => in_array($value, $filterQueues, true));
        }

        // filter queues mask
        $filterQueuesMask = $this->filtersDto->getQueuesMask();
        if ('' !== $filterQueuesMask) {
            $vhostQueues = array_filter($vhostQueues, fn($value) => str_contains($value, $filterQueuesMask));
        }

        // reindex: getNextQueue() walks sequential indexes, filter gaps would truncate the pass
        $this->vhostQueues = array_values($vhostQueues);

        $this->currentQueueName = null;
    }

    /**
     * @return bool
     */
    protected function switchToNextQueue(): bool
    {
        $nextQueue = $this->getNextQueue();
        if (null === $nextQueue) {
            $this->currentQueueName = null;
            return false;
        }

        $this->currentQueueName = $nextQueue;

        $this->logInfo('switchToNextQueue.success');

        return true;
    }

    /**
     * @return string|null
     */
    protected function getNextQueue(): ?string
    {
        if (null === $this->currentQueueName) {
            return !empty($this->vhostQueues) ? (string) reset($this->vhostQueues) : null;
        }

        $currentIndex = array_search($this->currentQueueName, $this->vhostQueues, true);
        if ((false !== $currentIndex) && isset($this->vhostQueues[(int) $currentIndex + 1])) {
            return (string) $this->vhostQueues[(int) $currentIndex + 1];
        }

        return null;
    }

    /**
     * @param int $waitSeconds
     * @return bool
     */
    protected function goAheadOrWait(int $waitSeconds = 1): bool
    {
        while (true) {
            $stopResult = $this->stopIfNecessary(
                $this->workerOptions,
                $this->lastRestart,
                $this->startTime,
                $this->totalJobsProcessed,
                true
            );
            $this->stopStatusCode = is_array($stopResult)
                ? ($stopResult[0] ?? null)
                : $stopResult;
            if (! is_null($this->stopStatusCode)) {
                $this->logWarning('daemon.consuming_stop.from_goAheadOrWait', [
                    'status_code' => $this->stopStatusCode,
                ]);

                $this->stop($this->stopStatusCode, $this->workerOptions);

                return false;
            }

            if ($this->goAhead()) {
                return true;
            }

            if (!$this->hadJobs) {
                $this->logInfo('goAheadOrWait.no_jobs_during_iteration', [
                    'wait_seconds' => $waitSeconds,
                ]);

                $this->sleep($waitSeconds);
            }

            $this->loadVhosts();
            $this->hadJobs = false;
            if (empty($this->vhosts)) {
                $this->logInfo('goAheadOrWait.no_active_vhosts', [
                    'wait_seconds' => $waitSeconds,
                ]);

                $this->sleep($waitSeconds);
                continue;
            }

            $this->logInfo('goAheadOrWait.starting_from_the_first_vhost');
        }
    }

    /**
     * @return bool
     */
    protected function goAhead(): bool
    {
        if ($this->switchToNextQueue()) {
            return true;
        }

        if ($this->switchToNextVhost()) {
            return true;
        }

        return false;
    }

    /**
     * Mark the current vhost/queue as taken so it is deprioritized against other
     * workers before any processing time has been recorded for it.
     *
     * @return void
     */
    protected function reserveCurrentSelection(): void
    {
        if ((null === $this->currentVhostName) || (null === $this->currentQueueName)) {
            return;
        }

        $this->logInfo('reserveCurrentSelection.start');

        $this->scheduler->reserve(
            $this->filtersDto->getGroup(),
            $this->currentVhostName,
            $this->currentQueueName
        );
    }

    /**
     * Record how much time was spent processing the current vhost/queue.
     * Wall-clock seconds are converted to integer milliseconds once here;
     * the scheduler accounts in integer milliseconds.
     *
     * @param float $seconds
     * @return void
     */
    protected function recordProcessing(float $seconds): void
    {
        // stop accrual before the final reconciliation so a concurrent accrual
        // tick cannot add to a job that has just finished
        $this->accrualInFlight = false;

        if ((null === $this->currentVhostName) || (null === $this->currentQueueName)) {
            return;
        }

        // every processed unit costs at least 1ms so ultra-fast jobs still
        // accumulate cost instead of keeping the vhost at a permanent zero
        $milliseconds = max(1, (int) round($seconds * 1000));

        $this->logInfo('recordProcessing.start', [
            'milliseconds' => $milliseconds,
        ]);

        $this->scheduler->record(
            $this->filtersDto->getGroup(),
            $this->currentVhostName,
            $this->currentQueueName,
            $milliseconds
        );
    }

    /**
     * Mark the start of a job's execution so the accrual coroutine can charge its
     * elapsed processing time while it runs. Paired with recordProcessing(), which
     * stops accrual and reconciles the exact total.
     *
     * @param float $startedAt microtime(true) when the job began
     * @return void
     */
    protected function beginAccrual(float $startedAt): void
    {
        $this->accrualStartedAt = $startedAt;
        $this->accrualInFlight = true;
    }

    /**
     * Async-only coroutine that periodically flushes the processing time accrued
     * by an in-flight job, so a long-running job is reflected in the fairness
     * ordering before it finishes instead of only at record() time.
     *
     * @return void
     */
    protected function startProcessingTimeAccrual(): void
    {
        if (false === $this->asyncMode) {
            return;
        }

        $interval = $this->accrualIntervalSeconds();

        $this->logInfo('startProcessingTimeAccrual.start', [
            'interval' => $interval,
        ]);

        \go(function () use ($interval) {
            while (true) {
                sleep($interval);

                if ($this->shouldQuit || (null !== $this->stopStatusCode)) {
                    return;
                }

                if ((false === $this->accrualInFlight) || (null === $this->currentVhostName)) {
                    continue;
                }

                $elapsedMs = (int) round((microtime(true) - $this->accrualStartedAt) * 1000);

                try {
                    $this->scheduler->accrue(
                        $this->filtersDto->getGroup(),
                        $this->currentVhostName,
                        $elapsedMs
                    );
                } catch (\Throwable $exception) {
                    $this->logError('startProcessingTimeAccrual.exception', [
                        'error' => $exception->getMessage(),
                    ]);
                }
            }
        });
    }

    /**
     * @return int accrual flush interval in seconds
     */
    protected function accrualIntervalSeconds(): int
    {
        $options = (array) config('queue.drivers.rabbitmq_vhosts.scheduler.strategies.processing_time', []);

        return ProcessingTimeSchedulerOptions::fromConfig($options)->getAccrualInterval();
    }

    protected function initConnection(int $attempts = 0): ?RabbitMQQueue
    {
        while (true) {
            if ($this->channel) {
                try {
                    $this->channel->close();
                } catch (AMQPTimeoutException) {
                    // Not waited for again when the next queue is on the same connection.
                    $this->connection?->dropConnection();
                } catch (\Exception $e) {
                    // Ignore close errors
                }
                $this->channel = null;
            }

            $connectionName = ConnectionNameDto::getVhostConnectionName($this->currentVhostName, $this->configConnectionName);
            $connection = $this->openedConnections[$connectionName] = $this->manager->connection($connectionName);

            try {
                /** @var AMQPChannel $channel */
                $channel = $connection->getChannel(true);

                $this->currentConnectionName = $connection->getConnectionName();

                $this->connectionMutex->lock(self::MAIN_HANDLER_LOCK);
                $channel->basic_qos(
                    $this->prefetchSize,
                    $this->prefetchCount,
                    false
                );

                $this->channel = $channel;
                $this->connection = $connection;

                return $connection;
            } catch (AMQPConnectionClosedException|AMQPChannelClosedException $exception) {
                $this->logError('initConnection.exception', [
                    'message' => $exception->getMessage(),
                    'trace' => $exception->getTraceAsString(),
                ]);

                // A vhost that fails is taken out of the index, so the consumers go on with the next vhost instead
                // of all retrying this one (the scanner indexes it again). When the whole broker is out of reach
                // (AMQProxy up, broker down) every vhost fails the same way: they stay indexed, and the consumer
                // waits for the broker without counting toward the attempts limit, as there is nothing else to do.
                $brokerUnreachable = VhostFailure::isBrokerUnreachable($exception);
                if (! $brokerUnreachable) {
                    $vhostDto = new VhostApiDto([
                        'name' => $this->currentVhostName,
                    ]);

                    $this->internalStorageManager->removeVhost($vhostDto);
                }
                $this->loadVhosts();
                $goAhead = $this->goAheadOrWait($this->workerOptions?->sleep ?? 1);
                if ($goAhead === false) {
                    return null;
                }

                if (! $brokerUnreachable) {
                    if ($attempts > 10) {
                        $this->logError('initConnection.too_many_attempts', [
                            'attempts' => $attempts,
                            'original_error' => $exception->getMessage(),
                            'trace' => $exception->getTraceAsString(),
                        ]);
                        throw new \RuntimeException('Too many connection attempts');
                    }
                    $attempts++;
                }

                $this->sleep(1);
            } catch (AMQPTimeoutException|AMQPIOException $exception) {
                $this->exitWithoutReply('initConnection.rpc_timeout', $exception);

                return null;
            } finally {
                $this->connectionMutex->unlock(self::MAIN_HANDLER_LOCK);
            }
        }
    }

    /**
     * The connection to the current vhost stopped answering or cannot be opened: exit, so that the worker is started again.
     *
     * The vhost stays indexed, since a silent proxy or network says nothing about it, but counts as just taken:
     * otherwise every worker started next would begin with it again and none would reach the other vhosts.
     */
    protected function exitWithoutReply(string $logMessage, AMQPTimeoutException|AMQPIOException $exception): void
    {
        $this->logError($logMessage, [
            'message' => $exception->getMessage(),
            'trace' => $exception->getTraceAsString(),
        ]);

        $this->exceptions->report($exception);
        $this->reserveCurrentSelection();

        $this->dropConnections();
        $this->kill(self::EXIT_SUCCESS, $this->workerOptions);
    }

    /**
     * For a kill() after a connection failed: it makes every queue close its connection normally first, which would
     * wait again for each one that no longer answers.
     */
    protected function dropConnections(): void
    {
        foreach ($this->openedConnections as $connection) {
            $connection->dropConnection();
        }
    }

    /**
     * @return void
     */
    protected function startHeartbeatCheck(): void
    {
        if (false === $this->asyncMode) {
            $this->logWarning('startHeartbeatCheck.async_mode_is_disabled');
            return;
        }

        $heartbeatInterval = (int) ($this->config['options']['heartbeat'] ?? 0);
        if (!$heartbeatInterval) {
            $this->logWarning('startHeartbeatCheck.heartbeat_interval_is_not_set');
            return;
        }

        $this->logInfo('startHeartbeatCheck.start', [
            'heartbeat_interval' => $heartbeatInterval,
        ]);

        $heartbeatHandler = function () {
            $this->logDebug('startHeartbeatCheck.heartbeat_check_started');

            if ($this->shouldQuit || (null !== $this->stopStatusCode)) {
                $this->logWarning('startHeartbeatCheck.quit', [
                    'should_quit' => $this->shouldQuit,
                    'stop_status_code' => $this->stopStatusCode,
                ]);

                return;
            }

            try {
                /** @var AMQPStreamConnection|null $connection */
                $connection = $this->connection?->getConnection();
                if ((null === $connection)
                    || (false === $connection->isConnected())
                    || $connection->isWriting()
                    || $connection->isBlocked()
                ) {
                    $this->logWarning('startHeartbeatCheck.incorrect_connection', [
                        'has_connection' => (null !== $connection) ? 'Y' : 'N',
                        'is_connected' => $connection?->isConnected() ? 'Y' : 'N',
                        'is_writing' => $connection?->isWriting() ? 'Y' : 'N',
                        'is_blocked' => $connection?->isBlocked() ? 'Y' : 'N',
                    ]);

                    return;
                }

                $this->connectionMutex->lock(static::HEALTHCHECK_HANDLER_LOCK, 3);
                $connection->checkHeartBeat();

                $this->logDebug('startHeartbeatCheck.heartbeat_checked');
            } catch (MutexTimeout) {
                $this->logWarning('startHeartbeatCheck.mutex_timeout');
            } catch (\Throwable $exception) {
                $this->logError('startHeartbeatCheck.exception', [
                    'error' => $exception->getMessage(),
                    'trace' => $exception->getTraceAsString(),
                ]);

                $this->shouldQuit = true;
            } finally {
                $this->connectionMutex->unlock(static::HEALTHCHECK_HANDLER_LOCK);
            }
        };

        \go(function () use ($heartbeatHandler, $heartbeatInterval) {
            $this->logInfo('startHeartbeatCheck.started');

            while (true) {
                sleep($heartbeatInterval);
                $heartbeatHandler();
                if ($this->shouldQuit || !is_null($this->stopStatusCode)) {
                    $this->logWarning('startHeartbeatCheck.go_quit', [
                        'should_quit' => $this->shouldQuit,
                        'stop_status_code' => $this->stopStatusCode,
                    ]);

                    return;
                }
            }
        });
    }

    /**
     * Close the RabbitMQ and Redis connections before the async worker exits, while
     * still inside the coroutine. Otherwise the sockets opened under Swoole hooks stay
     * open until PHP shutdown, which runs outside the coroutine, and that is where the
     * worker crashes with a segmentation fault after its last job.
     *
     * @return void
     */
    protected function closeConnections(): void
    {
        // the heartbeat and accrual coroutines quit on their next wake-up instead of
        // reopening a connection that has just been closed
        $this->shouldQuit = true;

        $this->logInfo('closeConnections.start');

        try {
            $this->connection?->close();
        } catch (\Throwable $exception) {
            $this->logWarning('closeConnections.rabbitmq_exception', [
                'message' => $exception->getMessage(),
            ]);
        }

        try {
            $this->internalStorageManager->disconnect();
        } catch (\Throwable $exception) {
            $this->logWarning('closeConnections.storage_redis_exception', [
                'message' => $exception->getMessage(),
            ]);
        }

        // connections opened by jobs through the application's Redis manager
        foreach (Redis::connections() ?? [] as $name => $redisConnection) {
            try {
                $redisConnection->disconnect();
            } catch (\Throwable $exception) {
                $this->logWarning('closeConnections.redis_exception', [
                    'connection' => $name,
                    'message' => $exception->getMessage(),
                ]);
            }
        }
    }

    /**
     * @return string
     */
    protected function getTagName(): string
    {
        return $this->consumerTag . '_' .  $this->currentVhostName;
    }

    /**
     * @param string $message
     * @param array $data
     * @return void
     */
    protected function logInfo(string $message, array $data = []): void
    {
        $this->log($message, $data, 'info');
    }

    /**
     * @param string $message
     * @param array $data
     * @return void
     */
    protected function logWarning(string $message, array $data = []): void
    {
        $this->log($message, $data, 'warning');
    }

    /**
     * @param string $message
     * @param array $data
     * @return void
     */
    protected function logError(string $message, array $data = []): void
    {
        $this->log($message, $data, 'error');
    }

    protected function logDebug(string $message, array $data = []): void
    {
        $this->log($message, $data, 'debug');
    }

    /**
     * @param string $message
     * @param array $data
     * @param string $logType
     * @return void
     */
    protected function log(string $message, array $data = [], string $logType = 'info'): void
    {
        $isEnabled = match ($logType) {
            'debug' => !empty($this->config['debug']),
            'info' => !empty($this->config['logs_info_enabled']),
            'warning' => !empty($this->config['logs_warning_enabled']),
            default => true
        };
        if (false === $isEnabled) {
            return;
        }

        if (null !== $this->currentVhostName) {
            $data['vhost_name'] = $this->currentVhostName;
        }
        if (null !== $this->currentQueueName) {
            $data['queue_name'] = $this->currentQueueName;
        }

        $outputMessage = $message;
        foreach ($data as $key => $value) {
            if (in_array($key, ['trace', 'error_class'])) {
                continue;
            }
            $outputMessage .= '. ' . ucfirst(str_replace('_', ' ', $key)) . ': ' . $value;
        }

        match ($logType) {
            'error' => $this->output->error($outputMessage),
            'warning' => $this->output->warning($outputMessage),
            default => $this->output->info($outputMessage)
        };

        $processingData = [
            'uuid' => $this->processingUuid,
            'started_at' => $this->processingStartedAt,
            'total_processed_jobs_count' => $this->totalJobsProcessed,
        ];
        if ($this->processingStartedAt) {
            $processingData['executive_time_seconds'] = microtime(true) - $this->processingStartedAt;
        }
        $data['processing'] = $processingData;

        $logMessage = 'Salesmessage.LibRabbitMQ.VhostsConsumers.';
        $logMessage .= class_basename(static::class) . '.';
        $logMessage .= $message;

        match ($logType) {
            'error' => $this->logger->error($logMessage, $data),
            'warning' => $this->logger->warning($logMessage, $data),
            'debug' => $this->logger->debug($logMessage, $data),
            default => $this->logger->info($logMessage, $data)
        };
    }

    /**
     * @param class-string<RabbitMQBatchable> $job
     * @param WorkerOptions|null $options
     * @param array $batch The batch passed to {@see RabbitMQBatchable::collection()}.
     * @return void
     */
    protected function registerTimeoutHandlerForBatch(string $job, ?WorkerOptions $options, array $batch = []): void
    {
        $timeout = max($job::BATCH_TIMEOUT ?: (int) $options?->timeout, 0);
        if (!$timeout) {
            return;
        }

        pcntl_signal(SIGALRM, function () use ($job, $options, $timeout, $batch) {
            $this->logger->error('Timeout reached. Stopping batchable consumer.', [
                'job' => $job,
                'timeout' => $timeout,
            ]);

            if (method_exists($job, 'failedOnTimeout')) {
                try {
                    $job::failedOnTimeout($batch, new \RuntimeException(sprintf(
                        'Batchable job [%s] timed out after %d seconds.',
                        $job,
                        $timeout
                    )));
                } catch (\Throwable $e) {
                    $this->logger->error('Timeout callback failed for batchable consumer.', [
                        'job' => $job,
                        'error' => $e->getMessage(),
                    ]);
                }
            }

            $this->kill(static::EXIT_ERROR, $options);
        }, true);

        pcntl_alarm($timeout);
    }

    public function kill($status = 0, $options = null, $reason = null)
    {
        $this->logger->error('Stopped job execution.', [
            'status' => $status,
            'options' => $options,
        ]);

        parent::kill($status, $options, $reason);
    }

    public function stop($status = 0, $options = null, $reason = null)
    {
        $this->returnCollectedBatch($status);

        return parent::stop($status, $options, $reason);
    }

    protected function isStopSignalled(): bool
    {
        if (! $this->shouldQuit) {
            return false;
        }

        $this->stopStatusCode = static::EXIT_SUCCESS;
        $this->logWarning('daemon.consuming_stop', [
            'status_code' => $this->stopStatusCode,
        ]);

        return true;
    }

    /**
     * @throws MutexTimeout
     */
    protected function returnCollectedBatch(int $status): void
    {
        $messages = array_merge(...array_values($this->batchMessages));
        if (empty($messages)) {
            return;
        }
        $this->batchMessages = [];

        usort($messages, static fn (AMQPMessage $a, AMQPMessage $b): int => $a->getDeliveryTag() <=> $b->getDeliveryTag());
        $lastMessage = end($messages);

        try {
            $this->stopConsuming();

            $this->connectionMutex->lock(static::MAIN_HANDLER_LOCK);
            $lastMessage->nack(true, true);

            $this->logWarning('stop.batch_returned', [
                'messages_count' => count($messages),
                'status_code' => $status,
            ]);
        } catch (\Throwable $exception) {
            $this->logWarning('stop.batch_return_failed', [
                'messages_count' => count($messages),
                'status_code' => $status,
                'message' => $exception->getMessage(),
                'error_class' => get_class($exception),
            ]);
        } finally {
            $this->connectionMutex->unlock(static::MAIN_HANDLER_LOCK);
        }
    }
}
