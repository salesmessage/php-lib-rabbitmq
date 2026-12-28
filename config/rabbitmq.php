<?php

/**
 * This is an example of queue connection configuration.
 * It will be merged into config/queue.php.
 * You need to set proper values in `.env`.
 */
return [
    'driver' => 'rabbitmq_vhosts',
    'queue' => env('RABBITMQ_QUEUE', 'default'),
    'connection' => 'default',
    'immediate_indexation' => env('RABBITMQ_IMMEDIATE_INDEXATION', false),
    /**
     * Seconds after a publish during which lib-rabbitmq:scan-vhosts does not trust queue counts about the queue
     * indexed by that publish: RabbitMQ updates the counts every few seconds, so they may not show the message yet.
     */
    'immediate_indexation_grace' => env('RABBITMQ_IMMEDIATE_INDEXATION_GRACE', 10),

    'hosts' => [
        [
            'host' => env('RABBITMQ_HOST', '127.0.0.1'),
            'port' => env('RABBITMQ_PORT', 5672),
            'user' => env('RABBITMQ_USER', 'guest'),
            'password' => env('RABBITMQ_PASSWORD', 'guest'),
            'vhost' => env('RABBITMQ_VHOST', '/'),
        ],
    ],

    'options' => [
        /**
         * Seconds to wait for the reply to a call such as opening a channel or declaring a queue. Without a limit
         * (0) a peer that stops answering without closing the connection blocks the process for good. A longer
         * value also raises the read and write timeout (3 s) to it, as php-amqplib requires.
         */
        'rpc_timeout' => env('RABBITMQ_RPC_TIMEOUT', 10),
        /**
         * How many times the RabbitMQQueueBatchable worker repeats such a call on a new connection before it throws.
         */
        'rpc_timeout_reconnects' => env('RABBITMQ_RPC_TIMEOUT_RECONNECTS', 2),
        'queue' => [
            /**
             * Publisher confirms (ack on producing) are opted into per job by implementing
             * shouldConfirmOnPublish(): bool. When a job returns true, its publish is routed
             * to a confirm-mode channel and blocks until the broker confirms the message; a
             * broker nack, an unroutable (returned) message, or a timeout throws, so an
             * unconfirmed publish fails the dispatch instead of being silently lost.
             *
             * This option only sets the seconds to wait for a broker confirm before giving
             * up; 0 waits indefinitely. Adds a synchronous round-trip per confirmed publish.
             *
             * @see https://www.rabbitmq.com/confirms.html#publisher-confirms
             */
            'publisher_confirm_timeout' => env('RABBITMQ_PUBLISHER_CONFIRM_TIMEOUT', 5.0),
            /**
             * Quorum queues only: initial number of queue members (nodes) that replicate the
             * queue - set as x-quorum-initial-group-size. A publisher confirm is issued once a
             * majority of these members have persisted the message, so this governs how many
             * nodes must ack a publish. Leave null to use RabbitMQ's own default (3).
             */
            'quorum_initial_group_size' => env('RABBITMQ_QUORUM_INITIAL_GROUP_SIZE'),
        ],
        'quorum' => [
            /**
             * Max allowed delivery attempts (RabbitMQ x-delivery-count) for quorum queues.
             * 0 disables the check.
             */
            'delivery_limit' => env('RABBITMQ_QUORUM_DELIVERY_LIMIT', 2),
            /**
             * Action when delivery_limit is reached.
             * Possible values: 'ack', 'reject'
             */
            'on_limit_action' => env('RABBITMQ_QUORUM_ON_LIMIT_ACTION', 'reject'),
        ],
    ],

    /**
     * Provided on 2 levels: transport and application.
     */
    'deduplication' => [
        'transport' => [
            'enabled' => env('RABBITMQ_DEDUP_TRANSPORT_ENABLED', false),
            'ttl' => env('RABBITMQ_DEDUP_TRANSPORT_TTL', 7200),
            'lock_ttl' => env('RABBITMQ_DEDUP_TRANSPORT_LOCK_TTL', 60),
            /**
             * Possible: ack, reject
             */
            'action_on_duplication' => env('RABBITMQ_DEDUP_TRANSPORT_ACTION', 'ack'),
            /**
             * Possible: ack, reject, requeue
             */
            'action_on_lock' => env('RABBITMQ_DEDUP_TRANSPORT_LOCK_ACTION', 'requeue'),
            /**
             * Max times a locked ("in_progress") message is requeued via the TTL delay
             * queue before it is rejected. Only used when action_on_lock = requeue.
             */
            'lock_requeue_max_attempts' => env('RABBITMQ_DEDUP_TRANSPORT_LOCK_REQUEUE_MAX_ATTEMPTS', 1),
            'connection' => [
                'driver' => env('RABBITMQ_DEDUP_TRANSPORT_DRIVER', 'redis'),
                'name' => env('RABBITMQ_DEDUP_TRANSPORT_CONNECTION_NAME', 'persistent'),
                'key_prefix' => env('RABBITMQ_DEDUP_TRANSPORT_KEY_PREFIX', 'mq_dedup'),
            ],
        ],
        'application' => [
            'enabled' => env('RABBITMQ_DEDUP_APP_ENABLED', true),
        ],
    ],

    /*
     * Set to "horizon" if you wish to use Laravel Horizon.
     */
    'worker' => env('RABBITMQ_WORKER', 'default'),

    /*
     * Vhost prefix for organization-specific vhosts.
     */
    'vhost_prefix' => env('RABBITMQ_VHOST_PREFIX', 'organization_'),
    'debug' => env('RABBITMQ_VHOST_DEBUG', false),

    'api_timeout' => env('RABBITMQ_API_TIMEOUT', 30),

    /**
     * - 'prometheus': the rabbitmq_prometheus plugin of every running node, summed per vhost.
     *   Node hosts are taken from the node names returned by GET /api/nodes (rabbit@<host>).
     * - 'management': GET /api/vhosts, which gets slower with every vhost added.
     */
    'interim_vhosts_source' => env('RABBITMQ_INTERIM_VHOSTS_SOURCE', 'prometheus'),

    /**
     * The rabbitmq_prometheus plugin has its own TLS listener (prometheus.ssl.port, 15691 by default),
     * independent of `secure`, which covers AMQP and the management API.
     */
    'prometheus_secure' => env('RABBITMQ_PROMETHEUS_SECURE', false),
    'prometheus_port' => env('RABBITMQ_PROMETHEUS_PORT', 15692),
    'prometheus_timeout' => env('RABBITMQ_PROMETHEUS_TIMEOUT', 10),
];
