<?php

namespace Salesmessage\LibRabbitMQ\Queue\Connection;

use Illuminate\Support\Arr;
use PhpAmqpLib\Connection\AMQPConnectionConfig;

class ConfigFactory
{
    public const CONFIG_HOSTS = 'hosts';

    protected const CONFIG_OPTIONS = 'options';

    /** Seconds to wait for the reply to a call such as channel.open or queue.declare. */
    public const DEFAULT_RPC_TIMEOUT = 10.0;

    /**
     * Create a config object from config array
     */
    public static function make(array $config = []): AMQPConnectionConfig
    {
        return tap(new AMQPConnectionConfig(), function (AMQPConnectionConfig $connectionConfig) use ($config) {
            // Set the connection to a Lazy by default
            $connectionConfig->setIsLazy(! in_array(
                Arr::get($config, 'lazy') ?? true,
                [false, 0, '0', 'false', 'no'],
                true)
            );

            // Set the connection to unsecure by default
            $connectionConfig->setIsSecure(in_array(
                Arr::get($config, 'secure'),
                [true, 1, '1', 'true', 'yes'],
                true)
            );

            if ($connectionConfig->isSecure()) {
                self::getSLLOptionsFromConfig($connectionConfig, $config);
            }

            self::getHostFromConfig($connectionConfig, $config);
            self::getHeartbeatFromConfig($connectionConfig, $config);
            self::getRpcTimeoutFromConfig($connectionConfig, $config);
            self::getNetworkProtocolFromConfig($connectionConfig, $config);
            self::getConnectionNameFromConfig($connectionConfig, $config);
        });
    }

    protected static function getHostFromConfig(AMQPConnectionConfig $connectionConfig, array $config): void
    {
        $hostConfig = Arr::first(Arr::shuffle(Arr::get($config, self::CONFIG_HOSTS, [])), null, []);

        if ($location = Arr::get($hostConfig, 'host')) {
            $connectionConfig->setHost($location);
        }
        if ($port = Arr::get($hostConfig, 'port')) {
            $connectionConfig->setPort($port);
        }
        if ($vhost = Arr::get($hostConfig, 'vhost')) {
            $connectionConfig->setVhost($vhost);
        }
        if ($user = Arr::get($hostConfig, 'user')) {
            $connectionConfig->setUser($user);
        }
        if ($password = Arr::get($hostConfig, 'password')) {
            $connectionConfig->setPassword($password);
        }
    }

    protected static function getSLLOptionsFromConfig(AMQPConnectionConfig $connectionConfig, array $config): void
    {
        $sslConfig = Arr::get($config, self::CONFIG_OPTIONS.'.ssl_options', []);

        if ($caFile = Arr::get($sslConfig, 'cafile')) {
            $connectionConfig->setSslCaCert($caFile);
        }
        if ($cert = Arr::get($sslConfig, 'local_cert')) {
            $connectionConfig->setSslCert($cert);
        }
        if ($key = Arr::get($sslConfig, 'local_key')) {
            $connectionConfig->setSslKey($key);
        }
        if (Arr::has($sslConfig, 'verify_peer')) {
            $verifyPeer = Arr::get($sslConfig, 'verify_peer');
            $connectionConfig->setSslVerify($verifyPeer);
        }
        if ($passphrase = Arr::get($sslConfig, 'passphrase')) {
            $connectionConfig->setSslPassPhrase($passphrase);
        }
    }

    protected static function getHeartbeatFromConfig(AMQPConnectionConfig $connectionConfig, array $config): void
    {
        $heartbeat = Arr::get($config, self::CONFIG_OPTIONS.'.heartbeat');

        if (is_numeric($heartbeat) && intval($heartbeat) > 0) {
            $connectionConfig->setHeartbeat((int) $heartbeat);
        }
    }

    /**
     * php-amqplib waits for a reply without a limit by default, so a peer that stops answering without closing the
     * connection would block the process for good. 0 keeps that behaviour.
     */
    protected static function getRpcTimeoutFromConfig(AMQPConnectionConfig $connectionConfig, array $config): void
    {
        $timeout = Arr::get($config, self::CONFIG_OPTIONS.'.rpc_timeout');
        $timeout = is_numeric($timeout) ? (float) $timeout : self::DEFAULT_RPC_TIMEOUT;

        $connectionConfig->setChannelRPCTimeout($timeout);
        // php-amqplib refuses an RPC timeout longer than the read and write timeout.
        $connectionConfig->setReadTimeout(max($timeout, $connectionConfig->getReadTimeout()));
        $connectionConfig->setWriteTimeout(max($timeout, $connectionConfig->getWriteTimeout()));
    }

    protected static function getNetworkProtocolFromConfig(AMQPConnectionConfig $connectionConfig, array $config): void
    {
        if ($networkProtocol = Arr::get($config, 'network_protocol')) {
            $connectionConfig->setNetworkProtocol($networkProtocol);
        }
    }

    protected static function getConnectionNameFromConfig(AMQPConnectionConfig $connectionConfig, array $config): void
    {
        if ($connectionName = Arr::get($config, 'connection_name')) {
            $connectionConfig->setConnectionName($connectionName);
        }
    }
}
