<?php

namespace Salesmessage\LibRabbitMQ\Queue\Connection;

use PhpAmqpLib\Channel\Frame;
use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Connection\AMQPConnectionConfig;
use PhpAmqpLib\Connection\AMQPStreamConnection;

/**
 * php-amqplib applies the RPC timeout to the first frame of a reply only and reads the header and body of a message
 * without a limit, so a peer that stops answering halfway through a message would still block the process for good.
 */
class StreamConnection extends AMQPStreamConnection
{
    /**
     * @param  resource|null  $context
     */
    public function __construct(AMQPConnectionConfig $config, float $readWriteTimeout, $context = null)
    {
        // Past the parent, which always creates the StreamIO of php-amqplib.
        AbstractConnection::__construct(
            $config->getUser(),
            $config->getPassword(),
            $config->getVhost(),
            $config->isInsist(),
            $config->getLoginMethod(),
            $config->getLoginResponse(),
            $config->getLocale(),
            new StreamIO(
                $config->getHost(),
                $config->getPort(),
                $config->getConnectionTimeout(),
                $readWriteTimeout,
                $context,
                $config->isKeepalive(),
                $config->getHeartbeat()
            ),
            $config->getHeartbeat(),
            $config->getConnectionTimeout(),
            $config->getChannelRPCTimeout(),
            $config
        );

        // php-amqplib clones a connection by constructing it again with these.
        $this->construct_params = func_get_args();
    }

    protected function wait_channel(int $channel_id, $timeout = 0): Frame
    {
        return parent::wait_channel($channel_id, $timeout === 0 ? $this->config->getChannelRPCTimeout() : $timeout);
    }
}
