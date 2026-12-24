<?php

namespace Salesmessage\LibRabbitMQ\Queue\Connection;

use PhpAmqpLib\Channel\Frame;
use PhpAmqpLib\Connection\AMQPStreamConnection;

/**
 * php-amqplib applies the RPC timeout to the first frame of a reply only and reads the header and body of a message
 * without a limit, so a peer that stops answering halfway through a message would still block the process for good.
 */
class StreamConnection extends AMQPStreamConnection
{
    protected function wait_channel(int $channel_id, $timeout = 0): Frame
    {
        return parent::wait_channel($channel_id, $timeout === 0 ? $this->config->getChannelRPCTimeout() : $timeout);
    }
}
