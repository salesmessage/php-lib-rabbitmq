<?php

namespace Salesmessage\LibRabbitMQ\Queue\Connection;

use PhpAmqpLib\Wire\IO\StreamIO as BaseStreamIO;

/**
 * php-amqplib waits for a TLS handshake for twice the sum of the read and write timeout, which the RPC timeout raises:
 * connecting keeps the default timeouts, so that a peer that does not answer the handshake costs 12 s and not 40 s.
 */
class StreamIO extends BaseStreamIO
{
    private const CONNECT_READ_WRITE_TIMEOUT = 3.0;

    public function connect()
    {
        [$readTimeout, $writeTimeout] = [$this->read_timeout, $this->write_timeout];
        $this->read_timeout = min($readTimeout, self::CONNECT_READ_WRITE_TIMEOUT);
        $this->write_timeout = min($writeTimeout, self::CONNECT_READ_WRITE_TIMEOUT);

        try {
            parent::connect();
        } finally {
            $this->read_timeout = $readTimeout;
            $this->write_timeout = $writeTimeout;
        }
    }
}
