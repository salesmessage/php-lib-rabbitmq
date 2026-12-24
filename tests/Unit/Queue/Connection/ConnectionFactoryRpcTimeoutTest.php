<?php

namespace Salesmessage\LibRabbitMQ\Tests\Unit\Queue\Connection;

use PhpAmqpLib\Connection\AbstractConnection;
use PhpAmqpLib\Connection\AMQPConnectionFactory;
use PhpAmqpLib\Connection\AMQPLazyConnection;
use PhpAmqpLib\Connection\AMQPLazySocketConnection;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPIOException;
use PhpAmqpLib\Wire\IO\StreamIO as BaseStreamIO;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\IgnoreDeprecations;
use PHPUnit\Framework\TestCase;
use Salesmessage\LibRabbitMQ\Queue\Connection\ConfigFactory;
use Salesmessage\LibRabbitMQ\Queue\Connection\ConnectionFactory;
use Salesmessage\LibRabbitMQ\Queue\Connection\StreamIO;

class ConnectionFactoryRpcTimeoutTest extends TestCase
{
    public static function options(): array
    {
        return [
            'not set' => [[], 10.0, 10.0],
            'an env variable that is not set' => [['rpc_timeout' => null], 10.0, 10.0],
            'an empty env variable' => [['rpc_timeout' => ''], 10.0, 10.0],
            'longer than the default' => [['rpc_timeout' => '25'], 25.0, 25.0],
            'shorter than the read and write timeout of php-amqplib' => [['rpc_timeout' => 1.5], 1.5, 3.0],
            'switched off' => [['rpc_timeout' => 0], 0.0, 3.0],
        ];
    }

    #[DataProvider('options')]
    public function test_every_connection_limits_the_wait_for_a_reply(array $options, float $rpcTimeout, float $readWriteTimeout): void
    {
        $config = ['options' => $options, 'hosts' => [['host' => '127.0.0.1', 'port' => 5672]]];

        $connectionConfig = ConfigFactory::make($config);

        $this->assertSame($rpcTimeout, $connectionConfig->getChannelRPCTimeout());
        $this->assertSame($readWriteTimeout, $connectionConfig->getReadTimeout());
        $this->assertSame($readWriteTimeout, $connectionConfig->getWriteTimeout());
        // php-amqplib refuses to create a connection whose RPC timeout exceeds its read and write timeout.
        $this->assertFalse(ConnectionFactory::make($config)->isConnected());
    }

    public static function connectionClasses(): array
    {
        return [
            'default' => ['default'],
            'stream' => [AMQPStreamConnection::class],
            'deprecated lazy stream' => [AMQPLazyConnection::class],
            'deprecated lazy socket' => [AMQPLazySocketConnection::class],
        ];
    }

    #[DataProvider('connectionClasses')]
    #[IgnoreDeprecations]
    public function test_the_limit_reaches_every_type_of_connection(string $class): void
    {
        $connection = ConnectionFactory::make([
            'connection' => $class,
            // Shorter than the RPC timeout, which php-amqplib refuses.
            'options' => ['read_write_timeout' => 3, 'read_timeout' => 3, 'write_timeout' => 3],
            'hosts' => [['host' => '127.0.0.1', 'port' => 5672, 'user' => 'guest', 'password' => 'guest', 'vhost' => '/']],
        ]);

        $this->assertSame(10.0, (new \ReflectionProperty(AbstractConnection::class, 'channel_rpc_timeout'))->getValue($connection));
    }

    public static function sslOptions(): array
    {
        return [
            'none' => [[]],
            'no peer verification' => [['verify_peer' => false]],
            'client certificate' => [['cafile' => '/ca', 'local_cert' => '/cert', 'local_key' => '/key', 'passphrase' => 'p']],
        ];
    }

    #[DataProvider('sslOptions')]
    public function test_secure_connection_uses_the_tls_settings_of_php_amqplib(array $sslOptions): void
    {
        $config = [
            'secure' => true,
            'hosts' => [['host' => '127.0.0.1', 'port' => 5671, 'user' => 'guest', 'password' => 'guest', 'vhost' => '/']],
            'options' => ['ssl_options' => $sslOptions],
        ];

        $expected = $this->tlsSettings(AMQPConnectionFactory::create(ConfigFactory::make($config)));

        $this->assertArrayHasKey('crypto_method', $expected);
        $this->assertEquals($expected, $this->tlsSettings(ConnectionFactory::make($config)));
    }

    public function test_raised_timeouts_do_not_prolong_the_tls_handshake(): void
    {
        // php-amqplib gives up on a TLS handshake after twice the sum of the read and write timeout: 12 s, not 40 s.
        $server = stream_socket_server('tcp://127.0.0.1:0');
        $port = (int) substr(strrchr(stream_socket_get_name($server, false), ':'), 1);
        $io = new class('127.0.0.1', $port, 3.0, 10.0, null, true) extends StreamIO
        {
            public ?array $whileConnecting = null;

            /** The step of php-amqplib right before the handshake; stops there, so that the test waits for nothing. */
            protected function enable_keepalive(): void
            {
                $this->whileConnecting = [$this->read_timeout, $this->write_timeout];

                throw new AMQPIOException('stop');
            }

            public function timeouts(): array
            {
                return [$this->read_timeout, $this->write_timeout];
            }
        };

        try {
            $io->connect();
        } catch (AMQPIOException) {
        }

        $this->assertSame([3.0, 3.0], $io->whileConnecting);
        $this->assertSame([10.0, 10.0], $io->timeouts());
        $this->assertInstanceOf(StreamIO::class, ConnectionFactory::make(['secure' => true, 'hosts' => [['host' => '127.0.0.1']]])->getIO());
    }

    private function tlsSettings(AbstractConnection $connection): array
    {
        $context = (new \ReflectionProperty(BaseStreamIO::class, 'context'))->getValue($connection->getIO());

        return stream_context_get_options($context)['ssl'] ?? [];
    }
}
