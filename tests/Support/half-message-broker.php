<?php

/**
 * A broker that completes the AMQP handshake, opens a channel, answers basic.get with the first frames of a message and
 * then stays silent with the connection open. Prints its port.
 */
$server = stream_socket_server('tcp://127.0.0.1:0');
echo explode(':', stream_socket_get_name($server, false))[1], "\n";

$client = stream_socket_accept($server, 10);
$frame = static fn (int $type, int $channel, string $payload): string => pack('CnN', $type, $channel, strlen($payload)).$payload."\xCE";
$answer = static function (string $bytes) use ($client): void {
    fread($client, 65536);
    fwrite($client, $bytes);
};

$answer($frame(1, 0, pack('nnCCN', 10, 10, 0, 9, 0).pack('N', 14).'PLAIN AMQPLAIN'.pack('N', 5).'en_US'));
fread($client, 65536); // start-ok
fwrite($client, $frame(1, 0, pack('nnnNn', 10, 30, 2047, 131072, 0)));
$opened = '';
while (! str_contains($opened, pack('nn', 10, 40))) { // tune-ok, connection.open
    $opened .= fread($client, 65536);
}
fwrite($client, $frame(1, 0, pack('nn', 10, 41)."\0"));
$answer($frame(1, 1, pack('nn', 20, 11).pack('N', 0)));
$answer(
    $frame(1, 1, pack('nn', 60, 71).pack('J', 1)."\0"."\0".chr(5).'queue'.pack('N', 0))
    .$frame(2, 1, pack('nn', 60, 0).pack('J', 100).pack('n', 0))
    .$frame(3, 1, str_repeat('a', 40))
);
sleep(20);
