<?php

use Basis\Nats\Client;
use Siberfx\Samsa\Drivers\Nats\NatsConnection;
use Siberfx\Samsa\Drivers\Nats\NatsDriver;
use Siberfx\Samsa\Serialization\JsonSerializer;

/**
 * Needs a NATS server with JetStream: NATS_HOST=127.0.0.1 vendor/bin/pest
 */
$state = new ArrayObject(['driver' => null]);

beforeEach(function () {
    if (! getenv('NATS_HOST') || ! class_exists(Client::class)) {
        $this->markTestSkipped('Set NATS_HOST to run the NATS JetStream contract tests.');
    }
});

afterEach(function () use ($state) {
    $state['driver']?->destroy();
    $state['driver']?->connection()->disconnect();
    $state['driver'] = null;
});

storageDriverContract(fn () => $state['driver'] = new NatsDriver(new NatsConnection([
    'host' => (string) getenv('NATS_HOST'),
    'port' => (int) (getenv('NATS_PORT') ?: 4222),
    'prefix' => 'samsatest'.bin2hex(random_bytes(3)),
    'storage' => 'memory',
    'timeout' => 2.0,
]), new JsonSerializer));
