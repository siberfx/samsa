<?php

use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\Fixtures\RecordingHandler;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

test('a healthy setup exits 0', function () {
    config(['samsa.topics' => ['orders' => ['partitions' => 2]]]);
    Samsa::createTopic('orders', 2);
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);

    $this->artisan('samsa:health')
        ->expectsOutputToContain('reachable')
        ->expectsOutputToContain('lag 0')
        ->expectsOutputToContain('Samsa is healthy')
        ->assertSuccessful();
});

test('a missing declared topic fails', function () {
    config(['samsa.topics' => ['orders' => ['partitions' => 2]]]);

    $this->artisan('samsa:health')
        ->expectsOutputToContain('missing')
        ->expectsOutputToContain('Samsa is unhealthy')
        ->assertFailed();
});

test('an unreachable driver fails', function () {
    config(['samsa.drivers.redis' => ['connection' => 'default', 'prefix' => 'samsa:'], 'database.redis.default' => ['host' => '127.0.0.1', 'port' => 1, 'timeout' => 0.2]]);

    $this->artisan('samsa:health', ['--driver' => 'redis'])
        ->expectsOutputToContain('unreachable')
        ->assertFailed();
});

test('lag thresholds, unowned partitions and dead letters', function () {
    Samsa::createTopic('orders', 1);
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    Samsa::produce('orders', ['n' => 1]);
    Samsa::produce('orders', ['n' => 2]);

    $this->artisan('samsa:health')->expectsOutputToContain('have lag but no worker')->assertSuccessful();
    $this->artisan('samsa:health', ['--strict' => true])->assertFailed();
    $this->artisan('samsa:health', ['--max-lag' => 1])->expectsOutputToContain('lag 2 exceeds 1')->assertFailed();
    $this->artisan('samsa:health', ['--max-dead-letters' => 0])->assertSuccessful();
});

test('json output and watch mode', function () {
    Samsa::createTopic('orders', 1);

    $this->artisan('samsa:health', ['--json' => true])
        ->expectsOutputToContain('"healthy": true')
        ->assertSuccessful();

    $this->artisan('samsa:health', ['--watch' => true, '--runs' => 2, '--interval' => 1])
        ->assertSuccessful();
});
