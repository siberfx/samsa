<?php

use Siberfx\Samsa\Drivers\Redis\RedisConnectionFactory;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Support\ConfigValidator;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

test('only set overrides are applied', function () {
    expect(RedisConnectionFactory::overrides(['scheme' => null, 'username' => '', 'connection' => 'default']))->toBe([]);
    expect(RedisConnectionFactory::overrides(['scheme' => 'tls', 'username' => 'samsa', 'password' => 'secret']))->toBe(['scheme' => 'tls', 'username' => 'samsa', 'password' => 'secret']);
});

test('overrides win over the base connection', function () {
    $config = RedisConnectionFactory::config(
        ['host' => 'redis.internal', 'port' => 6380, 'password' => 'app', 'database' => 2],
        ['scheme' => 'tls', 'username' => 'samsa', 'password' => 'secret'],
    );

    expect($config['host'])->toBe('redis.internal');
    expect($config['database'])->toBe(2);
    expect($config['scheme'])->toBe('tls');
    expect($config['username'])->toBe('samsa');
    expect($config['password'])->toBe('secret');
});

test('a tls url keeps its scheme', function () {
    $config = RedisConnectionFactory::config(['url' => 'tls://user:pass@redis.internal:6380/1'], []);

    expect($config['scheme'])->toBe('tls');
    expect($config['host'])->toBe('redis.internal');
    expect($config)->not->toHaveKey('driver');
});

test('the driver opens its own connection when overrides are set', function () {
    if (! getenv('REDIS_HOST')) {
        $this->markTestSkipped('Set REDIS_HOST to run the Redis connection test.');
    }

    $this->app['config']->set('database.redis.client', extension_loaded('redis') ? 'phpredis' : 'predis');
    $this->app['config']->set('samsa.drivers.redis', [
        'connection' => 'default',
        'prefix' => 'samsatest'.bin2hex(random_bytes(3)).':',
        'scheme' => 'tcp',
    ]);

    $client = $this->app->make(SamsaManager::class)->driver('redis');
    $client->createTopic('orders', 1);

    expect($client->storage()->log()->topic('orders')?->partitions)->toBe(1);
    $client->storage()->destroy();
});

test('unencrypted or passwordless redis warns in production', function () {
    $config = $this->app['config'];
    $config->set('samsa.default', 'redis');
    $config->set('database.redis.default', ['host' => '127.0.0.1', 'port' => 6379]);

    $warnings = implode("\n", (new ConfigValidator($config, 'production'))->warnings());
    expect($warnings)->toContain('not encrypted');
    expect($warnings)->toContain('no password');

    $config->set('samsa.drivers.redis.scheme', 'tls');
    $config->set('samsa.drivers.redis.username', 'samsa');
    $config->set('samsa.drivers.redis.password', 'secret');
    expect((new ConfigValidator($config, 'production'))->warnings())->toBe([]);

    $config->set('samsa.default', 'database');
    $config->set('samsa.drivers.redis.scheme', null);
    expect((new ConfigValidator($config, 'production'))->warnings())->toBe([], 'Redis is not used.');
});

test('two redis drivers with different prefixes do not see each other', function () {
    if (! getenv('REDIS_HOST')) {
        $this->markTestSkipped('Set REDIS_HOST to run the Redis isolation test.');
    }

    $this->app['config']->set('database.redis.client', extension_loaded('redis') ? 'phpredis' : 'predis');
    $manager = $this->app->make(SamsaManager::class);
    $run = bin2hex(random_bytes(3));

    $this->app['config']->set('samsa.drivers.redis', ['connection' => 'default', 'prefix' => "samsa-app-a-{$run}:"]);
    $a = $manager->driver('redis');
    $manager->forgetDrivers();
    $this->app['config']->set('samsa.drivers.redis', ['connection' => 'default', 'prefix' => "samsa-app-b-{$run}:"]);
    $b = $manager->driver('redis');

    $a->createTopic('orders', 1);
    $a->produce('orders', ['app' => 'a']);

    expect($b->storage()->log()->topic('orders'))->toBeNull()
        ->and($b->storage()->log()->topics())->toBe([]);

    $b->createTopic('orders', 1);
    expect($b->stats()->lag('g', 'orders'))->toBe(0)
        ->and($a->stats()->lag('g', 'orders'))->toBe(1);

    $a->storage()->destroy();
    $b->storage()->destroy();
});

test('empty or invalid driver prefixes are config errors', function () {
    config(['samsa.default' => 'redis', 'samsa.drivers.redis.prefix' => '']);
    expect(implode("\n", $this->app->make(ConfigValidator::class)->errors()))->toContain('redis.prefix');

    config(['samsa.default' => 'nats', 'samsa.drivers.nats.prefix' => 'app.one']);
    expect(implode("\n", $this->app->make(ConfigValidator::class)->errors()))->toContain('nats.prefix');

    config(['samsa.drivers.nats.prefix' => 'app-one']);
    expect($this->app->make(ConfigValidator::class)->errors())->toBe([]);
});
