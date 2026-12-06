<?php

namespace Siberfx\Samsa\Tests\Feature;

use Siberfx\Samsa\Drivers\Redis\RedisConnectionFactory;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Support\ConfigValidator;
use Siberfx\Samsa\Tests\TestCase;

final class RedisConnectionFactoryTest extends TestCase
{
    public function test_only_set_overrides_are_applied(): void
    {
        $this->assertSame([], RedisConnectionFactory::overrides(['scheme' => null, 'username' => '', 'connection' => 'default']));
        $this->assertSame(
            ['scheme' => 'tls', 'username' => 'samsa', 'password' => 'secret'],
            RedisConnectionFactory::overrides(['scheme' => 'tls', 'username' => 'samsa', 'password' => 'secret']),
        );
    }

    public function test_overrides_win_over_the_base_connection(): void
    {
        $config = RedisConnectionFactory::config(
            ['host' => 'redis.internal', 'port' => 6380, 'password' => 'app', 'database' => 2],
            ['scheme' => 'tls', 'username' => 'samsa', 'password' => 'secret'],
        );

        $this->assertSame('redis.internal', $config['host']);
        $this->assertSame(2, $config['database']);
        $this->assertSame('tls', $config['scheme']);
        $this->assertSame('samsa', $config['username']);
        $this->assertSame('secret', $config['password']);
    }

    public function test_a_tls_url_keeps_its_scheme(): void
    {
        $config = RedisConnectionFactory::config(['url' => 'tls://user:pass@redis.internal:6380/1'], []);

        $this->assertSame('tls', $config['scheme']);
        $this->assertSame('redis.internal', $config['host']);
        $this->assertArrayNotHasKey('driver', $config);
    }

    public function test_the_driver_opens_its_own_connection_when_overrides_are_set(): void
    {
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

        $this->assertSame(1, $client->storage()->log()->topic('orders')?->partitions);
        $client->storage()->destroy();
    }

    public function test_unencrypted_or_passwordless_redis_warns_in_production(): void
    {
        $config = $this->app['config'];
        $config->set('samsa.default', 'redis');
        $config->set('database.redis.default', ['host' => '127.0.0.1', 'port' => 6379]);

        $warnings = implode("\n", (new ConfigValidator($config, 'production'))->warnings());
        $this->assertStringContainsString('not encrypted', $warnings);
        $this->assertStringContainsString('no password', $warnings);

        $config->set('samsa.drivers.redis.scheme', 'tls');
        $config->set('samsa.drivers.redis.username', 'samsa');
        $config->set('samsa.drivers.redis.password', 'secret');
        $this->assertSame([], (new ConfigValidator($config, 'production'))->warnings());

        $config->set('samsa.default', 'database');
        $config->set('samsa.drivers.redis.scheme', null);
        $this->assertSame([], (new ConfigValidator($config, 'production'))->warnings(), 'Redis is not used.');
    }
}
