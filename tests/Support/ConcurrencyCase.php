<?php

namespace Siberfx\Samsa\Tests\Support;

use Illuminate\Database\Schema\Blueprint;
use Illuminate\Support\Facades\Schema;
use Siberfx\Samsa\Drivers\Nats\NatsDriver;
use Siberfx\Samsa\Drivers\Redis\RedisDriver;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\TestCase;
use Symfony\Component\Process\PhpExecutableFinder;
use Symfony\Component\Process\Process;

/**
 * Shared setup for Integration/ConcurrencyTest.php.
 */
abstract class ConcurrencyCase extends TestCase
{
    protected const PARTITIONS = 4;

    protected function setUp(): void
    {
        parent::setUp();

        if (! in_array(getenv('SAMSA_TEST_DB_CONNECTION'), ['mysql', 'mariadb', 'pgsql'], true)) {
            $this->markTestSkipped('Set SAMSA_TEST_DB_CONNECTION=mysql|mariadb|pgsql to run the multi-process tests.');
        }

        if ($this->onNats()) {
            if (! getenv('NATS_HOST')) {
                $this->markTestSkipped('SAMSA_TEST_DRIVER=nats needs NATS_HOST.');
            }

            $this->natsPrefix = 'samsarace'.bin2hex(random_bytes(3));
            config([
                'samsa.default' => 'nats',
                'samsa.drivers.nats' => ['host' => getenv('NATS_HOST'), 'prefix' => $this->natsPrefix, 'storage' => 'memory', 'timeout' => 5.0],
            ]);
        }

        if (getenv('SAMSA_TEST_DRIVER') === 'redis') {
            if (! getenv('REDIS_HOST')) {
                $this->markTestSkipped('SAMSA_TEST_DRIVER=redis needs REDIS_HOST.');
            }

            $this->redisPrefix = 'samsarace'.bin2hex(random_bytes(3)).':';
            config([
                'database.redis.client' => getenv('SAMSA_TEST_REDIS_CLIENT') ?: (extension_loaded('redis') ? 'phpredis' : 'predis'),
                'samsa.default' => 'redis',
                'samsa.drivers.redis' => ['connection' => 'default', 'prefix' => $this->redisPrefix],
            ]);
        }

        Samsa::createTopic('race', self::PARTITIONS);

        if ($this->onNats()) {
            $this->assertInstanceOf(NatsDriver::class, Samsa::storage(), 'the parent must use NATS too');
        }

        if ($this->redisPrefix !== null) {
            $this->assertInstanceOf(RedisDriver::class, Samsa::storage(), 'the parent must use Redis too');
        }

        Schema::dropIfExists('samsa_it_consumed');
        Schema::create('samsa_it_consumed', function (Blueprint $t) {
            $t->id();
            $t->string('member');
            $t->unsignedSmallInteger('partition');
            $t->unsignedBigInteger('offset');
            $t->string('writer');
            $t->unsignedInteger('seq');
        });
    }

    protected ?string $natsPrefix = null;

    protected ?string $redisPrefix = null;

    protected function onNats(): bool
    {
        return getenv('SAMSA_TEST_DRIVER') === 'nats';
    }

    protected function child(string $mode, string $name, int $amount): Process
    {
        $php = (new PhpExecutableFinder)->find(false) ?: 'php';

        $process = new Process(
            [$php, __DIR__.'/../Integration/bin/child.php', $mode, $name, (string) $amount],
            null,
            [
                'SAMSA_TEST_DB_CONNECTION' => getenv('SAMSA_TEST_DB_CONNECTION'),
                'DB_HOST' => getenv('DB_HOST') ?: '127.0.0.1',
                'DB_PORT' => getenv('DB_PORT') ?: '',
                'DB_DATABASE' => getenv('DB_DATABASE') ?: 'samsa_test',
                'DB_USERNAME' => getenv('DB_USERNAME') ?: 'root',
                'DB_PASSWORD' => getenv('DB_PASSWORD') ?: '',
                'SAMSA_TEST_DRIVER' => getenv('SAMSA_TEST_DRIVER') ?: '',
                'NATS_HOST' => getenv('NATS_HOST') ?: '',
                'SAMSA_NATS_PREFIX' => $this->natsPrefix ?? '',
                'SAMSA_REDIS_PREFIX' => $this->redisPrefix ?? '',
                'REDIS_HOST' => getenv('REDIS_HOST') ?: '127.0.0.1',
            ],
            null,
            120,
        );

        $process->start();

        return $process;
    }

    /**
     * @param  list<Process>  $processes
     */
    protected function waitFor(array $processes): void
    {
        foreach ($processes as $process) {
            $process->wait();
            $this->assertSame(0, $process->getExitCode(), $process->getErrorOutput().$process->getOutput());
        }
    }
}
