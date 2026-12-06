<?php

namespace Siberfx\Samsa\Tests\Support;

use Carbon\CarbonImmutable;
use Siberfx\Samsa\Contracts\StorageDriver;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Base for the end-to-end suites (tests/Support/end-to-end.php) against a network driver.
 */
abstract class DriverEndToEndCase extends TestCase
{
    abstract protected function driverName(): string;

    abstract protected function available(): bool;

    /**
     * @return array<string, mixed>
     */
    abstract protected function driverConfig(): array;

    abstract protected function cleanUp(StorageDriver $storage): void;

    protected function setUp(): void
    {
        if (! $this->available()) {
            $this->markTestSkipped("The {$this->driverName()} server isn't configured for the end-to-end tests.");
        }

        parent::setUp();

        Journal::reset();
        Samsa::createTopic('orders', 4);
    }

    protected function tearDown(): void
    {
        CarbonImmutable::setTestNow();

        if ($this->app === null) {
            return; // skipped before the application booted
        }

        $this->cleanUp($this->app->make(SamsaManager::class)->driver($this->driverName())->storage());

        parent::tearDown();
    }

    protected function defineEnvironment($app): void
    {
        parent::defineEnvironment($app);

        $app['config']->set('samsa.default', $this->driverName());
        $app['config']->set("samsa.drivers.{$this->driverName()}", $this->driverConfig());
        $app['config']->set('queue.default', 'samsa');
        $app['config']->set('queue.failed.driver', 'null');
        $app['config']->set('queue.connections.samsa', ['driver' => 'samsa', 'topic' => 'jobs', 'lease_seconds' => 30]);
    }
}
