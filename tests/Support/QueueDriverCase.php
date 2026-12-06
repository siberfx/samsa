<?php

namespace Siberfx\Samsa\Tests\Support;

use Siberfx\Samsa\Tests\TestCase;

/**
 * Shared setup for Feature/QueueDriverTest.php.
 */
abstract class QueueDriverCase extends TestCase
{
    protected function defineEnvironment($app): void
    {
        parent::defineEnvironment($app);

        $app['config']->set('queue.default', 'samsa');
        $app['config']->set('queue.failed.driver', 'null');
        $app['config']->set('queue.connections.samsa', [
            'driver' => 'samsa',
            'topic' => 'laravel-jobs',
            'group' => 'laravel-queue',
            'lease_seconds' => 30,
        ]);
    }

    protected function work(array $options = []): void
    {
        $this->artisan('queue:work', ['connection' => 'samsa', '--stop-when-empty' => true, '--sleep' => 0, ...$options])->assertSuccessful();
    }
}
