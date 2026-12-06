<?php

namespace Siberfx\Samsa\Tests\Support;

use Illuminate\Support\Facades\Facade;
use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Shared setup for Feature/WorkerTest.php.
 */
abstract class WorkerCase extends TestCase
{
    protected function consume(string $group = 'billing', array $options = [], array $topics = ['orders']): int
    {
        return Samsa::worker()->run($group, $topics, WorkerOptions::fromConfig((array) config('samsa.consumer'), [
            'stopWhenEmpty' => true,
            ...$options,
        ]));
    }

    protected function produce(int $count, string $key = 'k', array $extra = []): void
    {
        for ($i = 0; $i < $count; $i++) {
            Samsa::produce('orders', ['n' => $i, ...$extra], key: $key);
        }
    }

    /**
     * @param  list<int>  $values
     * @return list<int>
     */
    protected function sorted(array $values): array
    {
        sort($values);

        return $values;
    }

    protected function rebuildSamsa(): void
    {
        $this->app->forgetInstance(SamsaManager::class);
        Facade::clearResolvedInstance('samsa');
    }
}
