<?php

namespace Siberfx\Samsa\Tests\Support;

use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Shared setup for Feature/DeadLetterRetentionTest.php.
 */
abstract class DeadLetterRetentionCase extends TestCase
{
    protected function consume(): void
    {
        Samsa::worker()->run('billing', ['orders'], WorkerOptions::fromConfig((array) config('samsa.consumer'), ['stopWhenEmpty' => true]));
    }
}
