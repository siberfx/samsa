<?php

namespace Siberfx\Samsa\Tests\Support;

use Siberfx\Samsa\Support\ConfigValidator;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Shared setup for Feature/CheckCommandTest.php.
 */
abstract class CheckCommandCase extends TestCase
{
    /**
     * @return list<string>
     */
    protected function errors(): array
    {
        return $this->app->make(ConfigValidator::class)->errors();
    }
}
