<?php

use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Runs on SQLite by default; set SAMSA_TEST_DB_CONNECTION=mysql|pgsql to run on a real server.
 */
uses(TestCase::class);

storageDriverContract(fn () => $this->app->make(SamsaManager::class)->driver('database')->storage());
