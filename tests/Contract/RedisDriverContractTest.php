<?php

use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\Support\RedisContractCase;

/**
 * Needs a Redis 6.2+ server: REDIS_HOST=127.0.0.1 vendor/bin/pest
 */
uses(RedisContractCase::class);

storageDriverContract(fn () => $this->app->make(SamsaManager::class)->driver('redis')->storage());
