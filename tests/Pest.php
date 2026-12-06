<?php

use Siberfx\Samsa\Contracts\StorageDriver;
use Siberfx\Samsa\Tests\Support\StorageDriverContractRunner;

/*
|--------------------------------------------------------------------------
| Shared test definitions
|--------------------------------------------------------------------------
|
| Each test file declares its base case with uses(). The helpers below
| register suites that several files share.
|
*/

/**
 * Register one test per method of the shipped StorageDriverContract.
 *
 * @param  Closure(): StorageDriver  $driver  bound to the running test case
 */
function storageDriverContract(Closure $driver): void
{
    foreach (StorageDriverContractRunner::tests() as $method) {
        test(str_replace('_', ' ', substr($method, strlen('test_'))), function () use ($driver, $method) {
            (new StorageDriverContractRunner(fn () => $driver->call($this)))->run($method);
        });
    }
}

require __DIR__.'/Support/end-to-end.php';
