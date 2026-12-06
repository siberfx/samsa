<?php

namespace Siberfx\Samsa\Tests\Support;

use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Shared setup for Feature/ProducerTest.php.
 */
abstract class ProducerCase extends TestCase
{
    /**
     * @return list<Record>
     */
    protected function partitionRecords(string $topic, int $partition): array
    {
        return Samsa::storage()->log()->read($topic, $partition, null, 1000);
    }
}
