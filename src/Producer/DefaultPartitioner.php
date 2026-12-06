<?php

namespace Siberfx\Samsa\Producer;

use Siberfx\Samsa\Contracts\Partitioner;

/**
 * Stateless: a key always maps to crc32(key) % partitions, in every process
 * and instance. Records without a key carry no ordering guarantee, so each
 * one goes to a uniformly random partition. There is no per-instance
 * counter to drift in long-running processes (Octane, queue workers).
 */
final class DefaultPartitioner implements Partitioner
{
    public function partition(?string $key, int $partitionCount): int
    {
        if ($key === null) {
            return $partitionCount === 1 ? 0 : random_int(0, $partitionCount - 1);
        }

        // crc32() is always non-negative on 64-bit PHP.
        return crc32($key) % $partitionCount;
    }
}
