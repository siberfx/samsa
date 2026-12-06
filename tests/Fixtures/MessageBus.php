<?php

namespace Siberfx\Samsa\Tests\Fixtures;

use Siberfx\Samsa\Bus\HasPartitionKey;

final class BusOrderPlaced implements HasPartitionKey
{
    public function __construct(public string $orderId) {}

    public function partitionKey(): string
    {
        return "order-{$this->orderId}";
    }
}

final class BusPing
{
    public function __construct(public int $n = 0) {}
}
