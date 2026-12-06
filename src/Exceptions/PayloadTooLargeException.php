<?php

namespace Siberfx\Samsa\Exceptions;

class PayloadTooLargeException extends SamsaException
{
    public static function make(string $topic, ?string $key, int $bytes, int $limit): self
    {
        $for = $key === null ? '' : " (key [{$key}])";

        return new self("The payload for [{$topic}]{$for} is {$bytes} bytes, above samsa.producer.max_payload_bytes ({$limit}). Store large data elsewhere and produce a reference to it.");
    }
}
