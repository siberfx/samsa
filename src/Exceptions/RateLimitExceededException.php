<?php

namespace Siberfx\Samsa\Exceptions;

class RateLimitExceededException extends SamsaException
{
    public static function forTopic(string $topic, int $limit, ?string $scope = null): self
    {
        $where = $scope === null ? 'for all topics' : "for topic [{$scope}]";

        return new self("Producing to [{$topic}] would exceed the Samsa rate limit of {$limit} record(s) per second {$where}.");
    }
}
