<?php

namespace Siberfx\Samsa\Producer;

use Carbon\CarbonImmutable;
use Illuminate\Contracts\Cache\Repository as Cache;
use Siberfx\Samsa\Exceptions\RateLimitExceededException;

/**
 * Records-per-second limits for producing, counted per one-second window.
 * With a shared cache store (Redis, database, ...) the limit holds across
 * every process of the app; without a cache it is per process.
 */
final class RateLimiter
{
    /** @var array<string, int> */
    private array $local = [];

    /**
     * @param  array<string, int|string|null>  $topicLimits
     */
    public function __construct(
        private readonly ?Cache $cache,
        private readonly string $client,
        private readonly ?int $globalLimit = null,
        private readonly array $topicLimits = [],
    ) {}

    /**
     * @param  array<string, mixed>  $config  samsa.producer
     */
    public static function fromConfig(?Cache $cache, string $client, array $config): ?self
    {
        $global = $config['rate_limit'] ?? null;
        $topics = array_filter((array) ($config['topic_rate_limits'] ?? []), fn ($limit) => $limit !== null && $limit !== '');

        if (($global === null || $global === '') && $topics === []) {
            return null;
        }

        return new self($cache, $client, $global === null || $global === '' ? null : (int) $global, $topics);
    }

    /**
     * Count $records for $topic, or throw when that would exceed a limit.
     */
    public function hit(string $topic, int $records = 1): void
    {
        $window = CarbonImmutable::now()->getTimestamp();

        if (isset($this->topicLimits[$topic])) {
            $this->consume("topic:{$topic}", (int) $this->topicLimits[$topic], $records, $window, $topic, $topic);
        }

        if ($this->globalLimit !== null) {
            $this->consume('all', $this->globalLimit, $records, $window, $topic, null);
        }
    }

    private function consume(string $bucket, int $limit, int $records, int $window, string $topic, ?string $scope): void
    {
        $key = "samsa:rate:{$this->client}:{$bucket}:{$window}";

        if ($this->cache === null) {
            $this->local = array_filter($this->local, fn ($_, string $k) => str_ends_with($k, ":{$window}"), ARRAY_FILTER_USE_BOTH);
            $count = ($this->local[$key] ?? 0) + $records;

            if ($count > $limit) {
                throw RateLimitExceededException::forTopic($topic, $limit, $scope);
            }

            $this->local[$key] = $count;

            return;
        }

        $this->cache->add($key, 0, 2);
        $count = (int) $this->cache->increment($key, $records);

        if ($count > $limit) {
            $this->cache->decrement($key, $records); // the rejected records don't use up the window

            throw RateLimitExceededException::forTopic($topic, $limit, $scope);
        }
    }
}
