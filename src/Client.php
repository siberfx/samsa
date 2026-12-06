<?php

namespace Siberfx\Samsa;

use Carbon\CarbonImmutable;
use DateTimeInterface;
use Illuminate\Database\DatabaseManager;
use LogicException;
use Siberfx\Samsa\Consumer\OffsetManager;
use Siberfx\Samsa\Consumer\Stats;
use Siberfx\Samsa\Consumer\Worker;
use Siberfx\Samsa\Contracts\DeadLetterStore;
use Siberfx\Samsa\Contracts\DelayedStore;
use Siberfx\Samsa\Contracts\StorageDriver;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Data\RecordMetadata;
use Siberfx\Samsa\Data\RetentionPolicy;
use Siberfx\Samsa\Data\TopicConfig;
use Siberfx\Samsa\Drivers\Database\DatabaseDriver;
use Siberfx\Samsa\Exceptions\CrossConnectionTransactionException;
use Siberfx\Samsa\Exceptions\SamsaException;
use Siberfx\Samsa\Producer\PendingRecord;
use Siberfx\Samsa\Producer\Producer;
use Siberfx\Samsa\Producer\RateLimiter;
use Siberfx\Samsa\Producer\TopicRegistry;

/**
 * Samsa bound to one driver. Samsa::produce() etc. forward to the default client;
 * Samsa::driver('name') returns another one.
 */
class Client
{
    public function __construct(
        private readonly string $name,
        private readonly StorageDriver $driver,
        private readonly Producer $producer,
        private readonly TopicRegistry $topics,
        private readonly ?DatabaseManager $db = null,
        private readonly ?DelayedStore $delayed = null,
        private readonly ?RateLimiter $rateLimiter = null,
    ) {}

    /**
     * Produce a record once a delay has passed. It waits in the delayed store
     * until `samsa:release-delayed` moves it into the topic.
     *
     * @param  DateTimeInterface|int  $availableAt  a moment, or a delay in seconds
     */
    public function produceLater(string $topic, OutgoingRecord $record, DateTimeInterface|int $availableAt): string
    {
        $this->topics->resolve($topic); // fail early on unknown topics
        $this->producer->guardPayloadSize($topic, $record);

        $at = is_int($availableAt) ? CarbonImmutable::now('UTC')->addSeconds($availableAt) : $availableAt;

        return $this->delayed()->schedule($topic, $record, $at);
    }

    /**
     * Move due delayed records into their topics. Returns how many were released.
     */
    public function releaseDelayed(int $limit = 500): int
    {
        return $this->delayed()->release(fn (string $topic, OutgoingRecord $record) => $this->producer->produce($topic, $record), $limit);
    }

    public function delayed(): DelayedStore
    {
        return $this->delayed ?? throw new LogicException("The [{$this->name}] driver has no delayed store.");
    }

    public function name(): string
    {
        return $this->name;
    }

    public function storage(): StorageDriver
    {
        return $this->driver;
    }

    /**
     * @param  array<string, mixed>  $payload
     * @param  array<string, scalar|null>  $headers
     */
    public function produce(
        string $topic,
        array $payload,
        string|int|null $key = null,
        array $headers = [],
        ?string $dedupKey = null,
        ?string $eventType = null,
    ): RecordMetadata {
        $this->guardCrossConnectionTransaction();
        $this->rateLimiter?->hit($topic);

        return $this->producer->produce($topic, new OutgoingRecord(
            key: $key === null ? null : (string) $key,
            payload: $payload,
            headers: $headers,
            dedupKey: $dedupKey,
            eventType: $eventType,
        ));
    }

    /**
     * @param  list<OutgoingRecord>  $records
     * @return list<RecordMetadata>
     */
    public function produceBatch(string $topic, array $records): array
    {
        $this->guardCrossConnectionTransaction();
        $this->rateLimiter?->hit($topic, count($records));

        return $this->producer->produceBatch($topic, $records);
    }

    public function topic(string $topic): PendingRecord
    {
        return new PendingRecord($this->produce(...), $topic);
    }

    /**
     * Produce only once the surrounding database transaction commits.
     */
    public function afterCommit(): AfterCommit
    {
        return new AfterCommit($this->produce(...), $this->db);
    }

    public function createTopic(string $name, ?int $partitions = null, ?RetentionPolicy $retention = null): TopicConfig
    {
        $config = $this->driver->log()->ensureTopic($this->topics->configured($name, $partitions, $retention));
        $this->topics->forget($name);

        return $config;
    }

    public function growTopic(string $name, int $partitions): TopicConfig
    {
        $config = $this->driver->log()->growPartitions($name, $partitions);
        $this->topics->forget($name);

        return $config;
    }

    public function deleteTopic(string $name): void
    {
        $this->driver->log()->deleteTopic($name);
        $this->topics->forget($name);
    }

    public function topics(): TopicRegistry
    {
        return $this->topics;
    }

    public function offsets(string $group, string $topic): OffsetManager
    {
        return new OffsetManager($this->driver, $group, $topic);
    }

    public function stats(): Stats
    {
        return new Stats($this->driver);
    }

    public function deadLetters(): DeadLetterStore
    {
        return $this->driver->deadLetters();
    }

    /**
     * Re-produce a dead letter to its original topic and remove it from the store.
     * The message_id header is kept so consumers can recognise the duplicate.
     */
    public function retryDeadLetter(string $id): ?RecordMetadata
    {
        $failed = $this->driver->deadLetters()->find($id);

        if ($failed === null) {
            return null;
        }

        $record = $failed->record;

        if ($record->header(Worker::REDACTED_HEADER) !== null) {
            throw new SamsaException("Dead letter [{$id}] was redacted when it was stored, so retrying it would produce the masked values. Re-produce the original event instead.");
        }

        $metadata = $this->producer->produce($record->topic, new OutgoingRecord(
            key: $record->key,
            payload: $record->payload,
            headers: [...$record->headers, 'samsa-retry-of' => "{$record->topic}/{$record->partition}/{$record->offset}"],
            eventType: $record->eventType,
        ));

        $this->driver->deadLetters()->forget($id);

        return $metadata;
    }

    /**
     * With the database driver on a different connection than an open transaction,
     * the record would silently escape that transaction.
     */
    private function guardCrossConnectionTransaction(): void
    {
        if ($this->db === null || ! $this->driver instanceof DatabaseDriver) {
            return;
        }

        $default = $this->db->connection();
        $samsa = $this->driver->connection();

        if ($default->getName() !== $samsa->getName() && $default->transactionLevel() > 0 && $samsa->transactionLevel() === 0) {
            throw CrossConnectionTransactionException::make((string) $samsa->getName(), (string) $default->getName());
        }
    }
}
