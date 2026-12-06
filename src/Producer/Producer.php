<?php

namespace Siberfx\Samsa\Producer;

use Carbon\CarbonImmutable;
use Closure;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Support\Str;
use Siberfx\Samsa\Contracts\LogStore;
use Siberfx\Samsa\Contracts\Partitioner;
use Siberfx\Samsa\Contracts\Serializer;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Data\RecordMetadata;
use Siberfx\Samsa\Events\RecordProduced;
use Siberfx\Samsa\Exceptions\PayloadTooLargeException;
use Siberfx\Samsa\Exceptions\SerializationException;

final class Producer
{
    public function __construct(
        private readonly LogStore $log,
        private readonly TopicRegistry $topics,
        private readonly Partitioner $partitioner,
        private readonly ?Dispatcher $events = null,
        private readonly string $producerName = 'laravel',
        private readonly ?Serializer $serializer = null,
        private readonly ?int $maxPayloadBytes = null,
        private readonly ?Closure $onRejected = null,
    ) {}

    /**
     * Throw when the serialized payload is above samsa.producer.max_payload_bytes.
     */
    public function guardPayloadSize(string $topic, OutgoingRecord $record): void
    {
        if ($this->maxPayloadBytes === null || $this->serializer === null) {
            return;
        }

        $bytes = strlen($this->serializer->encode($record->payload));

        if ($bytes > $this->maxPayloadBytes) {
            if ($this->onRejected !== null) {
                ($this->onRejected)($topic, $record->key, $bytes, $this->maxPayloadBytes);
            }

            throw PayloadTooLargeException::make($topic, $record->key, $bytes, $this->maxPayloadBytes);
        }
    }

    public function produce(string $topic, OutgoingRecord $record): RecordMetadata
    {
        $config = $this->topics->resolve($topic);
        $this->guardPayloadSize($topic, $record);
        $record = $this->prepare($record);

        $metadata = $this->log->append($topic, $this->partitioner->partition($record->key, $config->partitions), $record);

        $this->events?->dispatch(new RecordProduced($metadata, $record));

        return $metadata;
    }

    /**
     * Records are grouped by partition; order is preserved within each key.
     *
     * @param  array<array-key, OutgoingRecord>  $records  any keys; results follow iteration order
     * @return list<RecordMetadata> in the same order as $records
     */
    public function produceBatch(string $topic, array $records): array
    {
        $config = $this->topics->resolve($topic);
        $byPartition = [];

        foreach ($records as $record) {
            $this->guardPayloadSize($topic, $record); // all or nothing: check before writing any
        }

        foreach (array_values($records) as $index => $record) {
            $record = $this->prepare($record);
            $byPartition[$this->partitioner->partition($record->key, $config->partitions)][$index] = $record;
        }

        $metadata = [];

        foreach ($byPartition as $partition => $partitionRecords) {
            $results = $this->log->appendBatch($topic, $partition, array_values($partitionRecords));

            foreach (array_keys($partitionRecords) as $i => $index) {
                $metadata[$index] = $results[$i];
                $this->events?->dispatch(new RecordProduced($results[$i], $partitionRecords[$index]));
            }
        }

        ksort($metadata);

        return array_values($metadata);
    }

    /**
     * Headers come from application code, so their documented shape is checked
     * here rather than trusted.
     *
     * @param  array<mixed>  $headers
     */
    private static function assertValidHeaders(array $headers): void
    {
        foreach ($headers as $name => $value) {
            if (! is_string($name) || ($value !== null && ! is_scalar($value))) {
                throw new SerializationException('Header values must be scalars or null, keyed by string names.');
            }
        }
    }

    private function prepare(OutgoingRecord $record): OutgoingRecord
    {
        self::assertValidHeaders($record->headers);

        return new OutgoingRecord(
            key: $record->key,
            payload: $record->payload,
            headers: [
                'message_id' => (string) Str::ulid(),
                'produced_at' => CarbonImmutable::now('UTC')->format('Y-m-d\TH:i:s.uP'),
                'producer' => $this->producerName,
                ...$record->headers,
            ],
            dedupKey: $record->dedupKey,
            eventType: $record->eventType,
        );
    }
}
