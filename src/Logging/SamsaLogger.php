<?php

namespace Siberfx\Samsa\Logging;

use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Log\LogManager;
use Psr\Log\LoggerInterface;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Events\PartitionAssigned;
use Siberfx\Samsa\Events\PartitionRevoked;
use Siberfx\Samsa\Events\RecordConsumed;
use Siberfx\Samsa\Events\RecordDeadLettered;
use Siberfx\Samsa\Events\RecordFailed;
use Siberfx\Samsa\Events\RecordProduced;
use Siberfx\Samsa\Events\WorkerStopping;
use Siberfx\Samsa\Support\Redactor;

/**
 * Writes Samsa's events to a dedicated log channel (samsa.logging). Only
 * metadata is logged — topic, partition, offset, group, member, message and
 * correlation IDs, redacted headers — never payloads.
 */
final class SamsaLogger
{
    private readonly Redactor $redactor;

    /**
     * @param  array{channel?: ?string, level?: string, log_produces?: bool, log_consumes?: bool, log_failures?: bool, log_rebalances?: bool, redact_fields?: list<string>}  $config
     */
    public function __construct(
        private readonly LogManager $logs,
        private readonly array $config = [],
    ) {
        $this->redactor = new Redactor($config['redact_fields'] ?? ['password', 'token', 'secret', 'api_key']);
    }

    public function enabled(): bool
    {
        return is_string($this->config['channel'] ?? null) && $this->config['channel'] !== '';
    }

    public function subscribe(Dispatcher $events): void
    {
        if (! $this->enabled()) {
            return;
        }

        if ($this->config['log_produces'] ?? false) {
            $events->listen(RecordProduced::class, $this->produced(...));
        }

        if ($this->config['log_consumes'] ?? false) {
            $events->listen(RecordConsumed::class, $this->consumed(...));
        }

        if ($this->config['log_failures'] ?? true) {
            $events->listen(RecordFailed::class, $this->failed(...));
            $events->listen(RecordDeadLettered::class, $this->deadLettered(...));
        }

        if ($this->config['log_rebalances'] ?? true) {
            $events->listen(PartitionAssigned::class, $this->assigned(...));
            $events->listen(PartitionRevoked::class, $this->revoked(...));
            $events->listen(WorkerStopping::class, $this->stopping(...));
        }
    }

    /**
     * Log a warning on the Samsa channel (no-op when logging is off).
     *
     * @param  array<string, mixed>  $context
     */
    public function warning(string $message, array $context = []): void
    {
        $this->logger()?->warning($message, $context);
    }

    public function produced(RecordProduced $event): void
    {
        $this->write($this->level(), 'Record produced', [
            'topic' => $event->metadata->topic,
            'partition' => $event->metadata->partition,
            'offset' => $event->metadata->offset,
            'key' => $event->record->key,
            'event_type' => $event->record->eventType,
            ...$this->ids($event->record->headers),
            'headers' => $this->redactor->redact($event->record->headers),
        ]);
    }

    public function consumed(RecordConsumed $event): void
    {
        $this->write($this->level(), 'Record consumed', [
            'group' => $event->group,
            ...$this->record($event->record),
            'duration_ms' => $event->durationMs === null ? null : round($event->durationMs, 2),
        ]);
    }

    public function failed(RecordFailed $event): void
    {
        $this->write('warning', $event->willRetry ? 'Record failed, retrying' : 'Record failed', [
            'group' => $event->group,
            ...$this->record($event->record),
            'exception' => $event->exception::class,
            'message' => $event->exception->getMessage(),
        ]);
    }

    public function deadLettered(RecordDeadLettered $event): void
    {
        $this->write('error', 'Record dead-lettered', [
            'group' => $event->failed->group,
            'dead_letter_id' => $event->failed->id,
            'attempts' => $event->failed->attempts,
            ...$this->record($event->failed->record),
        ]);
    }

    public function assigned(PartitionAssigned $event): void
    {
        $this->write('info', 'Partition assigned', [
            'group' => $event->group,
            'topic' => $event->topic,
            'partition' => $event->partition,
            'member' => $event->memberId,
        ]);
    }

    public function revoked(PartitionRevoked $event): void
    {
        $this->write($event->lost ? 'warning' : 'info', $event->lost ? 'Partition lease lost' : 'Partition revoked', [
            'group' => $event->group,
            'topic' => $event->topic,
            'partition' => $event->partition,
            'member' => $event->memberId,
        ]);
    }

    public function stopping(WorkerStopping $event): void
    {
        $this->write('info', 'Worker stopping', [
            'group' => $event->group,
            'member' => $event->memberId,
            'reason' => $event->reason,
        ]);
    }

    /**
     * @return array<string, mixed>
     */
    private function record(Record $record): array
    {
        return [
            'topic' => $record->topic,
            'partition' => $record->partition,
            'offset' => $record->offset,
            'key' => $record->key,
            'event_type' => $record->eventType,
            'attempt' => $record->deliveryAttempt,
            ...$this->ids($record->headers),
            'headers' => $this->redactor->redact($record->headers),
        ];
    }

    /**
     * @param  array<string, scalar|null>  $headers
     * @return array{message_id: scalar|null, correlation_id: scalar|null}
     */
    private function ids(array $headers): array
    {
        return [
            'message_id' => $headers['message_id'] ?? null,
            'correlation_id' => $headers['correlation_id'] ?? $headers['x-correlation-id'] ?? $headers['X-Correlation-ID'] ?? null,
        ];
    }

    /**
     * @param  array<string, mixed>  $context
     */
    private function write(string $level, string $message, array $context): void
    {
        $this->logger()?->log($level, "[samsa] {$message}", $context);
    }

    private function level(): string
    {
        return (string) ($this->config['level'] ?? 'info');
    }

    private function logger(): ?LoggerInterface
    {
        return $this->enabled() ? $this->logs->channel((string) $this->config['channel']) : null;
    }
}
