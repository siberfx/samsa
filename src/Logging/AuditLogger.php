<?php

namespace Siberfx\Samsa\Logging;

use Carbon\CarbonImmutable;
use Illuminate\Contracts\Events\Dispatcher;
use Illuminate\Log\LogManager;
use Siberfx\Samsa\Events\RecordConsumed;
use Siberfx\Samsa\Events\RecordProduced;

/**
 * One structured audit entry per produced and per consumed record
 * (samsa.audit): who produced what, which group consumed it, and when.
 * Entries go to a log channel, so retention is the channel's rotation.
 * Payloads are never written.
 */
final class AuditLogger
{
    /**
     * @param  array{enabled?: bool, channel?: ?string, user_header?: string}  $config
     */
    public function __construct(
        private readonly LogManager $logs,
        private readonly array $config = [],
    ) {}

    public function enabled(): bool
    {
        return filter_var($this->config['enabled'] ?? false, FILTER_VALIDATE_BOOLEAN);
    }

    public function subscribe(Dispatcher $events): void
    {
        if (! $this->enabled()) {
            return;
        }

        $events->listen(RecordProduced::class, $this->produced(...));
        $events->listen(RecordConsumed::class, $this->consumed(...));
    }

    public function produced(RecordProduced $event): void
    {
        $this->write('produce', [
            'topic' => $event->metadata->topic,
            'partition' => $event->metadata->partition,
            'offset' => $event->metadata->offset,
            'key' => $event->record->key,
            'event_type' => $event->record->eventType,
            'message_id' => $event->record->headers['message_id'] ?? null,
            'producer' => $event->record->headers['producer'] ?? null,
            'user' => $event->record->headers[$this->userHeader()] ?? null,
        ]);
    }

    public function consumed(RecordConsumed $event): void
    {
        $record = $event->record;

        $this->write('consume', [
            'group' => $event->group,
            'topic' => $record->topic,
            'partition' => $record->partition,
            'offset' => $record->offset,
            'key' => $record->key,
            'event_type' => $record->eventType,
            'message_id' => $record->messageId(),
            'user' => $record->header($this->userHeader()),
            'attempt' => $record->deliveryAttempt,
        ]);
    }

    /**
     * @param  array<string, mixed>  $context
     */
    private function write(string $action, array $context): void
    {
        $channel = $this->config['channel'] ?? null;
        $logger = is_string($channel) && $channel !== '' ? $this->logs->channel($channel) : $this->logs->channel();

        $logger->info("[samsa.audit] {$action}", [
            'action' => $action,
            ...$context,
            'at' => CarbonImmutable::now('UTC')->format('Y-m-d\TH:i:s.uP'),
        ]);
    }

    private function userHeader(): string
    {
        return (string) ($this->config['user_header'] ?? 'user_id');
    }
}
