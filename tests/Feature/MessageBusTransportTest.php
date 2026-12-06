<?php

use Carbon\CarbonImmutable;
use Siberfx\MessageBus\Envelope;
use Siberfx\MessageBus\Stamp\DelayStamp;
use Siberfx\MessageBus\Stamp\TransportMessageIdStamp;
use Siberfx\MessageBus\Transport\Serialization\PhpSerializer;
use Siberfx\MessageBus\Transport\TransportManager;
use Siberfx\Samsa\Bus\PartitionKeyStamp;
use Siberfx\Samsa\Bus\SamsaTransport;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\Fixtures\BusOrderPlaced;
use Siberfx\Samsa\Tests\Fixtures\BusPing;
use Siberfx\Samsa\Tests\Support\MessageBusTransportCase;

uses(MessageBusTransportCase::class);

test('the samsa driver is registered with message bus', function () {
    expect($this->app->make(TransportManager::class)->get('events'))->toBeInstanceOf(SamsaTransport::class);
});

test('send get and ack', function () {
    $transport = $this->transport();

    $sent = $transport->send(Envelope::wrap(new BusOrderPlaced('o-1')));
    expect((string) $sent->last(TransportMessageIdStamp::class)?->id)->toMatch('/^\d+:0$/');

    $received = [...$transport->get()];

    expect($received)->toHaveCount(1);
    expect($received[0]->getMessage())->toBeInstanceOf(BusOrderPlaced::class);
    expect($received[0]->getMessage()->orderId)->toBe('o-1');
    expect($transport->getMessageCount())->toBe(1);

    $transport->ack($received[0]);

    expect($transport->getMessageCount())->toBe(0);
    expect([...$transport->get()])->toBe([]);
});

test('partition keys come from the message or a stamp', function () {
    $transport = $this->transport();

    $transport->send(Envelope::wrap(new BusOrderPlaced('o-9')));
    $transport->send(Envelope::wrap(new BusPing, [new PartitionKeyStamp('custom')]));

    $keys = [];

    foreach ([0, 1] as $p) {
        foreach (Samsa::storage()->log()->read('bus-events', $p, null, 10) as $record) {
            $keys[] = $record->key;
            expect(array_keys($record->payload))->toBe(['body', 'headers']);
        }
    }

    sort($keys);
    expect($keys)->toBe(['custom', 'order-o-9']);
});

test('commits only move over finished records', function () {
    Samsa::createTopic('single', 1);
    $transport = new SamsaTransport($this->app, new PhpSerializer, 'single', 'message-bus', null, 10, 30);

    foreach ([1, 2, 3] as $n) {
        $transport->send(Envelope::wrap(new BusPing($n)));
    }

    [$first, $second, $third] = [...$transport->get()];
    $committed = fn () => Samsa::offsets('message-bus', 'single')->committed(0);

    $transport->ack($second);
    expect($committed())->toBeNull('the first record is still in flight');

    $transport->reject($first);
    expect($committed())->toBe('1', 'reject also moves past (message-bus re-sends retries itself)');

    $transport->ack($third);
    expect($committed())->toBe('2');
});

test('delay stamps go through the delayed store', function () {
    CarbonImmutable::setTestNow('2026-10-19 10:00:00');
    $transport = $this->transport();

    $sent = $transport->send(Envelope::wrap(new BusPing(1), [new DelayStamp(60_000)]));

    expect((string) $sent->last(TransportMessageIdStamp::class)?->id)->toStartWith('delayed:');
    expect([...$transport->get()])->toBe([]);

    CarbonImmutable::setTestNow('2026-10-19 10:01:00');
    Samsa::releaseDelayed();
    CarbonImmutable::setTestNow();

    // Same instance: it still leases the partitions it claimed above.
    $received = [...$transport->get()];
    expect($received)->toHaveCount(1);
    expect($received[0]->getMessage()->n)->toBe(1);
});

test('listing and finding pending messages', function () {
    $transport = $this->transport();
    $sent = $transport->send(Envelope::wrap(new BusPing(7)));
    $id = (string) $sent->last(TransportMessageIdStamp::class)?->id;

    $all = [...$transport->all()];
    expect($all)->toHaveCount(1);
    expect($transport->find($id)?->getMessage()->n)->toBe(7);
    expect($transport->find('nope'))->toBeNull();
});

test('bus records are readable by other groups and faked', function () {
    $this->transport()->send(Envelope::wrap(new BusPing(3)));

    $types = [];
    Samsa::subscribe('audit', 'bus-events', function (Record $record) use (&$types) {
        $types[] = $record->eventType;
    });
    Samsa::consumeUntilEmpty('audit', 'bus-events');

    expect($types)->toBe([BusPing::class]);

    Samsa::fake();
    $this->transport()->send(Envelope::wrap(new BusPing(4)));
    Samsa::assertProduced('bus-events', fn (OutgoingRecord $r) => $r->eventType === BusPing::class);
});
