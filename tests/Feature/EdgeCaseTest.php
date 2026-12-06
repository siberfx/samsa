<?php

use Basis\Nats\Client as NatsClient;
use Illuminate\Support\Facades\Event;
use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Drivers\Nats\NatsConnection;
use Siberfx\Samsa\Drivers\Nats\NatsDriver;
use Siberfx\Samsa\Events\PartitionRevoked;
use Siberfx\Samsa\Exceptions\DriverException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Serialization\JsonSerializer;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

test('an unreachable nats server surfaces as a driver exception', function () {
    if (! class_exists(NatsClient::class)) {
        $this->markTestSkipped('basis-company/nats is not installed.');
    }

    $driver = new NatsDriver(new NatsConnection(['host' => '127.0.0.1', 'port' => 1, 'timeout' => 0.2, 'reconnect' => false]), new JsonSerializer);

    expect(fn () => $driver->log()->topics())->toThrow(DriverException::class);
});

test('a dedup key collision keeps the first record even with a different payload', function () {
    Samsa::createTopic('orders', 4);

    $first = Samsa::produce('orders', ['total' => 10], key: 'o-1', dedupKey: 'placed-o-1');
    $second = Samsa::produce('orders', ['total' => 99], key: 'o-1', dedupKey: 'placed-o-1');

    expect($second)->toEqual($first);
    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(1);

    $stored = Samsa::storage()->log()->read('orders', $first->partition, null, 10);
    expect($stored)->toHaveCount(1)->and($stored[0]->payload)->toBe(['total' => 10]);
});

test('duplicates inside one batch are written once', function () {
    Samsa::createTopic('orders', 1);

    $metadata = Samsa::produceBatch('orders', [
        new OutgoingRecord('k', ['n' => 1], dedupKey: 'same'),
        new OutgoingRecord('k', ['n' => 2], dedupKey: 'same'),
        new OutgoingRecord('k', ['n' => 3]),
    ]);

    expect($metadata[1])->toEqual($metadata[0]);
    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(2);
});

test('a worker that loses its lease mid batch commits nothing and the records are redelivered', function () {
    Samsa::createTopic('orders', 1);
    foreach (range(1, 3) as $n) {
        Samsa::produce('orders', ['n' => $n], key: 'k');
    }

    Event::fake([PartitionRevoked::class]);
    app(SamsaManager::class)->forgetDrivers();

    $worker = Samsa::worker();
    $handled = [];

    Samsa::subscribe('billing', 'orders', function (Record $record) use (&$handled, $worker) {
        $handled[] = $record->payload['n'];

        if ($record->payload['n'] === 2) {
            // Another member takes the partition over, e.g. after a long GC pause.
            $leases = Samsa::storage()->leases();
            $leases->release('billing', 'orders', 0, $worker->memberId());
            $leases->acquire('billing', 'orders', 0, 'thief', 30);
        }
    });

    $worker->run('billing', ['orders'], WorkerOptions::fromConfig((array) config('samsa.consumer'), ['stopWhenEmpty' => true]));

    expect($handled)->toBe([1, 2, 3]);
    expect(Samsa::storage()->offsets()->committed('billing', 'orders', 0))->toBeNull('the fenced commit was refused');
    Event::assertDispatched(PartitionRevoked::class, fn (PartitionRevoked $e) => $e->lost && $e->partition === 0);

    // The thief goes away; the next worker starts over from the last commit.
    Samsa::storage()->leases()->release('billing', 'orders', 0, 'thief');
    $handled = [];
    Samsa::consumeUntilEmpty('billing', 'orders');

    expect($handled)->toBe([1, 2, 3]);
    expect(Samsa::stats()->lag('billing', 'orders'))->toBe(0);
});
