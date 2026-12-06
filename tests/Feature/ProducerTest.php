<?php

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Facades\Facade;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Events\RecordProduced;
use Siberfx\Samsa\Exceptions\CrossConnectionTransactionException;
use Siberfx\Samsa\Exceptions\SerializationException;
use Siberfx\Samsa\Exceptions\TopicNotFoundException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Producer\DefaultPartitioner;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\Support\ProducerCase;

uses(ProducerCase::class);

beforeEach(function () {
    Samsa::createTopic('orders', 8);
});

test('records with the same key are read back in order', function () {
    for ($i = 0; $i < 100; $i++) {
        Samsa::produce('orders', ['n' => $i], key: 'user-42');
    }

    $partition = (new DefaultPartitioner)->partition('user-42', 8);
    $records = $this->partitionRecords('orders', $partition);

    expect($records)->toHaveCount(100);
    expect(array_map(fn (Record $r) => $r->payload['n'], $records))->toBe(range(0, 99));
});

test('different keys spread over partitions and each partition is ordered', function () {
    for ($i = 0; $i < 200; $i++) {
        Samsa::produce('orders', ['key' => 'k'.($i % 20), 'seq' => $i], key: 'k'.($i % 20));
    }

    $used = 0;

    for ($p = 0; $p < 8; $p++) {
        $records = $this->partitionRecords('orders', $p);
        $used += $records === [] ? 0 : 1;

        $lastSeqPerKey = [];

        foreach ($records as $record) {
            $key = $record->payload['key'];
            expect($record->payload['seq'])->toBeGreaterThan($lastSeqPerKey[$key] ?? -1);
            $lastSeqPerKey[$key] = $record->payload['seq'];
        }
    }

    expect($used)->toBeGreaterThan(4);
});

test('standard headers are added and can be overridden', function () {
    config(['app.name' => 'shop']);

    $meta = Samsa::produce('orders', ['n' => 1], key: 'a', headers: ['tenant' => 'acme']);
    $record = $this->partitionRecords('orders', $meta->partition)[0];

    expect($record->header('tenant'))->toBe('acme');
    expect(strlen((string) $record->messageId()))->toBe(26);
    expect($record->header('produced_at'))->not->toBeNull();

    $relayed = Samsa::produce('orders', ['n' => 2], key: 'a', headers: ['message_id' => 'kept']);
    $records = $this->partitionRecords('orders', $relayed->partition);
    expect(end($records)->messageId())->toBe('kept');
});

test('the fluent builder', function () {
    $meta = Samsa::topic('orders')
        ->key(42)
        ->withHeaders(['a' => 1])
        ->withHeaders(['b' => 2])
        ->eventType('order.placed')
        ->dedupKey('placed-42')
        ->produce(['id' => 42]);

    $again = Samsa::topic('orders')->key(42)->dedupKey('placed-42')->produce(['id' => 42]);

    expect($again)->toEqual($meta);

    $record = $this->partitionRecords('orders', $meta->partition)[0];
    expect($record->key)->toBe('42');
    expect($record->eventType)->toBe('order.placed');
    expect($record->header('a'))->toBe(1);
    expect($record->header('b'))->toBe(2);
    expect($this->partitionRecords('orders', $meta->partition))->toHaveCount(1);
});

test('batches keep input order in the returned metadata', function () {
    $records = array_map(fn (int $i) => new OutgoingRecord('k'.($i % 3), ['n' => $i]), range(0, 29));

    $metas = Samsa::produceBatch('orders', $records);

    expect($metas)->toHaveCount(30);

    foreach ($metas as $i => $meta) {
        $stored = array_values(array_filter(
            $this->partitionRecords('orders', $meta->partition),
            fn (Record $r) => $r->offset === $meta->offset,
        ));
        expect($stored[0]->payload['n'])->toBe($i);
    }
});

test('unknown topics throw unless auto create is on', function () {
    try {
        Samsa::produce('payments', ['n' => 1]);
        $this->fail('Expected TopicNotFoundException');
    } catch (TopicNotFoundException) {
    }

    config(['samsa.auto_create_topics' => true, 'samsa.topics.payments' => ['partitions' => 3]]);
    $this->app->forgetInstance(SamsaManager::class);
    Facade::clearResolvedInstance('samsa');

    $meta = Samsa::produce('payments', ['n' => 1]);

    expect(Samsa::storage()->log()->topic('payments')?->partitions)->toBe(3);
    expect($meta->offset)->toBe('0');
});

test('invalid headers are rejected', function () {
    $this->expectException(SerializationException::class);

    Samsa::produce('orders', ['n' => 1], headers: ['nested' => ['not' => 'scalar']]);
});

test('producing inside a rolled back transaction leaves nothing', function () {
    try {
        DB::transaction(function () {
            Samsa::produce('orders', ['n' => 1], key: 'a');

            throw new RuntimeException('rollback');
        });
    } catch (RuntimeException) {
    }

    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(0);

    DB::transaction(fn () => Samsa::produce('orders', ['n' => 2], key: 'a'));
    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(1);
});

test('after commit produces only on commit', function () {
    try {
        DB::transaction(function () {
            Samsa::afterCommit()->produce('orders', ['n' => 1], key: 'a');

            throw new RuntimeException('rollback');
        });
    } catch (RuntimeException) {
    }

    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(0);

    DB::transaction(function () {
        Samsa::afterCommit()->produce('orders', ['n' => 2], key: 'a');
        expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(0, 'not before the commit');
    });

    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(1);

    Samsa::afterCommit()->produce('orders', ['n' => 3], key: 'a');
    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(2, 'immediately without a transaction');
});

test('producing to another connection inside a transaction is refused', function () {
    config([
        'database.connections.events' => ['driver' => 'sqlite', 'database' => ':memory:', 'prefix' => ''],
        'samsa.drivers.database.connection' => 'events',
    ]);
    $this->app->forgetInstance(SamsaManager::class);
    Facade::clearResolvedInstance('samsa');

    $this->expectException(CrossConnectionTransactionException::class);

    DB::transaction(fn () => Samsa::produce('orders', ['n' => 1]));
});

test('a record produced event is dispatched', function () {
    Event::fake([RecordProduced::class]);
    $this->app->forgetInstance(SamsaManager::class);
    Facade::clearResolvedInstance('samsa');

    Samsa::produce('orders', ['n' => 1], key: 'a');

    Event::assertDispatched(RecordProduced::class, fn (RecordProduced $e) => $e->metadata->topic === 'orders' && $e->record->key === 'a');
});

test('the memory driver works through the same api', function () {
    $memory = Samsa::driver('memory');
    $memory->createTopic('orders', 2);

    $meta = $memory->produce('orders', ['n' => 1], key: 'x');

    expect($meta->offset)->toBe('0');
    expect(Samsa::stats()->lag('g', 'orders'))->toBe(0, 'the database driver is untouched');
    expect($memory->stats()->lag('g', 'orders'))->toBe(1);
});
