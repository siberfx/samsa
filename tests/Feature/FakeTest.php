<?php

use Illuminate\Support\Facades\DB;
use PHPUnit\Framework\AssertionFailedError;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

test('it records instead of writing', function () {
    $fake = Samsa::fake();

    Samsa::produce('orders', ['id' => 1], key: 42, eventType: 'order.placed');
    Samsa::topic('orders')->key('43')->produce(['id' => 2]);
    Samsa::produceBatch('payments', [new OutgoingRecord('p', ['amount' => 5])]);

    Samsa::assertProduced('orders', fn (OutgoingRecord $r) => $r->payload['id'] === 1 && $r->eventType === 'order.placed');
    Samsa::assertProducedTimes('orders', 2);
    Samsa::assertProducedCount('payments', 1);
    Samsa::assertProducedWithKey('orders', 42);
    Samsa::assertNotProduced('refunds');
    Samsa::assertNotProduced('orders', fn (OutgoingRecord $r) => $r->payload['id'] === 3);

    expect($fake->produced('orders')->map(fn (OutgoingRecord $r) => $r->payload['id'])->all())->toBe([1, 2]);
    expect($this->app->make(SamsaManager::class)->storage()->log()->topic('orders'))->toBeNull('nothing was written');
});

test('failed assertions fail', function () {
    Samsa::fake();

    $this->expectException(AssertionFailedError::class);

    Samsa::assertProduced('orders');
});

test('assert nothing produced', function () {
    Samsa::fake();
    Samsa::assertNothingProduced();

    Samsa::produce('orders', ['id' => 1]);

    $this->expectException(AssertionFailedError::class);
    Samsa::assertNothingProduced();
});

test('only selected topics can be faked', function () {
    Samsa::createTopic('payments', 1);
    Samsa::fake(['orders']);

    Samsa::produce('orders', ['id' => 1]);
    Samsa::produce('payments', ['id' => 2]);

    Samsa::assertProducedCount('orders', 1);
    Samsa::assertNotProduced('payments');
    expect(Samsa::stats()->lag('g', 'payments'))->toBe(1, 'not faked: written for real');
});

test('after commit is faked and honours rollbacks', function () {
    Samsa::fake();

    try {
        DB::transaction(function () {
            Samsa::afterCommit()->produce('orders', ['id' => 1]);

            throw new RuntimeException('rollback');
        });
    } catch (RuntimeException) {
    }

    DB::transaction(fn () => Samsa::afterCommit()->produce('orders', ['id' => 2]));

    Samsa::assertProducedTimes('orders', 1);
    Samsa::assertProduced('orders', fn (OutgoingRecord $r) => $r->payload['id'] === 2);
});

test('named drivers are faked too', function () {
    Samsa::fake();

    Samsa::driver('memory')->produce('orders', ['id' => 1]);

    Samsa::assertProducedCount('orders', 1);
});

test('consume until empty redeliver and assert dead lettered', function () {
    Samsa::createTopic('orders', 2);
    $seen = [];

    Samsa::subscribe('billing', 'orders', function (Record $record) use (&$seen) {
        if ($record->payload['bad'] ?? false) {
            throw new RuntimeException('bad record');
        }

        $seen[] = $record->payload['n'];
    });

    Samsa::produce('orders', ['n' => 1], key: 'a');
    Samsa::produce('orders', ['n' => 2, 'bad' => true], key: 'a');

    expect(Samsa::consumeUntilEmpty('billing', 'orders'))->toBe(2);
    Samsa::assertDeadLettered('billing', 'orders', fn ($failed) => str_contains($failed->exception, 'bad record'));

    Samsa::redeliver('billing', 'orders');
    Samsa::consumeUntilEmpty('billing', ['orders']);

    expect($seen)->toBe([1, 1]);
});
