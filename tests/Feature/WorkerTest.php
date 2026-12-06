<?php

use Carbon\CarbonImmutable;
use Illuminate\Support\Facades\Event;
use Illuminate\Support\Sleep;
use Siberfx\Samsa\Consumer\PartitionManager;
use Siberfx\Samsa\Consumer\SubscriptionRegistry;
use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Events\PartitionAssigned;
use Siberfx\Samsa\Events\RecordConsumed;
use Siberfx\Samsa\Events\RecordDeadLettered;
use Siberfx\Samsa\Events\RecordFailed;
use Siberfx\Samsa\Events\WorkerStopping;
use Siberfx\Samsa\Exceptions\LeaseLostException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\Fixtures\FiveAttemptsHandler;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\Fixtures\RecordingBatchHandler;
use Siberfx\Samsa\Tests\Fixtures\RecordingHandler;
use Siberfx\Samsa\Tests\Fixtures\SometimesFailingHandler;
use Siberfx\Samsa\Tests\Support\WorkerCase;

uses(WorkerCase::class);

beforeEach(function () {
    Journal::reset();
    Samsa::createTopic('orders', 4);
});

afterEach(function () {
    CarbonImmutable::setTestNow();
});

test('it consumes everything in order and commits', function () {
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    $this->produce(25, 'user-1');

    $this->consume();

    expect(Journal::payloads())->toBe(range(0, 24));
    expect(Samsa::stats()->lag('billing', 'orders'))->toBe(0);

    Journal::reset();
    $this->consume();
    expect(Journal::payloads())->toBe([], 'nothing is redelivered after a commit');

    Samsa::produce('orders', ['n' => 99], key: 'user-1');
    $this->consume();
    expect(Journal::payloads())->toBe([99], 'only new records are delivered');
});

test('groups are independent', function () {
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    Samsa::subscribe('emails', 'orders', RecordingHandler::class);
    $this->produce(5);

    $this->consume('billing');
    expect(Journal::$records)->toHaveCount(5);

    $this->consume('emails');
    expect(Journal::$records)->toHaveCount(10, 'a second group sees every record again');
});

test('closures can be handlers', function () {
    $seen = [];
    Samsa::subscribe('audit', 'orders', function (Record $record) use (&$seen) {
        $seen[] = $record->payload['n'];
    });
    $this->produce(3);

    $this->consume('audit');

    expect($seen)->toBe([0, 1, 2]);
});

test('failed attempts are retried in place', function () {
    Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
    Samsa::produce('orders', ['n' => 0, 'fail_until_attempt' => 2], key: 'k');
    Samsa::produce('orders', ['n' => 1], key: 'k');

    $this->consume();

    expect(Journal::payloads())->toBe([0, 1], 'order is kept: record 1 waits for record 0');
    expect(Journal::$records[0]->deliveryAttempt)->toBe(3);
    expect(Journal::$attempts)->toBe(4);
    expect(Samsa::deadLetters()->all())->toBe([]);
});

test('records that keep failing are dead lettered and skipped', function () {
    Event::fake([RecordDeadLettered::class, RecordFailed::class]);
    $this->rebuildSamsa();

    Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
    Samsa::produce('orders', ['n' => 0, 'fail' => true], key: 'k');
    Samsa::produce('orders', ['n' => 1], key: 'k');

    $this->consume();

    expect(Journal::payloads())->toBe([1]);
    expect(Samsa::stats()->lag('billing', 'orders'))->toBe(0, 'the dead letter is committed past');

    $failed = Samsa::deadLetters()->all();
    expect($failed)->toHaveCount(1);
    expect($failed[0]->attempts)->toBe(3);
    expect($failed[0]->record->payload['n'])->toBe(0);
    expect($failed[0]->exception)->toContain('record 0 always fails');

    Event::assertDispatchedTimes(RecordFailed::class, 3);
    Event::assertDispatched(RecordDeadLettered::class);
});

test('unrecoverable records skip retries', function () {
    Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
    Samsa::produce('orders', ['n' => 0, 'unrecoverable' => true], key: 'k');

    $this->consume();

    expect(Journal::$attempts)->toBe(1);
    expect(Samsa::deadLetters()->all()[0]->attempts)->toBe(1);
});

test('the retry attribute sets the attempts', function () {
    Samsa::subscribe('billing', 'orders', FiveAttemptsHandler::class);
    Samsa::produce('orders', ['n' => 0], key: 'k');

    $this->consume();

    expect(Journal::$attempts)->toBe(5);
});

test('without dead letters the worker stops and does not commit', function () {
    config(['samsa.dead_letter.enabled' => false]);
    Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
    Samsa::produce('orders', ['n' => 0, 'fail' => true], key: 'k');

    try {
        $this->consume();
        $this->fail('The worker should have thrown.');
    } catch (RuntimeException $e) {
        expect($e->getMessage())->toBe('record 0 always fails');
    }

    expect(Samsa::stats()->lag('billing', 'orders'))->toBe(1);

    $owners = array_filter(array_column(Samsa::stats()->partitions('billing', 'orders'), 'owner'));
    expect($owners)->toBe([], 'leases are released when the worker dies');
});

test('batch handlers receive ordered batches per partition', function () {
    Samsa::subscribe('index', 'orders', RecordingBatchHandler::class);
    $this->produce(7, 'same-key');

    $this->consume('index', ['batchSize' => 3]);

    expect(array_map('count', Journal::$batches))->toBe([3, 3, 1]);
    expect(Journal::payloads())->toBe(range(0, 6));
});

test('a failing batch falls back to single records', function () {
    Samsa::subscribe('index', 'orders', RecordingBatchHandler::class);
    Samsa::produce('orders', ['n' => 0], key: 'k');
    Samsa::produce('orders', ['n' => 1, 'fail' => true], key: 'k');
    Samsa::produce('orders', ['n' => 2], key: 'k');

    $this->consume('index', ['batchSize' => 10]);

    expect(Journal::payloads())->toBe([0, 2]);
    expect(Samsa::deadLetters()->all())->toHaveCount(1);
    expect(Samsa::deadLetters()->all()[0]->record->payload['n'])->toBe(1);
    expect(Samsa::stats()->lag('index', 'orders'))->toBe(0);
});

test('a new group can start from the latest offset', function () {
    Samsa::subscribe('fresh', 'orders', RecordingHandler::class);
    $this->produce(5);

    $this->consume('fresh', ['startFrom' => 'latest']);
    expect(Journal::payloads())->toBe([]);

    Samsa::produce('orders', ['n' => 'new'], key: 'k');
    $this->consume('fresh', ['startFrom' => 'latest']);
    expect(Journal::payloads())->toBe(['new']);
});

test('once processes one batch per partition', function () {
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    $this->produce(5, 'k');

    $this->consume('billing', ['once' => true, 'batchSize' => 2, 'stopWhenEmpty' => false]);

    expect(Journal::payloads())->toBe([0, 1]);
    expect(Samsa::stats()->lag('billing', 'orders'))->toBe(3);
});

test('max records stops the worker and commits what was done', function () {
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    $this->produce(10, 'k');

    $this->consume('billing', ['maxRecords' => 4]);

    expect(Journal::payloads())->toBe([0, 1, 2, 3]);
    expect(Samsa::stats()->lag('billing', 'orders'))->toBe(6);
});

test('record commit mode commits each record', function () {
    $worker = Samsa::worker();

    Samsa::subscribe('billing', 'orders', function (Record $record) use ($worker) {
        Journal::$records[] = $record;

        if ($record->payload['n'] === 2) {
            $worker->stop('test');
        }
    });

    $this->produce(6, 'k');

    $worker->run('billing', ['orders'], new WorkerOptions(commit: 'record', batchSize: 100));

    expect(Journal::payloads())->toBe([0, 1, 2]);
    expect(Samsa::stats()->lag('billing', 'orders'))->toBe(3);
});

test('worker events', function () {
    Event::fake([PartitionAssigned::class, RecordConsumed::class, WorkerStopping::class]);
    $this->rebuildSamsa();

    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    $this->produce(2);

    $this->consume();

    Event::assertDispatchedTimes(PartitionAssigned::class, 4);
    Event::assertDispatchedTimes(RecordConsumed::class, 2);
    Event::assertDispatched(WorkerStopping::class, fn (WorkerStopping $e) => $e->reason === 'empty');
});

test('a missing subscription is reported', function () {
    $this->expectException(InvalidArgumentException::class);

    $this->consume('nobody');
});

test('subscriptions from config', function () {
    config(['samsa.subscriptions' => ['billing' => ['orders' => RecordingHandler::class]]]);
    $this->app->forgetInstance(SubscriptionRegistry::class);
    $this->produce(1);

    $this->consume();

    expect(Journal::$records)->toHaveCount(1);
});

test('partitions are shared fairly and rebalanced', function () {
    Samsa::createTopic('wide', 8);
    $storage = Samsa::storage();
    $options = new WorkerOptions;

    $a = new PartitionManager($storage, 'billing', 'wide', 'member-a', $options);
    $b = new PartitionManager($storage, 'billing', 'wide', 'member-b', $options);

    $a->rebalance();
    expect($a->owned())->toHaveCount(8, 'a lone member takes everything');

    $b->rebalance();
    expect($b->owned())->toBe([], 'nothing is free yet');

    $changes = $a->rebalance();
    expect($changes['revoked'])->toHaveCount(4, 'a releases its surplus once b has joined');

    $b->rebalance();
    expect($a->owned())->toHaveCount(4);
    expect($b->owned())->toHaveCount(4);
    expect(array_intersect($a->owned(), $b->owned()))->toBe([], 'no partition has two owners');
    expect($this->sorted([...$a->owned(), ...$b->owned()]))->toBe(range(0, 7));
});

test('a crashed members partitions are taken over after the lease expires', function () {
    Samsa::createTopic('wide', 4);
    $storage = Samsa::storage();
    $options = new WorkerOptions(leaseSeconds: 30, heartbeatSeconds: 10);

    CarbonImmutable::setTestNow('2026-01-01 00:00:00');
    $a = new PartitionManager($storage, 'billing', 'wide', 'member-a', $options);
    $a->rebalance();
    $storage->offsets()->commit('billing', 'wide', 0, '7', 'member-a');

    // member-a is killed: no release, no more heartbeats.
    $b = new PartitionManager($storage, 'billing', 'wide', 'member-b', $options);
    $b->rebalance();
    expect($b->owned())->toBe([]);

    CarbonImmutable::setTestNow('2026-01-01 00:00:31');
    $b->rebalance();
    expect($b->owned())->toBe([0, 1, 2, 3]);
    expect($storage->offsets()->committed('billing', 'wide', 0))->toBe('7', 'b resumes from the last commit');

    $this->expectException(LeaseLostException::class);
    $storage->offsets()->commit('billing', 'wide', 0, '9', 'member-a');
});

test('explicit partitions disable fair share', function () {
    Samsa::createTopic('wide', 8);
    $manager = new PartitionManager(Samsa::storage(), 'billing', 'wide', 'member-a', new WorkerOptions(partitions: [1, 5, 99]));

    $manager->rebalance();

    expect($manager->owned())->toBe([1, 5]);
});

test('seek replays records', function () {
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    $this->produce(3, 'k');
    $this->consume();

    Journal::reset();
    Samsa::offsets('billing', 'orders')->seekToEarliest();
    $this->consume();

    expect(Journal::payloads())->toBe([0, 1, 2]);
});

test('the consume command', function () {
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    $this->produce(3);

    $this->artisan('samsa:consume', ['group' => 'billing', 'topic' => ['orders'], '--stop-when-empty' => true, '--batch' => 2])
        ->assertSuccessful();

    expect(Journal::$records)->toHaveCount(3);
});

test('max records per second throttles the worker', function () {
    Sleep::fake(syncWithCarbon: true);
    CarbonImmutable::setTestNow('2026-01-01 00:00:00');
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    $this->produce(5);

    $this->consume(options: ['maxRecordsPerSecond' => 10]);

    expect(Journal::payloads())->toBe([0, 1, 2, 3, 4]);
    $elapsed = CarbonImmutable::now()->diffInMilliseconds(CarbonImmutable::parse('2026-01-01 00:00:00'), true);
    expect($elapsed)->toBeGreaterThanOrEqual(400.0)->toBeLessThan(1000.0);
});

test('the worker pauses after consecutive dead letters', function () {
    Sleep::fake(syncWithCarbon: true);
    CarbonImmutable::setTestNow('2026-01-01 00:00:00');
    Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
    $this->produce(1, extra: ['fail' => true]);
    $this->produce(1, extra: ['fail' => true]);
    $this->produce(1);

    Samsa::worker()->setOutput(function () {})
        ->run('billing', ['orders'], WorkerOptions::fromConfig((array) config('samsa.consumer'), [
            'stopWhenEmpty' => true, 'pauseAfterFailures' => 2, 'pauseSeconds' => 5,
        ]));

    expect(Samsa::deadLetters()->all())->toHaveCount(2);
    expect(CarbonImmutable::now()->diffInSeconds(CarbonImmutable::parse('2026-01-01 00:00:00'), true))->toBeGreaterThanOrEqual(5.0);
});

test('backpressure options are validated', function () {
    expect(fn () => new WorkerOptions(maxRecordsPerSecond: 0))->toThrow(InvalidArgumentException::class)
        ->and(fn () => new WorkerOptions(pauseAfterFailures: 0))->toThrow(InvalidArgumentException::class);

    $options = WorkerOptions::fromConfig(['max_records_per_second' => '50', 'pause_after_failures' => 3, 'pause_seconds' => 10]);
    expect($options->maxRecordsPerSecond)->toBe(50)->and($options->pauseAfterFailures)->toBe(3)->and($options->pauseSeconds)->toBe(10);
});
