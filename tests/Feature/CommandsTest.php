<?php

use Carbon\CarbonImmutable;
use Illuminate\Support\Facades\Facade;
use Siberfx\Samsa\Consumer\Worker;
use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Data\RetentionPolicy;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\Fixtures\RecordingHandler;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

beforeEach(function () {
    Journal::reset();
});

afterEach(function () {
    CarbonImmutable::setTestNow();
});

test('topic create list alter and delete', function () {
    $this->artisan('samsa:topic:create', ['name' => 'orders', '--partitions' => 4])
        ->expectsOutputToContain('created')
        ->assertSuccessful();

    expect(Samsa::storage()->log()->topic('orders')?->partitions)->toBe(4);

    Samsa::produce('orders', ['n' => 1], key: 'a');

    $this->artisan('samsa:topic:list')
        ->expectsTable(['Topic', 'Partitions', 'Records', 'Retention'], [['orders', 4, 1, '7d']])
        ->assertSuccessful();

    $this->artisan('samsa:topic:alter', ['name' => 'orders', '--partitions' => 6])->assertFailed();
    $this->artisan('samsa:topic:alter', ['name' => 'orders', '--partitions' => 6, '--force' => true])->assertSuccessful();
    expect(Samsa::storage()->log()->topic('orders')?->partitions)->toBe(6);

    $this->artisan('samsa:topic:delete', ['name' => 'orders'])->assertFailed();
    $this->artisan('samsa:topic:delete', ['name' => 'orders', '--force' => true])->assertSuccessful();
    expect(Samsa::storage()->log()->topic('orders'))->toBeNull();
});

test('topics from config', function () {
    config(['samsa.topics' => [
        'orders' => ['partitions' => 4],
        'views' => ['partitions' => 2, 'retention' => ['max_age_seconds' => 3600]],
    ]]);

    $this->artisan('samsa:topic:create', ['--from-config' => true])->assertSuccessful();

    expect(Samsa::storage()->log()->topic('orders')?->partitions)->toBe(4);
    expect(Samsa::storage()->log()->topic('views')?->retention->maxAgeSeconds)->toBe(3600);

    config(['samsa.topics.orders.partitions' => 8]);
    $this->app->forgetInstance(SamsaManager::class);
    Facade::clearResolvedInstance('samsa');

    $this->artisan('samsa:topic:create', ['--from-config' => true])->expectsOutputToContain('kept 4 partitions')->assertSuccessful();
    expect(Samsa::storage()->log()->topic('orders')?->partitions)->toBe(4);

    $this->artisan('samsa:topic:create', ['--from-config' => true, '--force' => true])->assertSuccessful();
    expect(Samsa::storage()->log()->topic('orders')?->partitions)->toBe(8);
});

test('produce command', function () {
    Samsa::createTopic('orders', 2);

    $this->artisan('samsa:produce', ['topic' => 'orders', 'payload' => '{"n": 7}', '--key' => 'a', '--header' => ['tenant:acme'], '--type' => 'order.placed'])
        ->expectsOutputToContain('Produced to orders')
        ->assertSuccessful();

    $this->artisan('samsa:produce', ['topic' => 'orders', 'payload' => '{nope'])->assertFailed();

    $records = [];

    foreach ([0, 1] as $p) {
        $records = [...$records, ...Samsa::storage()->log()->read('orders', $p, null, 10)];
    }

    expect($records)->toHaveCount(1);
    expect($records[0]->payload)->toBe(['n' => 7]);
    expect($records[0]->header('tenant'))->toBe('acme');
    expect($records[0]->eventType)->toBe('order.placed');
});

test('status and groups', function () {
    Samsa::createTopic('orders', 2);
    Samsa::subscribe('billing', 'orders', RecordingHandler::class);
    Samsa::produce('orders', ['n' => 1], key: 'a');
    Samsa::produce('orders', ['n' => 2], key: 'a');

    $this->artisan('samsa:status', ['--json' => true])
        ->expectsOutputToContain('"group": "billing"')
        ->assertSuccessful();

    $this->artisan('samsa:status')->assertSuccessful();

    $this->artisan('samsa:consume', ['group' => 'billing', 'topic' => ['orders'], '--stop-when-empty' => true])->assertSuccessful();

    expect(Samsa::stats()->lag('billing', 'orders'))->toBe(0);

    $this->artisan('samsa:groups')
        ->expectsTable(['Group', 'Topic', 'Members', 'Lag'], [['billing', 'orders', 0, 0]])
        ->assertSuccessful();
});

test('seek command', function () {
    Samsa::createTopic('orders', 1);

    foreach (range(0, 4) as $n) {
        Samsa::produce('orders', ['n' => $n]);
    }

    $this->artisan('samsa:seek', ['group' => 'billing', 'topic' => 'orders', '--to' => 'latest'])->assertSuccessful();
    expect(Samsa::offsets('billing', 'orders')->committed(0))->toBe('4');

    $this->artisan('samsa:seek', ['group' => 'billing', 'topic' => 'orders', '--to' => 'offset:2', '--partition' => 0])->assertSuccessful();
    expect(Samsa::offsets('billing', 'orders')->committed(0))->toBe('1', 'offset:2 means record 2 is delivered next');

    $this->artisan('samsa:seek', ['group' => 'billing', 'topic' => 'orders', '--to' => 'earliest', '--dry-run' => true])->assertSuccessful();
    expect(Samsa::offsets('billing', 'orders')->committed(0))->toBe('1');

    $this->artisan('samsa:seek', ['group' => 'emails', 'topic' => 'orders', '--to' => 'group:billing'])->assertSuccessful();
    expect(Samsa::offsets('emails', 'orders')->committed(0))->toBe('1');

    $this->artisan('samsa:seek', ['group' => 'billing', 'topic' => 'orders'])->assertFailed();
});

test('seek to a time', function () {
    Samsa::createTopic('orders', 1);

    CarbonImmutable::setTestNow('2026-03-01 08:00:00');
    Samsa::produce('orders', ['n' => 0]);
    CarbonImmutable::setTestNow('2026-03-02 08:00:00');
    Samsa::produce('orders', ['n' => 1]);

    $this->artisan('samsa:seek', ['group' => 'billing', 'topic' => 'orders', '--to' => 'time:2026-03-02T00:00:00Z'])->assertSuccessful();

    expect(Samsa::offsets('billing', 'orders')->committed(0))->toBe('0');
});

test('failed commands', function () {
    Samsa::createTopic('orders', 1);
    $attempts = 0;
    Samsa::subscribe('billing', 'orders', function (Record $record) use (&$attempts) {
        $attempts++;

        if ($attempts <= 3) {
            throw new RuntimeException('gateway down');
        }

        Journal::$records[] = $record;
    });

    Samsa::produce('orders', ['n' => 1], key: 'a');
    $this->artisan('samsa:consume', ['group' => 'billing', 'topic' => ['orders'], '--stop-when-empty' => true])->assertSuccessful();

    $failed = Samsa::deadLetters()->all();
    expect($failed)->toHaveCount(1);
    $id = $failed[0]->id;

    $this->artisan('samsa:failed')->expectsOutputToContain($id)->assertSuccessful();
    $this->artisan('samsa:failed:show', ['id' => $id])->expectsOutputToContain('gateway down')->assertSuccessful();
    $this->artisan('samsa:failed:show', ['id' => 'missing'])->assertFailed();

    $this->artisan('samsa:failed:retry', ['id' => $id, '--in-place' => true])->expectsOutputToContain('handled')->assertSuccessful();
    expect(Samsa::deadLetters()->all())->toBe([]);
    expect(Journal::payloads())->toBe([1]);
});

test('failed retry re produces with the same message id', function () {
    Samsa::createTopic('orders', 1);
    Samsa::subscribe('billing', 'orders', fn () => throw new RuntimeException('no'));
    Samsa::produce('orders', ['n' => 1], key: 'a');
    $this->artisan('samsa:consume', ['group' => 'billing', 'topic' => ['orders'], '--stop-when-empty' => true]);

    $original = Samsa::storage()->log()->read('orders', 0, null, 1)[0];

    $this->artisan('samsa:failed:retry', ['--all' => true])->expectsOutputToContain('re-produced')->assertSuccessful();

    $records = Samsa::storage()->log()->read('orders', 0, null, 10);
    expect($records)->toHaveCount(2);
    expect($records[1]->messageId())->toBe($original->messageId());
    expect($records[1]->header('samsa-retry-of'))->toBe('orders/0/0');
    expect(Samsa::deadLetters()->all())->toBe([]);
});

test('failed forget and flush', function () {
    Samsa::createTopic('orders', 1);
    Samsa::produce('orders', ['n' => 1]);
    $record = Samsa::storage()->log()->read('orders', 0, null, 1)[0];

    CarbonImmutable::setTestNow('2026-01-01');
    $old = Samsa::deadLetters()->store('billing', $record, new RuntimeException('x'), 1);
    CarbonImmutable::setTestNow('2026-02-01');
    $new = Samsa::deadLetters()->store('billing', $record, new RuntimeException('y'), 1);

    $this->artisan('samsa:failed:flush', ['--older-than' => '7d'])->expectsOutputToContain('1 dead letter')->assertSuccessful();
    expect(Samsa::deadLetters()->find($old->id))->toBeNull();

    $this->artisan('samsa:failed:forget', ['id' => $new->id])->assertSuccessful();
    $this->artisan('samsa:failed:forget', ['id' => $new->id])->assertFailed();
});

test('prune command respects the slowest consumer', function () {
    Samsa::createTopic('orders', 1, new RetentionPolicy(maxRecordsPerPartition: 2, respectSlowestConsumer: true));

    foreach (range(0, 5) as $n) {
        Samsa::produce('orders', ['n' => $n]);
    }

    Samsa::offsets('billing', 'orders')->seekToOffset(0, '2'); // committed = 1

    $this->artisan('samsa:prune')->expectsOutputToContain('2 record(s) deleted')->assertSuccessful();

    Samsa::offsets('billing', 'orders')->seekToLatest();
    $this->artisan('samsa:prune')->expectsOutputToContain('2 record(s) deleted')->assertSuccessful();

    expect(array_map(fn (Record $r) => $r->payload['n'], Samsa::storage()->log()->read('orders', 0, null, 10)))->toBe([4, 5]);

    $this->artisan('samsa:prune', ['--dry-run' => true])->expectsOutputToContain('max per partition: 2')->assertSuccessful();
});

test('restart command stops running workers', function () {
    Samsa::createTopic('orders', 1);
    Samsa::subscribe('billing', 'orders', function () {
        $this->artisan('samsa:restart')->assertSuccessful();
    });
    Samsa::produce('orders', ['n' => 1]);
    Samsa::produce('orders', ['n' => 2]);

    $worker = Samsa::worker();
    $worker->run('billing', ['orders'], new WorkerOptions(batchSize: 1));

    expect(cache()->get(Worker::RESTART_CACHE_KEY))->not->toBeNull();
    expect($worker->processed())->toBe(1, 'the worker exits after the batch in which the restart was requested');
});

test('tail command', function () {
    Samsa::createTopic('orders', 1);
    Samsa::produce('orders', ['n' => 1], key: 'a', eventType: 'x.y');

    $this->artisan('samsa:tail', ['topic' => 'orders', '--from' => 'earliest', '--limit' => 1])
        ->expectsOutputToContain('type=x.y')
        ->assertSuccessful();
});

test('status shows delayed records per topic', function () {
    Samsa::createTopic('orders', 1);
    Samsa::createTopic('emails', 1);
    Samsa::produceLater('orders', new OutgoingRecord(null, ['n' => 1]), 60);
    Samsa::produceLater('orders', new OutgoingRecord(null, ['n' => 2]), 60);
    Samsa::produceLater('emails', new OutgoingRecord(null, ['n' => 3]), 60);

    expect(Samsa::delayed()->count('orders'))->toBe(2);

    $this->artisan('samsa:status')
        ->expectsOutputToContain('Delayed records on [orders]')
        ->assertSuccessful();

    $this->artisan('samsa:status', ['--delayed' => true])
        ->expectsTable(['Topic', 'Delayed'], [['emails', 1], ['orders', 2]])
        ->assertSuccessful();

    $this->artisan('samsa:status', ['--delayed' => true, '--json' => true, '--topic' => 'orders'])
        ->expectsOutputToContain('"orders": 2')
        ->assertSuccessful();
});
