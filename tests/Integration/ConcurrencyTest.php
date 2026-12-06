<?php

use Illuminate\Support\Facades\DB;
use Illuminate\Support\Facades\Schema;
use Siberfx\Samsa\Drivers\Nats\NatsDriver;
use Siberfx\Samsa\Drivers\Redis\RedisDriver;
use Siberfx\Samsa\Drivers\Redis\RedisLogStore;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\Support\ConcurrencyCase;
use Symfony\Component\Process\Process;

/**
 * Real multi-process tests. They need a database server shared by processes:
 *
 *   SAMSA_TEST_DB_CONNECTION=mysql DB_DATABASE=samsa_test DB_USERNAME=root vendor/bin/pest --testsuite Integration
 */
uses(ConcurrencyCase::class);

afterEach(function () {
    if ($this->natsPrefix !== null) {
        $storage = Samsa::storage();

        if ($storage instanceof NatsDriver) {
            $storage->destroy();
        }
    }

    if ($this->redisPrefix !== null) {
        $storage = Samsa::storage();

        if ($storage instanceof RedisDriver) {
            $storage->destroy();
        }
    }

    Schema::dropIfExists('samsa_it_consumed');
});

test('concurrent producers never leave gaps or reorder keys', function () {
    $writers = 8;
    $perWriter = 300;

    $processes = array_map(fn (int $w) => $this->child('produce', "w{$w}", $perWriter), range(1, $writers));
    $this->waitFor($processes);

    $total = 0;
    $perWriterCount = [];

    for ($p = 0; $p < self::PARTITIONS; $p++) {
        $records = Samsa::storage()->log()->read('race', $p, null, 100_000);
        $total += count($records);

        foreach ($records as $record) {
            $perWriterCount[$record->payload['writer']] = ($perWriterCount[$record->payload['writer']] ?? 0) + 1;
        }

        $offsets = array_map(fn ($r) => $this->redisPrefix === null ? (int) $r->offset : $r->offset, $records);

        if ($this->onNats() || $this->redisPrefix !== null) {
            // JetStream sequences / Redis entry IDs are stream-global: increasing per partition, not contiguous.
            $sorted = array_values(array_unique($offsets));
            usort($sorted, fn ($a, $b) => is_int($a) ? $a <=> $b : RedisLogStore::compare($a, $b));
            expect($offsets)->toBe($sorted, "partition {$p}: offsets must strictly increase");
        } else {
            expect($offsets)->toBe(range(0, count($records) - 1), "partition {$p}: offsets must be contiguous from 0, with no gaps or duplicates");
        }

        $lastSeq = [];

        foreach ($records as $record) {
            $key = $record->key;
            expect($record->payload['seq'])->toBeGreaterThan($lastSeq[$key] ?? -1, "key {$key} was reordered");
            $lastSeq[$key] = $record->payload['seq'];
        }
    }

    ksort($perWriterCount);
    expect($total)->toBe($writers * $perWriter, 'every record was written exactly once: '.json_encode([
        'per_writer' => $perWriterCount,
        'outputs' => array_map(fn (Process $p) => $p->getExitCode().' '.$p->getOutput().$p->getErrorOutput(), $processes),
    ], JSON_PRETTY_PRINT));
});

test('workers share partitions survive a kill and lose nothing', function () {
    for ($i = 0; $i < 400; $i++) {
        Samsa::produce('race', ['writer' => 'w', 'seq' => $i], key: 'k'.($i % 40));
    }

    $a = $this->child('consume', 'race-group', 30);
    usleep(1_500_000);
    $b = $this->child('consume', 'race-group', 30);
    $c = $this->child('consume', 'race-group', 30);
    usleep(2_500_000);

    $a->stop(0); // hard kill: no graceful release, its leases must expire
    $this->waitFor([$b, $c]);

    $rows = DB::table('samsa_it_consumed')->get();
    // Every record carries a unique seq; Redis entry IDs don't fit the integer offset column.
    $distinct = $rows->map(fn ($r) => (int) $r->seq)->unique();

    expect($distinct->count())->toBe(400, 'every record was processed at least once: '.json_encode([
        'status' => Samsa::stats()->partitions('race-group', 'race'),
        'per_member' => $rows->countBy('member'),
        'per_partition' => $rows->countBy('partition'),
        'b' => $b->getOutput().$b->getErrorOutput(),
    ], JSON_PRETTY_PRINT));
    expect(Samsa::stats()->lag('race-group', 'race'))->toBe(0, 'everything was committed in the end');
    expect($rows->pluck('member')->unique()->count())->toBeGreaterThanOrEqual(2, 'the work was shared');

    // Only the killed member's uncommitted in-flight batches may be redelivered.
    expect($rows->count() - 400)->toBeLessThanOrEqual(self::PARTITIONS * 10, 'duplicates are bounded by batch size per partition');

    // Within a partition, each member saw records in offset order.
    foreach ($rows->groupBy(fn ($r) => "{$r->member}|{$r->partition}") as $group => $memberRows) {
        $offsets = $memberRows->sortBy('id')->pluck('seq')->map(fn ($o) => (int) $o)->values()->all();
        $sorted = $offsets;
        sort($sorted);
        expect($offsets)->toBe($sorted, "{$group} processed out of order");
    }
});
