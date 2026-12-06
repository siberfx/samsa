<?php

use Carbon\CarbonImmutable;
use Illuminate\Support\Facades\Queue;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\Fixtures\RecordingJob;
use Siberfx\Samsa\Tests\Fixtures\ReleasingJob;

/**
 * The worker, queue driver and delayed records against a network driver.
 * Used by the NATS and Redis end-to-end files together with a DriverEndToEndCase.
 */
function driverEndToEndTests(): void
{
    test('groups consume in order and commit', function () {
        foreach (range(0, 29) as $n) {
            Samsa::produce('orders', ['n' => $n], key: 'user-'.($n % 3));
        }

        $seen = [];
        Samsa::subscribe('billing', 'orders', function (Record $record) use (&$seen) {
            $seen[$record->key][] = $record->payload['n'];
        });

        expect(Samsa::consumeUntilEmpty('billing', 'orders'))->toBe(30);
        expect(Samsa::stats()->lag('billing', 'orders'))->toBe(0);
        expect($seen['user-0'])->toBe(range(0, 29, 3), 'per-key order');

        Samsa::produce('orders', ['n' => 99], key: 'user-0');
        expect(Samsa::consumeUntilEmpty('billing', 'orders'))->toBe(1, 'only new records after a restart');
    });

    test('retries and dead letters', function () {
        $attempts = 0;
        Samsa::subscribe('billing', 'orders', function (Record $record) use (&$attempts) {
            $attempts++;

            if ($record->payload['bad']) {
                throw new RuntimeException('nope');
            }
        });

        Samsa::produce('orders', ['bad' => true], key: 'k');
        Samsa::produce('orders', ['bad' => false], key: 'k');

        Samsa::consumeUntilEmpty('billing', 'orders');

        expect($attempts)->toBe(4, '3 attempts for the bad record, 1 for the good one');
        Samsa::assertDeadLettered('billing', 'orders', fn ($f) => $f->attempts === 3);
        expect(Samsa::stats()->lag('billing', 'orders'))->toBe(0);

        $failed = Samsa::deadLetters()->all()[0];
        $this->artisan('samsa:failed:retry', ['id' => $failed->id])->assertSuccessful();
        expect(Samsa::stats()->lag('billing', 'orders'))->toBe(1, 're-produced to the topic');
    });

    test('seek replays from a time', function () {
        CarbonImmutable::setTestNow('2026-10-01 10:00:00');
        Samsa::produce('orders', ['n' => 'old'], key: 'k');
        CarbonImmutable::setTestNow('2026-10-02 10:00:00');
        Samsa::produce('orders', ['n' => 'new'], key: 'k');

        $seen = [];
        Samsa::subscribe('replay', 'orders', function (Record $record) use (&$seen) {
            $seen[] = $record->payload['n'];
        });

        Samsa::offsets('replay', 'orders')->seekToTimestamp(CarbonImmutable::parse('2026-10-02 00:00:00'));
        Samsa::consumeUntilEmpty('replay', 'orders');

        expect($seen)->toBe(['new']);
    });

    test('queue driver and delayed jobs', function () {
        Samsa::createTopic('jobs', 2);

        RecordingJob::dispatch(1, 'a');
        ReleasingJob::dispatch(30);

        $this->artisan('queue:work', ['connection' => 'samsa', '--stop-when-empty' => true, '--sleep' => 0])->assertSuccessful();
        expect(Journal::$jobs)->toBe([1]);
        expect(Queue::connection('samsa')->delayedSize())->toBe(1);

        CarbonImmutable::setTestNow(CarbonImmutable::now()->addMinute());
        $this->artisan('samsa:release-delayed')->assertSuccessful();
        $this->artisan('queue:work', ['connection' => 'samsa', '--stop-when-empty' => true, '--sleep' => 0])->assertSuccessful();

        expect(Journal::$jobs)->toBe([1, 2]);
    });

    test('status and topic commands', function () {
        Samsa::produce('orders', ['n' => 1], key: 'a');

        $this->artisan('samsa:topic:list')->expectsOutputToContain('orders')->assertSuccessful();
        $this->artisan('samsa:seek', ['group' => 'g', 'topic' => 'orders', '--to' => 'latest'])->assertSuccessful();
        $this->artisan('samsa:status', ['--json' => true])->expectsOutputToContain('"group": "g"')->assertSuccessful();
    });
}
