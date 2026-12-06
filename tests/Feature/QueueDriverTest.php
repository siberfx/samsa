<?php

use Carbon\CarbonImmutable;
use Illuminate\Support\Facades\Queue;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Queue\SamsaQueue;
use Siberfx\Samsa\Tests\Fixtures\FailingJob;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\Fixtures\RecordingJob;
use Siberfx\Samsa\Tests\Fixtures\ReleasingJob;
use Siberfx\Samsa\Tests\Support\QueueDriverCase;

uses(QueueDriverCase::class);

beforeEach(function () {
    Journal::reset();
    Samsa::createTopic('laravel-jobs', 4);
});

afterEach(function () {
    CarbonImmutable::setTestNow();
});

test('dispatched jobs run on samsa', function () {
    RecordingJob::dispatch(1);
    RecordingJob::dispatch(2);

    expect(Queue::connection('samsa'))->toBeInstanceOf(SamsaQueue::class);
    expect(Queue::connection('samsa')->size())->toBe(2);

    $this->work();

    expect(Journal::$jobs)->toEqualCanonicalizing([1, 2]);
    expect(Queue::connection('samsa')->size())->toBe(0, 'handled jobs are committed');
});

test('the max jobs limit stops the worker and hands partitions over', function () {
    config(['queue.connections.samsa.max_jobs' => 2]);

    foreach (range(1, 3) as $n) {
        RecordingJob::dispatch($n, 'same-key');
    }

    $this->work();

    expect(Journal::$jobs)->toBe([1, 2]);
    expect(Queue::connection('samsa')->stopReason())->toBe('max-jobs');
    expect($this->app->make('queue.worker')->shouldQuit)->toBeTrue('queue:work is asked to exit');
    $owners = array_map(fn ($lease) => $lease->memberId, Samsa::storage()->leases()->leases('laravel-queue', 'laravel-jobs'));
    expect(array_filter($owners))->toBe([], 'leases are released');
    expect(Queue::connection('samsa')->size())->toBe(1, 'the third job waits for the next process');
});

test('the max time limit stops handing out jobs', function () {
    config(['queue.connections.samsa.max_time' => 0]);

    RecordingJob::dispatch(1);

    expect(Queue::connection('samsa')->pop())->toBeNull();
    expect(Queue::connection('samsa')->stopReason())->toBe('max-time');
});

test('jobs with the same key run in dispatch order', function () {
    foreach (range(1, 20) as $n) {
        RecordingJob::dispatch($n, 'product-7');
    }

    $this->work();

    expect(Journal::$jobs)->toBe(range(1, 20));
});

test('released jobs are retried with an incremented attempt', function () {
    ReleasingJob::dispatch();

    $this->work();

    expect(Journal::$jobs)->toBe([2], 'the job ran again as attempt 2');
    expect(Journal::$attempts)->toBe(2);
});

test('released jobs with a delay wait in the delayed store', function () {
    CarbonImmutable::setTestNow('2026-10-19 10:00:00');
    ReleasingJob::dispatch(60);

    $this->work();
    expect(Journal::$jobs)->toBe([]);
    expect(Queue::connection('samsa')->delayedSize())->toBe(1);

    $this->artisan('samsa:release-delayed')->assertSuccessful();
    expect(Queue::connection('samsa')->delayedSize())->toBe(1, 'not due yet');

    CarbonImmutable::setTestNow('2026-10-19 10:01:01');
    $this->artisan('samsa:release-delayed')->expectsOutputToContain('1 delayed record(s) released')->assertSuccessful();
    $this->work();

    expect(Journal::$jobs)->toBe([2]);
});

test('delayed dispatch', function () {
    CarbonImmutable::setTestNow('2026-10-19 10:00:00');
    RecordingJob::dispatch(1)->delay(now()->addMinutes(5));

    expect(Queue::connection('samsa')->size())->toBe(0);
    expect(Queue::connection('samsa')->delayedSize())->toBe(1);

    CarbonImmutable::setTestNow('2026-10-19 10:05:00');
    Samsa::releaseDelayed();
    $this->work();

    expect(Journal::$jobs)->toBe([1]);
});

test('failing jobs use tries then fail', function () {
    FailingJob::dispatch();

    $this->work();

    expect(Journal::$attempts)->toBe(2, '$tries = 2');
    expect(Journal::$jobs)->toBe(['failed: always fails']);
    expect(Queue::connection('samsa')->size())->toBe(0, 'the failed job was committed past');
});

test('named queues map to topics', function () {
    Samsa::createTopic('media', 1);

    RecordingJob::dispatch(1)->onQueue('media');

    expect(Queue::connection('samsa')->size('media'))->toBe(1);
    expect(Queue::connection('samsa')->size())->toBe(0);

    $this->work(['--queue' => 'media']);

    expect(Journal::$jobs)->toBe([1]);
});

test('clear skips pending jobs', function () {
    RecordingJob::dispatch(1);
    RecordingJob::dispatch(2);

    expect(Queue::connection('samsa')->clear('default'))->toBe(2);
    $this->work();

    expect(Journal::$jobs)->toBe([]);
});

test('oldest pending job time', function () {
    CarbonImmutable::setTestNow('2026-10-19 10:00:00');
    RecordingJob::dispatch(1);
    CarbonImmutable::setTestNow('2026-10-19 11:00:00');
    RecordingJob::dispatch(2);

    expect(Queue::connection('samsa')->creationTimeOfOldestPendingJob())->toBe(CarbonImmutable::parse('2026-10-19 10:00:00')->getTimestamp());
    expect(Queue::connection('samsa')->reservedSize())->toBe(0);
});

test('the fake captures queued jobs', function () {
    Samsa::fake();

    RecordingJob::dispatch(5, 'k');

    Samsa::assertProduced('laravel-jobs', fn (OutgoingRecord $r) => $r->key === 'k' && $r->eventType === SamsaQueue::EVENT_TYPE);
});
