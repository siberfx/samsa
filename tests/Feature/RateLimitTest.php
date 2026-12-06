<?php

use Carbon\CarbonImmutable;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Exceptions\RateLimitExceededException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Producer\RateLimiter;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

function limitProducing(array $producer): void
{
    config(['samsa.producer' => $producer]);
    app(SamsaManager::class)->forgetDrivers();
}

beforeEach(function () {
    CarbonImmutable::setTestNow('2026-01-01 12:00:00');
    Samsa::createTopic('orders', 2);
    Samsa::createTopic('broadcasts', 1);
});

afterEach(fn () => CarbonImmutable::setTestNow());

test('producing is unlimited by default', function () {
    expect(RateLimiter::fromConfig(null, 'database', ['rate_limit' => null, 'topic_rate_limits' => []]))->toBeNull();

    foreach (range(1, 50) as $n) {
        Samsa::produce('orders', ['n' => $n]);
    }

    expect(Samsa::stats()->lag('nobody', 'orders'))->toBe(50);
});

test('the global limit throws within the window and resets with the next second', function () {
    limitProducing(['rate_limit' => 3]);

    Samsa::produce('orders', ['n' => 1]);
    Samsa::produce('broadcasts', ['n' => 2]);
    Samsa::produce('orders', ['n' => 3]);

    expect(fn () => Samsa::produce('orders', ['n' => 4]))->toThrow(RateLimitExceededException::class, 'for all topics');

    CarbonImmutable::setTestNow('2026-01-01 12:00:01');
    Samsa::produce('orders', ['n' => 5]);

    expect(Samsa::stats()->lag('nobody', 'orders') + Samsa::stats()->lag('nobody', 'broadcasts'))->toBe(4);
});

test('topic limits apply to their topic only', function () {
    limitProducing(['topic_rate_limits' => ['broadcasts' => 1]]);

    Samsa::produce('broadcasts', ['n' => 1]);
    Samsa::produce('orders', ['n' => 1]);
    Samsa::produce('orders', ['n' => 2]);

    expect(fn () => Samsa::produce('broadcasts', ['n' => 2]))->toThrow(RateLimitExceededException::class, 'for topic [broadcasts]');
});

test('a batch counts every record and is rejected as a whole', function () {
    limitProducing(['rate_limit' => 3]);

    $records = array_map(fn ($n) => new OutgoingRecord(null, ['n' => $n]), range(1, 4));

    expect(fn () => Samsa::produceBatch('orders', $records))->toThrow(RateLimitExceededException::class);
    expect(Samsa::stats()->lag('nobody', 'orders'))->toBe(0, 'nothing was written');

    Samsa::produceBatch('orders', array_slice($records, 0, 3));
    expect(Samsa::stats()->lag('nobody', 'orders'))->toBe(3, 'the rejected batch did not use up the window');
});

test('delayed releases are not limited', function () {
    limitProducing(['rate_limit' => 1]);

    Samsa::produceLater('orders', new OutgoingRecord(null, ['n' => 1]), 0);
    Samsa::produceLater('orders', new OutgoingRecord(null, ['n' => 2]), 0);

    expect(Samsa::releaseDelayed())->toBe(2);
});

test('without a cache the limit is kept per process', function () {
    $limiter = new RateLimiter(null, 'test', 2);

    $limiter->hit('orders', 2);
    expect(fn () => $limiter->hit('orders'))->toThrow(RateLimitExceededException::class);

    CarbonImmutable::setTestNow('2026-01-01 12:00:01');
    $limiter->hit('orders', 2);
});
