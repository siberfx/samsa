<?php

use Carbon\CarbonImmutable;
use Illuminate\Support\Facades\DB;
use Siberfx\Samsa\Idempotency\OnlyOnce;
use Siberfx\Samsa\Testing\RecordFactory;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

test('the callback runs once per scope and message', function () {
    $onlyOnce = $this->app->make(OnlyOnce::class);
    $record = RecordFactory::make('orders', ['points' => 50]);
    $runs = 0;

    expect($onlyOnce->run('loyalty', $record, function () use (&$runs) {
        $runs++;
    }))->toBeTrue();
    expect($onlyOnce->run('loyalty', $record->withDeliveryAttempt(2), function () use (&$runs) {
        $runs++;
    }))->toBeFalse();
    expect($onlyOnce->run('analytics', $record, function () use (&$runs) {
        $runs++;
    }))->toBeTrue('scopes are independent');

    expect($runs)->toBe(2);
});

test('a failing callback does not mark the message processed', function () {
    $onlyOnce = $this->app->make(OnlyOnce::class);
    $record = RecordFactory::make('orders');

    try {
        $onlyOnce->run('loyalty', $record, fn () => throw new RuntimeException('boom'));
    } catch (RuntimeException) {
    }

    expect($onlyOnce->run('loyalty', $record, fn () => null))->toBeTrue('the marker rolled back with the failure');
});

test('prune removes old markers', function () {
    $onlyOnce = $this->app->make(OnlyOnce::class);

    CarbonImmutable::setTestNow('2026-01-01');
    $onlyOnce->run('s', RecordFactory::make('orders'), fn () => null);
    CarbonImmutable::setTestNow('2026-02-01');
    $onlyOnce->run('s', RecordFactory::make('orders'), fn () => null);

    expect($onlyOnce->prune(CarbonImmutable::parse('2026-01-15')))->toBe(1);
    expect(DB::table('samsa_processed')->count())->toBe(1);

    CarbonImmutable::setTestNow();
});
