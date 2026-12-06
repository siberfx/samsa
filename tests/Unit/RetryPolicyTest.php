<?php

use Siberfx\Samsa\Attributes\Retry;
use Siberfx\Samsa\Consumer\RetryPolicy;
use Siberfx\Samsa\Contracts\Handler;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Exceptions\UnrecoverableRecordException;

test('retries until max attempts', function () {
    $policy = new RetryPolicy(maxAttempts: 3);
    $e = new RuntimeException;

    expect($policy->shouldRetry($e, 1))->toBeTrue();
    expect($policy->shouldRetry($e, 2))->toBeTrue();
    expect($policy->shouldRetry($e, 3))->toBeFalse();
});

test('unrecoverable and dont retry exceptions are not retried', function () {
    $policy = new RetryPolicy(maxAttempts: 5, dontRetry: [LogicException::class]);

    expect($policy->shouldRetry(new UnrecoverableRecordException, 1))->toBeFalse();
    expect($policy->shouldRetry(new DomainException, 1))->toBeFalse('subclasses of dont_retry entries match');
    expect($policy->shouldRetry(new RuntimeException, 1))->toBeTrue();
});

test('backoff uses the last value for later attempts', function () {
    $policy = new RetryPolicy(backoffMs: [100, 500]);

    expect($policy->backoffMs(1))->toBe(100);
    expect($policy->backoffMs(2))->toBe(500);
    expect($policy->backoffMs(7))->toBe(500);
    expect((new RetryPolicy(backoffMs: []))->backoffMs(1))->toBe(0);
});

test('from config', function () {
    $policy = RetryPolicy::fromConfig(['max_attempts' => 0, 'backoff_ms' => ['10'], 'dont_retry' => [InvalidArgumentException::class]]);

    expect($policy->maxAttempts)->toBe(1, 'at least one attempt');
    expect($policy->backoffMs)->toBe([10]);
    expect($policy->dontRetry)->toBe([InvalidArgumentException::class]);
});

test('the retry attribute overrides the defaults', function () {
    $handler = new #[Retry(maxAttempts: 7, backoffMs: [1])] class implements Handler
    {
        public function handle(Record $record): void {}
    };

    $plain = new class implements Handler
    {
        public function handle(Record $record): void {}
    };

    $defaults = new RetryPolicy(3, [1000], [LogicException::class]);

    expect($defaults->forHandler($handler)->maxAttempts)->toBe(7);
    expect($defaults->forHandler($handler)->backoffMs)->toBe([1]);
    expect($defaults->forHandler($handler)->dontRetry)->toBe([LogicException::class]);
    expect($defaults->forHandler($plain))->toBe($defaults);
});
