<?php

use Carbon\CarbonImmutable;
use Siberfx\Samsa\Consumer\Worker;
use Siberfx\Samsa\Exceptions\SamsaException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Support\Redactor;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\Fixtures\SometimesFailingHandler;
use Siberfx\Samsa\Tests\Support\DeadLetterRetentionCase;

uses(DeadLetterRetentionCase::class);

beforeEach(function () {
    Journal::reset();
    Samsa::createTopic('orders', 1);
    Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
});

afterEach(function () {
    CarbonImmutable::setTestNow();
});

test('the redactor masks matching keys at any depth', function () {
    $redactor = new Redactor(['password', 'TOKEN', '']);

    expect($redactor->redact([
        'user' => 'ada',
        'Password' => 'hunter2',
        'nested' => ['api_token' => 'abc', 'list' => [['refresh_token' => 'def', 'n' => 1]]],
    ]))->toBe([
        'user' => 'ada',
        'Password' => Redactor::MASK,
        'nested' => ['api_token' => Redactor::MASK, 'list' => [['refresh_token' => Redactor::MASK, 'n' => 1]]],
    ]);

    expect((new Redactor([]))->enabled())->toBeFalse();
});

test('sensitive values are redacted before a record is dead lettered', function () {
    Samsa::produce('orders', ['n' => 0, 'fail' => true, 'card' => ['secret_code' => '123'], 'password' => 'hunter2'], key: 'k', headers: ['x-api_key' => 'abc', 'trace' => 't1']);

    $this->consume();

    $record = Samsa::deadLetters()->all()[0]->record;
    expect($record->payload['password'])->toBe(Redactor::MASK);
    expect($record->payload['card']['secret_code'])->toBe(Redactor::MASK);
    expect($record->payload['n'])->toBe(0);
    expect($record->headers['x-api_key'])->toBe(Redactor::MASK);
    expect($record->headers['trace'])->toBe('t1');
    expect($record->headers[Worker::REDACTED_HEADER])->toBe('1');
});

test('records without sensitive values are stored unchanged and stay retryable', function () {
    Samsa::produce('orders', ['n' => 0, 'fail' => true], key: 'k');

    $this->consume();

    $failed = Samsa::deadLetters()->all()[0];
    expect($failed->record->headers)->not->toHaveKey(Worker::REDACTED_HEADER);
    expect(Samsa::retryDeadLetter($failed->id))->not->toBeNull();
});

test('redaction can be switched off', function () {
    config(['samsa.dead_letter.redact_fields' => []]);

    Samsa::produce('orders', ['n' => 0, 'fail' => true, 'password' => 'hunter2'], key: 'k');

    $this->consume();

    expect(Samsa::deadLetters()->all()[0]->record->payload['password'])->toBe('hunter2');
});

test('redacted dead letters are not retried', function () {
    Samsa::produce('orders', ['n' => 0, 'fail' => true, 'token' => 'abc'], key: 'k');
    $this->consume();
    $failed = Samsa::deadLetters()->all()[0];

    $this->artisan('samsa:failed:retry', ['id' => $failed->id])
        ->expectsOutputToContain('redacted')
        ->assertFailed();

    expect(Samsa::deadLetters()->find($failed->id))->not->toBeNull('kept for inspection');

    $this->expectException(SamsaException::class);
    Samsa::retryDeadLetter($failed->id);
});

test('prune deletes expired dead letters', function () {
    config(['samsa.dead_letter.ttl_seconds' => 3600]);

    CarbonImmutable::setTestNow('2026-01-01 00:00:00');
    Samsa::produce('orders', ['n' => 0, 'fail' => true], key: 'k');
    $this->consume();

    CarbonImmutable::setTestNow('2026-01-01 00:50:00');
    Samsa::produce('orders', ['n' => 1, 'fail' => true], key: 'k');
    $this->consume();

    CarbonImmutable::setTestNow('2026-01-01 01:30:00');

    $this->artisan('samsa:prune', ['--topic' => 'orders'])->assertSuccessful();
    expect(Samsa::deadLetters()->all())->toHaveCount(2, 'a per-topic prune leaves dead letters alone');

    $this->artisan('samsa:prune', ['--dry-run' => true])->expectsOutputToContain('would be deleted')->assertSuccessful();
    expect(Samsa::deadLetters()->all())->toHaveCount(2);

    $this->artisan('samsa:prune')->expectsOutputToContain('1 expired')->assertSuccessful();
    expect(array_map(fn ($f) => $f->record->payload['n'], Samsa::deadLetters()->all()))->toBe([1]);
});

test('a null ttl keeps dead letters forever', function () {
    config(['samsa.dead_letter.ttl_seconds' => null]);

    CarbonImmutable::setTestNow('2020-01-01 00:00:00');
    Samsa::produce('orders', ['n' => 0, 'fail' => true], key: 'k');
    $this->consume();
    CarbonImmutable::setTestNow();

    $this->artisan('samsa:prune')->assertSuccessful();
    expect(Samsa::deadLetters()->all())->toHaveCount(1);
});
