<?php

namespace Siberfx\Samsa\Tests\Feature;

use Carbon\CarbonImmutable;
use Siberfx\Samsa\Consumer\Worker;
use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Exceptions\SamsaException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Support\Redactor;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\Fixtures\SometimesFailingHandler;
use Siberfx\Samsa\Tests\TestCase;

final class DeadLetterRetentionTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        Journal::reset();
        Samsa::createTopic('orders', 1);
        Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
    }

    protected function tearDown(): void
    {
        CarbonImmutable::setTestNow();

        parent::tearDown();
    }

    private function consume(): void
    {
        Samsa::worker()->run('billing', ['orders'], WorkerOptions::fromConfig((array) config('samsa.consumer'), ['stopWhenEmpty' => true]));
    }

    public function test_the_redactor_masks_matching_keys_at_any_depth(): void
    {
        $redactor = new Redactor(['password', 'TOKEN', '']);

        $this->assertSame([
            'user' => 'ada',
            'Password' => Redactor::MASK,
            'nested' => ['api_token' => Redactor::MASK, 'list' => [['refresh_token' => Redactor::MASK, 'n' => 1]]],
        ], $redactor->redact([
            'user' => 'ada',
            'Password' => 'hunter2',
            'nested' => ['api_token' => 'abc', 'list' => [['refresh_token' => 'def', 'n' => 1]]],
        ]));

        $this->assertFalse((new Redactor([]))->enabled());
    }

    public function test_sensitive_values_are_redacted_before_a_record_is_dead_lettered(): void
    {
        Samsa::produce('orders', ['n' => 0, 'fail' => true, 'card' => ['secret_code' => '123'], 'password' => 'hunter2'], key: 'k', headers: ['x-api_key' => 'abc', 'trace' => 't1']);

        $this->consume();

        $record = Samsa::deadLetters()->all()[0]->record;
        $this->assertSame(Redactor::MASK, $record->payload['password']);
        $this->assertSame(Redactor::MASK, $record->payload['card']['secret_code']);
        $this->assertSame(0, $record->payload['n']);
        $this->assertSame(Redactor::MASK, $record->headers['x-api_key']);
        $this->assertSame('t1', $record->headers['trace']);
        $this->assertSame('1', $record->headers[Worker::REDACTED_HEADER]);
    }

    public function test_records_without_sensitive_values_are_stored_unchanged_and_stay_retryable(): void
    {
        Samsa::produce('orders', ['n' => 0, 'fail' => true], key: 'k');

        $this->consume();

        $failed = Samsa::deadLetters()->all()[0];
        $this->assertArrayNotHasKey(Worker::REDACTED_HEADER, $failed->record->headers);
        $this->assertNotNull(Samsa::retryDeadLetter($failed->id));
    }

    public function test_redaction_can_be_switched_off(): void
    {
        config(['samsa.dead_letter.redact_fields' => []]);

        Samsa::produce('orders', ['n' => 0, 'fail' => true, 'password' => 'hunter2'], key: 'k');

        $this->consume();

        $this->assertSame('hunter2', Samsa::deadLetters()->all()[0]->record->payload['password']);
    }

    public function test_redacted_dead_letters_are_not_retried(): void
    {
        Samsa::produce('orders', ['n' => 0, 'fail' => true, 'token' => 'abc'], key: 'k');
        $this->consume();
        $failed = Samsa::deadLetters()->all()[0];

        $this->artisan('samsa:failed:retry', ['id' => $failed->id])
            ->expectsOutputToContain('redacted')
            ->assertFailed();

        $this->assertNotNull(Samsa::deadLetters()->find($failed->id), 'kept for inspection');

        $this->expectException(SamsaException::class);
        Samsa::retryDeadLetter($failed->id);
    }

    public function test_prune_deletes_expired_dead_letters(): void
    {
        config(['samsa.dead_letter.ttl_seconds' => 3600]);

        CarbonImmutable::setTestNow('2026-01-01 00:00:00');
        Samsa::produce('orders', ['n' => 0, 'fail' => true], key: 'k');
        $this->consume();

        CarbonImmutable::setTestNow('2026-01-01 00:50:00');
        Samsa::produce('orders', ['n' => 1, 'fail' => true], key: 'k');
        $this->consume();

        CarbonImmutable::setTestNow('2026-01-01 01:30:00');

        $this->artisan('samsa:prune', ['--topic' => 'orders'])->assertSuccessful();
        $this->assertCount(2, Samsa::deadLetters()->all(), 'a per-topic prune leaves dead letters alone');

        $this->artisan('samsa:prune', ['--dry-run' => true])->expectsOutputToContain('would be deleted')->assertSuccessful();
        $this->assertCount(2, Samsa::deadLetters()->all());

        $this->artisan('samsa:prune')->expectsOutputToContain('1 expired')->assertSuccessful();
        $this->assertSame([1], array_map(fn ($f) => $f->record->payload['n'], Samsa::deadLetters()->all()));
    }

    public function test_a_null_ttl_keeps_dead_letters_forever(): void
    {
        config(['samsa.dead_letter.ttl_seconds' => null]);

        CarbonImmutable::setTestNow('2020-01-01 00:00:00');
        Samsa::produce('orders', ['n' => 0, 'fail' => true], key: 'k');
        $this->consume();
        CarbonImmutable::setTestNow();

        $this->artisan('samsa:prune')->assertSuccessful();
        $this->assertCount(1, Samsa::deadLetters()->all());
    }
}
