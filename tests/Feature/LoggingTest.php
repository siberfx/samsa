<?php

use Monolog\LogRecord;
use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Exceptions\PayloadTooLargeException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Logging\SamsaLogger;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\Fixtures\SometimesFailingHandler;
use Siberfx\Samsa\Tests\Support\LoggingCase;

uses(LoggingCase::class);

beforeEach(function () {
    Journal::reset();
    Samsa::createTopic('orders', 1);
});

test('produces consumes failures and rebalances are logged without payloads', function () {
    Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
    Samsa::produce('orders', ['n' => 0, 'fail' => true, 'card' => '4242'], key: 'k', headers: ['correlation_id' => 'c-1', 'auth_token' => 'abc']);
    Samsa::produce('orders', ['n' => 1], key: 'k');

    Samsa::worker()->run('billing', ['orders'], WorkerOptions::fromConfig((array) config('samsa.consumer'), ['stopWhenEmpty' => true]));

    $messages = $this->messages();
    expect($messages)->toContain('DEBUG [samsa] Record produced');
    expect($messages)->toContain('WARNING [samsa] Record failed, retrying');
    expect($messages)->toContain('ERROR [samsa] Record dead-lettered');
    expect($messages)->toContain('DEBUG [samsa] Record consumed');
    expect($messages)->toContain('INFO [samsa] Partition assigned');
    expect($messages)->toContain('INFO [samsa] Worker stopping');

    $produced = $this->records()[0]->context;
    expect($produced['topic'])->toBe('orders');
    expect($produced['offset'])->toBe('0');
    expect($produced['correlation_id'])->toBe('c-1');
    expect($produced['message_id'])->not->toBeNull();
    expect($produced['headers']['auth_token'])->toBe('[REDACTED]');
    expect($produced)->not->toHaveKey('payload');

    $consumed = collect($this->records())->first(fn (LogRecord $r) => $r->message === '[samsa] Record consumed')->context;
    expect($consumed['group'])->toBe('billing');
    expect($consumed['duration_ms'])->toBeFloat();

    expect(json_encode(array_map(fn (LogRecord $r) => $r->context, $this->records())))->not->toContain('4242');
});

test('logging is off without a channel', function () {
    $logger = new SamsaLogger($this->app['log'], ['channel' => null]);

    expect($logger->enabled())->toBeFalse();
    $logger->warning('ignored'); // no channel, no error
});

test('rejected oversized payloads are logged as warnings', function () {
    config(['samsa.producer.max_payload_bytes' => 10]);
    $this->app->make(SamsaManager::class)->forgetDrivers();

    expect(fn () => Samsa::produce('orders', ['blob' => str_repeat('x', 50)], key: 'k-1'))->toThrow(PayloadTooLargeException::class);

    $warning = collect($this->records())->first(fn (LogRecord $r) => $r->message === '[samsa] Payload too large');
    expect($warning?->context)->toMatchArray(['topic' => 'orders', 'key' => 'k-1', 'limit' => 10]);
});
