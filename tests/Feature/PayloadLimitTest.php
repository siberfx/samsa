<?php

use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Exceptions\PayloadTooLargeException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\SamsaManager;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

function limitPayloads(?int $bytes): void
{
    config(['samsa.producer.max_payload_bytes' => $bytes]);
    app(SamsaManager::class)->forgetDrivers();
}

beforeEach(fn () => Samsa::createTopic('orders', 1));

test('payloads up to one megabyte are accepted by default', function () {
    Samsa::produce('orders', ['blob' => str_repeat('x', 1000 * 1000)]);

    expect(fn () => Samsa::produce('orders', ['blob' => str_repeat('x', 1024 * 1024)]))
        ->toThrow(PayloadTooLargeException::class, 'max_payload_bytes (1048576)');
    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(1);
});

test('the limit counts serialized bytes and names the topic and key', function () {
    limitPayloads(20);

    Samsa::produce('orders', ['n' => str_repeat('a', 10)]); // {"n":"aaaaaaaaaa"} = 18 bytes

    expect(fn () => Samsa::produce('orders', ['n' => str_repeat('a', 20)], key: 'o-7'))
        ->toThrow(PayloadTooLargeException::class, '[orders] (key [o-7]) is 28 bytes');
});

test('one oversized record rejects the whole batch', function () {
    limitPayloads(50);

    expect(fn () => Samsa::produceBatch('orders', [
        new OutgoingRecord(null, ['n' => 1]),
        new OutgoingRecord(null, ['n' => str_repeat('a', 100)]),
    ]))->toThrow(PayloadTooLargeException::class);

    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(0);
});

test('delayed records are checked when scheduled', function () {
    limitPayloads(50);

    expect(fn () => Samsa::produceLater('orders', new OutgoingRecord(null, ['n' => str_repeat('a', 100)]), 60))
        ->toThrow(PayloadTooLargeException::class);
    expect(Samsa::delayed()->count())->toBe(0);
});

test('null switches the limit off', function () {
    limitPayloads(null);

    Samsa::produce('orders', ['blob' => str_repeat('x', 2 * 1024 * 1024)]);

    expect(Samsa::stats()->lag('anyone', 'orders'))->toBe(1);
});
