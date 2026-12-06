<?php

use Illuminate\Support\Facades\DB;
use Siberfx\Samsa\Bridge\EventPublisher;
use Siberfx\Samsa\Bridge\PayloadNormalizer;
use Siberfx\Samsa\Data\OutgoingRecord;
use Siberfx\Samsa\Exceptions\SerializationException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\Fixtures\ChatMessageSent;
use Siberfx\Samsa\Tests\Fixtures\NotPublished;
use Siberfx\Samsa\Tests\Fixtures\OrderPlaced;
use Siberfx\Samsa\Tests\Fixtures\OrderShipped;
use Siberfx\Samsa\Tests\Fixtures\OrderStatus;
use Siberfx\Samsa\Tests\TestCase;

uses(TestCase::class);

test('attributed events are produced when dispatched', function () {
    Samsa::fake();

    OrderPlaced::dispatch('o-1', 99.5, OrderStatus::Paid, new DateTimeImmutable('2026-10-19T10:00:00+00:00'));

    Samsa::assertProduced('orders', function (OutgoingRecord $r) {
        return $r->key === 'o-1'
            && $r->eventType === 'order.placed'
            && $r->payload === ['orderId' => 'o-1', 'total' => 99.5, 'status' => 'paid', 'placedAt' => '2026-10-19T10:00:00.000+00:00'];
    });
    Samsa::assertProduced('analytics', fn (OutgoingRecord $r) => $r->key === null);
});

test('events without the attribute are ignored', function () {
    Samsa::fake();

    NotPublished::dispatch();
    event('some.string.event', ['payload']);

    Samsa::assertNothingProduced();
});

test('custom payload headers and method keys', function () {
    Samsa::fake();

    OrderShipped::dispatch('o-7');

    Samsa::assertProduced('orders', fn (OutgoingRecord $r) => $r->key === 'order-o-7'
        && $r->payload === ['id' => 'o-7', 'shipped' => true]
        && $r->headers === ['tenant' => 'acme']
        && $r->eventType === OrderShipped::class);
});

test('after commit is the default and rollbacks drop the record', function () {
    Samsa::fake();

    try {
        DB::transaction(function () {
            OrderPlaced::dispatch('o-1', 1.0);

            throw new RuntimeException('rollback');
        });
    } catch (RuntimeException) {
    }

    Samsa::assertNotProduced('orders');
    Samsa::assertProduced('analytics'); // afterCommit: false on that attribute

    DB::transaction(fn () => OrderPlaced::dispatch('o-2', 1.0));
    Samsa::assertProducedWithKey('orders', 'o-2');
});

test('events are written for real without the fake', function () {
    Samsa::createTopic('orders', 2);
    Samsa::createTopic('analytics', 1);

    OrderPlaced::dispatch('o-1', 10.0);

    expect(Samsa::stats()->lag('g', 'orders'))->toBe(1);
    expect(Samsa::stats()->lag('g', 'analytics'))->toBe(1);
});

test('publish with and without the attribute', function () {
    Samsa::fake();

    Samsa::publish(new OrderShipped('o-3'));
    Samsa::publish(new NotPublished('v'), topic: 'misc', key: 'k');

    Samsa::assertProducedWithKey('orders', 'order-o-3');
    Samsa::assertProduced('misc', fn (OutgoingRecord $r) => $r->key === 'k' && $r->payload === ['value' => 'v']);

    $this->expectException(InvalidArgumentException::class);
    Samsa::publish(new NotPublished);
});

test('broadcast events can be forwarded', function () {
    config(['samsa.bridge.forward_broadcast_events' => true]);
    $this->app->forgetInstance(EventPublisher::class);
    Samsa::fake();

    event(new ChatMessageSent('lobby', 'hi'));

    Samsa::assertProduced('broadcasts', fn (OutgoingRecord $r) => $r->key === 'chat.lobby'
        && $r->eventType === 'chat.sent'
        && $r->payload === ['room' => 'lobby', 'text' => 'hi']);
});

test('broadcast events are not forwarded by default', function () {
    Samsa::fake();

    event(new ChatMessageSent('lobby', 'hi'));

    Samsa::assertNothingProduced();
});

test('unsupported values explain how to fix them', function () {
    $this->expectException(SerializationException::class);
    $this->expectExceptionMessage('ToSamsaPayload');

    (new PayloadNormalizer)->normalize(fopen('php://memory', 'r'));
});

test('the allowlist limits which events are forwarded', function () {
    config(['samsa.bridge.allowed_events' => ['*\OrderShipped']]);
    $this->app->forgetInstance(EventPublisher::class);
    Samsa::fake();

    OrderPlaced::dispatch('o-1', 10.0, OrderStatus::Paid, new DateTimeImmutable);
    event(new OrderShipped('o-1'));

    Samsa::assertProducedTimes('orders', 1);
    Samsa::assertNotProduced('analytics');
});

test('the blocklist wins over the allowlist and covers broadcasts', function () {
    config([
        'samsa.bridge.forward_broadcast_events' => true,
        'samsa.bridge.allowed_events' => ['Siberfx\Samsa\Tests\Fixtures\*'],
        'samsa.bridge.blocked_events' => [OrderPlaced::class, ChatMessageSent::class],
    ]);
    $this->app->forgetInstance(EventPublisher::class);
    Samsa::fake();

    OrderPlaced::dispatch('o-1', 10.0, OrderStatus::Paid, new DateTimeImmutable);
    event(new ChatMessageSent('lobby', 'hi'));

    Samsa::assertNothingProduced();
});

test('explicit publish ignores the lists', function () {
    config(['samsa.bridge.blocked_events' => ['*']]);
    $this->app->forgetInstance(EventPublisher::class);
    Samsa::fake();

    Samsa::publish(new NotPublished, 'audit');

    Samsa::assertProduced('audit');
});
