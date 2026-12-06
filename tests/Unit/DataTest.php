<?php

use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Data\RetentionPolicy;
use Siberfx\Samsa\Data\TopicConfig;
use Siberfx\Samsa\Exceptions\InvalidTopicException;
use Siberfx\Samsa\Exceptions\SerializationException;
use Siberfx\Samsa\Serialization\JsonSerializer;
use Siberfx\Samsa\Testing\RecordFactory;

test('topic names are validated', function (string $name) {
    new TopicConfig($name);
})->throws(InvalidTopicException::class)->with([
    'empty' => [''],
    'uppercase' => ['Orders'],
    'space' => ['my orders'],
    'slash' => ['orders/eu'],
]);

test('valid topic names and partition bounds', function () {
    expect((new TopicConfig('orders.eu-west_1', 1))->name)->toBe('orders.eu-west_1');

    $this->expectException(InvalidTopicException::class);
    new TopicConfig('orders', 0);
});

test('retention round trips through arrays', function () {
    $policy = RetentionPolicy::fromArray(['max_age_seconds' => '60', 'respect_slowest_consumer' => 1]);

    expect($policy->toArray())->toBe(['max_age_seconds' => 60, 'max_records_per_partition' => null, 'respect_slowest_consumer' => true]);
});

test('json serializer round trip and errors', function () {
    $serializer = new JsonSerializer;
    $data = ['a' => 1.0, 'b' => 'ünïcode/slash', 'c' => [1, null]];

    expect($serializer->decode($serializer->encode($data)))->toBe($data);

    try {
        $serializer->encode(['bad' => NAN]);
        $this->fail('NAN must not encode');
    } catch (SerializationException) {
    }

    $this->expectException(SerializationException::class);
    $serializer->decode('"just a string"');
});

test('record helpers', function () {
    $record = RecordFactory::make('orders', ['n' => 1], key: 'k', headers: ['trace_id' => 'abc']);

    expect($record->header('trace_id'))->toBe('abc');
    expect($record->header('missing', 'fallback'))->toBe('fallback');
    expect($record->messageId())->not->toBeNull();
    expect($record->isRedelivery())->toBeFalse();
    expect($record->withDeliveryAttempt(2)->isRedelivery())->toBeTrue();
    expect($record->withDeliveryAttempt(2)->messageId())->toBe($record->messageId());
});

test('worker options validation', function () {
    $options = WorkerOptions::fromConfig(['batch_size' => 10, 'lease_seconds' => 20, 'heartbeat_seconds' => 5], ['commit' => 'record', 'once' => true]);

    expect($options->batchSize)->toBe(10);
    expect($options->commit)->toBe('record');
    expect($options->once)->toBeTrue();

    $this->expectException(InvalidArgumentException::class);
    new WorkerOptions(leaseSeconds: 10, heartbeatSeconds: 8);
});
