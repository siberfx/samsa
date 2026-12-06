<?php

use Siberfx\Samsa\Producer\DefaultPartitioner;

test('the same key always maps to the same partition', function () {
    $partitioner = new DefaultPartitioner;

    $first = $partitioner->partition('user-42', 8);

    for ($i = 0; $i < 50; $i++) {
        expect($partitioner->partition('user-42', 8))->toBe($first);
    }

    expect((new DefaultPartitioner)->partition('user-42', 8))->toBe($first, 'stable across instances');
});

test('keys are spread over every partition', function () {
    $partitioner = new DefaultPartitioner;
    $counts = array_fill(0, 8, 0);

    for ($i = 0; $i < 8000; $i++) {
        $counts[$partitioner->partition("order-{$i}", 8)]++;
    }

    foreach ($counts as $partition => $count) {
        expect($count)->toBeGreaterThan(800, "partition {$partition} is underused");
        expect($count)->toBeLessThan(1200, "partition {$partition} is overused");
    }
});

test('null keys are spread over every partition without per instance state', function () {
    $counts = array_fill(0, 4, 0);

    for ($i = 0; $i < 4000; $i++) {
        $counts[(new DefaultPartitioner)->partition(null, 4)]++; // a fresh instance each time: nothing to carry over
    }

    foreach ($counts as $partition => $count) {
        expect($count)->toBeGreaterThan(800, "partition {$partition} is underused")
            ->and($count)->toBeLessThan(1200, "partition {$partition} is overused");
    }

    expect((new DefaultPartitioner)->partition(null, 1))->toBe(0);
});

test('the partitioner keeps no state', function () {
    expect((new ReflectionClass(DefaultPartitioner::class))->getProperties())->toBe([]);
});

test('results are always in range', function () {
    $partitioner = new DefaultPartitioner;

    foreach (['', 'a', str_repeat('x', 1000), "\u{1F600}"] as $key) {
        $partition = $partitioner->partition($key, 7);
        expect($partition)->toBeGreaterThanOrEqual(0);
        expect($partition)->toBeLessThan(7);
    }
});
