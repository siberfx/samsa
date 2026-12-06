<?php

use Siberfx\Samsa\Drivers\Nats\NatsConnection;
use Siberfx\Samsa\Exceptions\DriverException;
use Siberfx\Samsa\Tests\Support\NatsConnectionCase;

uses(NatsConnectionCase::class);

afterEach(function () {
    foreach ($this->files as $file) {
        @unlink($file);
    }
});

test('inline credentials are used without files', function () {
    $connection = new NatsConnection(['user' => 'samsa', 'pass' => 'inline', 'token' => '']);

    expect($connection->credentials())->toBe(['user' => 'samsa', 'pass' => 'inline', 'token' => null]);
});

test('credentials are read from secret files and win over inline values', function () {
    $connection = new NatsConnection([
        'user' => 'inline-user',
        'pass' => 'inline-pass',
        'user_file' => $this->secret("samsa\n"),
        'pass_file' => $this->secret("  s3cret \n"),
    ]);

    expect($connection->credentials())->toBe(['user' => 'samsa', 'pass' => 's3cret', 'token' => null]);

    $configuration = $connection->configuration();
    expect($configuration->user)->toBe('samsa');
    expect($configuration->pass)->toBe('s3cret');
});

test('an unreadable secret file throws', function () {
    $connection = new NatsConnection(['token_file' => sys_get_temp_dir().'/samsa-missing-'.bin2hex(random_bytes(4))]);

    $this->expectException(DriverException::class);
    $this->expectExceptionMessage('token_file');

    $connection->credentials();
});
