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

test('tls options reach the client configuration', function () {
    $configuration = (new NatsConnection([
        'tls' => true,
        'tls_ca_file' => '/etc/nats/ca.pem',
        'tls_cert_file' => '/etc/nats/client.pem',
        'tls_key_file' => '/etc/nats/client-key.pem',
        'tls_handshake_first' => 'true',
    ]))->configuration();

    expect($configuration->tlsCaFile)->toBe('/etc/nats/ca.pem')
        ->and($configuration->tlsCertFile)->toBe('/etc/nats/client.pem')
        ->and($configuration->tlsKeyFile)->toBe('/etc/nats/client-key.pem')
        ->and($configuration->tlsHandshakeFirst)->toBeTrue();

    $plain = (new NatsConnection(['tls_ca_file' => '']))->configuration();
    expect($plain->tlsCaFile)->toBeNull()->and($plain->tlsHandshakeFirst)->toBeFalse();
});
