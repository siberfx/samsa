<?php

use Siberfx\Samsa\Exceptions\InvalidConfigurationException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\SamsaServiceProvider;
use Siberfx\Samsa\Support\ConfigValidator;
use Siberfx\Samsa\Tests\Support\CheckCommandCase;

uses(CheckCommandCase::class);

test('a clean config passes', function () {
    $this->artisan('samsa:check')
        ->expectsOutputToContain('looks good')
        ->assertSuccessful();
});

test('inline nats credentials warn in production only', function () {
    $this->app['config']->set('samsa.drivers.nats.pass', 'inline');

    expect((new ConfigValidator($this->app['config'], 'local'))->warnings())->toBe([]);

    $warnings = (new ConfigValidator($this->app['config'], 'production'))->warnings();
    expect($warnings)->toHaveCount(1);
    expect($warnings[0])->toContain('NATS_PASS_FILE');

    $this->app['config']->set('samsa.drivers.nats.pass_file', '/run/secrets/nats-pass');
    expect((new ConfigValidator($this->app['config'], 'production'))->warnings())->toBe([]);
});

test('strict mode fails on warnings', function () {
    $this->app['env'] = 'production';
    $this->app['config']->set('samsa.drivers.nats.token', 'inline');

    $this->artisan('samsa:check')->expectsOutputToContain('NATS_TOKEN_FILE')->assertSuccessful();
    $this->artisan('samsa:check', ['--strict' => true])->assertFailed();
});

test('an unknown driver is an error unless it was extended', function () {
    config(['samsa.default' => 'kafka']);
    expect(implode('
', $this->errors()))->toContain('[kafka]');

    Samsa::extend('kafka', fn () => null);
    expect($this->errors())->toBe([]);
});

test('missing connections are errors', function () {
    config(['samsa.drivers.database.connection' => 'nope']);
    expect(implode('
', $this->errors()))->toContain('[nope]');

    config(['samsa.default' => 'redis', 'samsa.drivers.redis.connection' => 'missing']);
    expect(implode('
', $this->errors()))->toContain('[missing]');

    config(['samsa.default' => 'nats', 'samsa.drivers.nats.host' => 'nats://broker', 'samsa.drivers.nats.port' => 70000]);
    $errors = implode('
', $this->errors());
    expect($errors)->toContain('nats.host');
    expect($errors)->toContain('nats.port');

    config(['samsa.drivers.database.connection' => null]); // the migrations are rolled back on it
});

test('invalid numbers and modes are errors', function () {
    config([
        'samsa.defaults.partitions' => 0,
        'samsa.topics' => ['orders' => ['partitions' => -1]],
        'samsa.consumer.lease_seconds' => 10,
        'samsa.consumer.heartbeat_seconds' => 6,
        'samsa.consumer.commit' => 'sometimes',
        'samsa.retry.max_attempts' => 0,
    ]);

    $errors = implode('
', $this->errors());

    foreach (['defaults.partitions', 'topics.orders.partitions', 'heartbeat_seconds', 'consumer.commit', 'retry.max_attempts'] as $setting) {
        expect($errors)->toContain($setting);
    }

    $this->artisan('samsa:check')->expectsOutputToContain('heartbeat_seconds')->assertFailed();
});

test('boot validation throws and can be switched off', function () {
    $provider = new SamsaServiceProvider($this->app);
    $provider->validateConfig(); // the test config is valid

    config(['samsa.default' => 'kafka']);

    try {
        $provider->validateConfig();
        $this->fail('An invalid config should throw.');
    } catch (InvalidConfigurationException $e) {
        expect($e->getMessage())->toContain('samsa.default is [kafka]');
    }

    config(['samsa.validate_config' => false]);
    $provider->validateConfig();
});

test('nats tls needs a ca file unless self signed certificates are allowed', function () {
    $ca = (string) tempnam(sys_get_temp_dir(), 'samsa-ca');
    config(['samsa.default' => 'nats', 'samsa.drivers.nats.tls' => true]);

    expect(implode("\n", $this->errors()))->toContain('NATS_TLS_CA_FILE');

    config(['samsa.drivers.nats.tls_allow_self_signed' => true]);
    expect($this->errors())->toBe([]);

    config(['samsa.drivers.nats.tls_ca_file' => $ca, 'samsa.drivers.nats.tls_cert_file' => $ca]);
    expect(implode("\n", $this->errors()))->toContain('set together');

    config(['samsa.drivers.nats.tls_cert_file' => null, 'samsa.drivers.nats.tls_ca_file' => '/missing/ca.pem']);
    expect(implode("\n", $this->errors()))->toContain('[/missing/ca.pem]');

    unlink($ca);
});

test('unencrypted nats warns in production', function () {
    config(['samsa.default' => 'nats']);

    expect(implode("\n", (new ConfigValidator(config(), 'production'))->warnings()))->toContain('NATS connection is not encrypted');

    config(['samsa.drivers.nats.tls' => true, 'samsa.drivers.nats.tls_ca_file' => '/etc/nats/ca.pem']);
    expect((new ConfigValidator(config(), 'production'))->warnings())->toBe([]);
});
