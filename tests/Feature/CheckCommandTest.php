<?php

namespace Siberfx\Samsa\Tests\Feature;

use Siberfx\Samsa\Exceptions\InvalidConfigurationException;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\SamsaServiceProvider;
use Siberfx\Samsa\Support\ConfigValidator;
use Siberfx\Samsa\Tests\TestCase;

final class CheckCommandTest extends TestCase
{
    public function test_a_clean_config_passes(): void
    {
        $this->artisan('samsa:check')
            ->expectsOutputToContain('looks good')
            ->assertSuccessful();
    }

    public function test_inline_nats_credentials_warn_in_production_only(): void
    {
        $this->app['config']->set('samsa.drivers.nats.pass', 'inline');

        $this->assertSame([], (new ConfigValidator($this->app['config'], 'local'))->warnings());

        $warnings = (new ConfigValidator($this->app['config'], 'production'))->warnings();
        $this->assertCount(1, $warnings);
        $this->assertStringContainsString('NATS_PASS_FILE', $warnings[0]);

        $this->app['config']->set('samsa.drivers.nats.pass_file', '/run/secrets/nats-pass');
        $this->assertSame([], (new ConfigValidator($this->app['config'], 'production'))->warnings());
    }

    public function test_strict_mode_fails_on_warnings(): void
    {
        $this->app['env'] = 'production';
        $this->app['config']->set('samsa.drivers.nats.token', 'inline');

        $this->artisan('samsa:check')->expectsOutputToContain('NATS_TOKEN_FILE')->assertSuccessful();
        $this->artisan('samsa:check', ['--strict' => true])->assertFailed();
    }

    /**
     * @return list<string>
     */
    private function errors(): array
    {
        return $this->app->make(ConfigValidator::class)->errors();
    }

    public function test_an_unknown_driver_is_an_error_unless_it_was_extended(): void
    {
        config(['samsa.default' => 'kafka']);
        $this->assertStringContainsString('[kafka]', implode('
', $this->errors()));

        Samsa::extend('kafka', fn () => null);
        $this->assertSame([], $this->errors());
    }

    public function test_missing_connections_are_errors(): void
    {
        config(['samsa.drivers.database.connection' => 'nope']);
        $this->assertStringContainsString('[nope]', implode('
', $this->errors()));

        config(['samsa.default' => 'redis', 'samsa.drivers.redis.connection' => 'missing']);
        $this->assertStringContainsString('[missing]', implode('
', $this->errors()));

        config(['samsa.default' => 'nats', 'samsa.drivers.nats.host' => 'nats://broker', 'samsa.drivers.nats.port' => 70000]);
        $errors = implode('
', $this->errors());
        $this->assertStringContainsString('nats.host', $errors);
        $this->assertStringContainsString('nats.port', $errors);

        config(['samsa.drivers.database.connection' => null]); // the migrations are rolled back on it
    }

    public function test_invalid_numbers_and_modes_are_errors(): void
    {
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
            $this->assertStringContainsString($setting, $errors);
        }

        $this->artisan('samsa:check')->expectsOutputToContain('heartbeat_seconds')->assertFailed();
    }

    public function test_boot_validation_throws_and_can_be_switched_off(): void
    {
        $provider = new SamsaServiceProvider($this->app);
        $provider->validateConfig(); // the test config is valid

        config(['samsa.default' => 'kafka']);

        try {
            $provider->validateConfig();
            $this->fail('An invalid config should throw.');
        } catch (InvalidConfigurationException $e) {
            $this->assertStringContainsString('samsa.default is [kafka]', $e->getMessage());
        }

        config(['samsa.validate_config' => false]);
        $provider->validateConfig();
    }
}
