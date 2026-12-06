<?php

namespace Siberfx\Samsa\Tests\Feature;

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
}
