<?php

namespace Siberfx\Samsa\Support;

use Illuminate\Contracts\Config\Repository;

/**
 * Inspects the samsa config. Errors are misconfigurations that would fail at
 * runtime; warnings are settings that work but are unsafe in production.
 */
final class ConfigValidator
{
    public function __construct(
        private readonly Repository $config,
        private readonly string $environment = 'production',
    ) {}

    /**
     * @return list<string>
     */
    public function errors(): array
    {
        return [];
    }

    /**
     * @return list<string>
     */
    public function warnings(): array
    {
        if (! $this->inProduction()) {
            return [];
        }

        $warnings = [];
        $nats = (array) $this->config->get('samsa.drivers.nats', []);

        foreach (['user', 'pass', 'token'] as $name) {
            if (! empty($nats[$name]) && empty($nats[$name.'_file'])) {
                $warnings[] = "samsa.drivers.nats.{$name} is set inline: `config:cache` writes it to bootstrap/cache/config.php. Prefer NATS_".strtoupper($name).'_FILE.';
            }
        }

        return $warnings;
    }

    private function inProduction(): bool
    {
        return $this->environment === 'production';
    }
}
