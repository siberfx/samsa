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

        if ($this->usesDriver('redis')) {
            $warnings = [...$warnings, ...$this->redisWarnings()];
        }

        return $warnings;
    }

    /**
     * @return list<string>
     */
    private function redisWarnings(): array
    {
        $samsa = (array) $this->config->get('samsa.drivers.redis', []);
        $name = (string) ($samsa['connection'] ?? 'default');
        $base = (array) $this->config->get("database.redis.{$name}", []);

        $url = (string) ($base['url'] ?? '');
        $scheme = $samsa['scheme'] ?? $base['scheme'] ?? (str_starts_with($url, 'tls://') || str_starts_with($url, 'rediss://') ? 'tls' : 'tcp');
        $warnings = [];

        if (! in_array(strtolower((string) $scheme), ['tls', 'rediss'], true)) {
            $warnings[] = "The Redis connection Samsa uses ([{$name}]) is not encrypted. Set SAMSA_REDIS_SCHEME=tls (or scheme => tls in config/database.php).";
        }

        $password = $samsa['password'] ?? $base['password'] ?? null;

        if ($password === null || $password === '') {
            $warnings[] = "The Redis connection Samsa uses ([{$name}]) has no password. Give Samsa its own ACL user (SAMSA_REDIS_USERNAME / SAMSA_REDIS_PASSWORD).";
        }

        return $warnings;
    }

    /**
     * Whether a driver is the default or used by a samsa queue connection.
     */
    private function usesDriver(string $driver): bool
    {
        if ($this->config->get('samsa.default') === $driver) {
            return true;
        }

        foreach ((array) $this->config->get('queue.connections', []) as $connection) {
            if (($connection['driver'] ?? null) === 'samsa' && ($connection['samsa_driver'] ?? null) === $driver) {
                return true;
            }
        }

        return false;
    }

    private function inProduction(): bool
    {
        return $this->environment === 'production';
    }
}
