<?php

namespace Siberfx\Samsa\Support;

use Closure;
use Illuminate\Contracts\Config\Repository;

/**
 * Inspects the samsa config. Errors are misconfigurations that would fail at
 * runtime; warnings are settings that work but are unsafe in production.
 */
final class ConfigValidator
{
    public const BUILT_IN_DRIVERS = ['database', 'nats', 'redis', 'memory'];

    /**
     * @param  (Closure(string): bool)|null  $customDriverExists  whether a driver was added with Samsa::extend()
     */
    public function __construct(
        private readonly Repository $config,
        private readonly string $environment = 'production',
        private readonly ?Closure $customDriverExists = null,
    ) {}

    /**
     * @return list<string>
     */
    public function errors(): array
    {
        $errors = [];
        $default = $this->config->get('samsa.default');

        if (! is_string($default) || $default === '') {
            $errors[] = 'samsa.default must name a driver.';
        } elseif (! in_array($default, self::BUILT_IN_DRIVERS, true) && ! ($this->customDriverExists !== null && ($this->customDriverExists)($default))) {
            $errors[] = "samsa.default is [{$default}], which is neither a built-in driver (".implode(', ', self::BUILT_IN_DRIVERS).') nor one added with Samsa::extend().';
        } else {
            $errors = [...$errors, ...$this->driverErrors($default)];
        }

        $partitions = $this->config->get('samsa.defaults.partitions', 8);

        if (! $this->positiveInt($partitions)) {
            $errors[] = 'samsa.defaults.partitions must be an integer of at least 1.';
        }

        foreach ((array) $this->config->get('samsa.topics', []) as $topic => $settings) {
            if (is_array($settings) && array_key_exists('partitions', $settings) && ! $this->positiveInt($settings['partitions'])) {
                $errors[] = "samsa.topics.{$topic}.partitions must be an integer of at least 1.";
            }
        }

        return [...$errors, ...$this->consumerErrors()];
    }

    /**
     * @return list<string>
     */
    private function driverErrors(string $driver): array
    {
        $settings = (array) $this->config->get("samsa.drivers.{$driver}", []);

        switch ($driver) {
            case 'database':
                $connection = $settings['connection'] ?? $this->config->get('database.default');

                return is_string($connection) && is_array($this->config->get("database.connections.{$connection}"))
                    ? []
                    : ['The database connection Samsa uses (['.(is_string($connection) ? $connection : 'none').']) is not defined in config/database.php.'];

            case 'redis':
                $connection = (string) ($settings['connection'] ?? 'default');

                $errors = is_array($this->config->get("database.redis.{$connection}"))
                    ? []
                    : ["The Redis connection Samsa uses ([{$connection}]) is not defined under database.redis (Redis Cluster connections are not supported)."];

                $prefix = $settings['prefix'] ?? 'samsa:';

                if (! is_string($prefix) || $prefix === '') {
                    $errors[] = 'samsa.drivers.redis.prefix must not be empty: it keeps Samsa\'s keys apart from the app\'s (and from other apps on the same server).';
                }

                return $errors;

            case 'nats':
                $errors = [];
                $host = $settings['host'] ?? null;
                $port = $settings['port'] ?? 4222;

                if (! is_string($host) || trim($host) === '' || preg_match('/\s|\/\//', $host) === 1) {
                    $errors[] = 'samsa.drivers.nats.host must be a host name or IP address (without a scheme).';
                }

                $prefix = $settings['prefix'] ?? 'samsa';

                if (! is_string($prefix) || preg_match('/^[A-Za-z0-9_-]+$/', $prefix) !== 1) {
                    $errors[] = 'samsa.drivers.nats.prefix must be a non-empty subject token ([A-Za-z0-9_-]): it namespaces Samsa\'s subjects and streams.';
                }

                if (! is_numeric($port) || (int) $port < 1 || (int) $port > 65535) {
                    $errors[] = 'samsa.drivers.nats.port must be between 1 and 65535.';
                }

                $tls = filter_var($settings['tls'] ?? false, FILTER_VALIDATE_BOOLEAN);

                if ($tls && empty($settings['tls_ca_file']) && ! filter_var($settings['tls_allow_self_signed'] ?? false, FILTER_VALIDATE_BOOLEAN)) {
                    $errors[] = 'samsa.drivers.nats.tls is on without tls_ca_file: basis-company/nats only verifies the server certificate against a CA file. Set NATS_TLS_CA_FILE, or NATS_TLS_ALLOW_SELF_SIGNED=true to accept an unverified certificate.';
                }

                if (empty($settings['tls_cert_file']) !== empty($settings['tls_key_file'])) {
                    $errors[] = 'samsa.drivers.nats.tls_cert_file and tls_key_file must be set together (mutual TLS).';
                }

                foreach (['tls_ca_file', 'tls_cert_file', 'tls_key_file'] as $file) {
                    if (! empty($settings[$file]) && ! is_readable((string) $settings[$file])) {
                        $errors[] = "samsa.drivers.nats.{$file} [{$settings[$file]}] does not exist or is not readable.";
                    }
                }

                return $errors;

            default:
                return [];
        }
    }

    /**
     * @return list<string>
     */
    private function consumerErrors(): array
    {
        $consumer = (array) $this->config->get('samsa.consumer', []);
        $errors = [];

        $lease = $consumer['lease_seconds'] ?? 30;
        $heartbeat = $consumer['heartbeat_seconds'] ?? 10;

        if (! $this->positiveInt($lease)) {
            $errors[] = 'samsa.consumer.lease_seconds must be an integer of at least 1.';
        } elseif (! $this->positiveInt($heartbeat) || (int) $heartbeat * 2 > (int) $lease) {
            $errors[] = 'samsa.consumer.heartbeat_seconds must be at least 1 and at most half of lease_seconds.';
        }

        if (! $this->positiveInt($consumer['batch_size'] ?? 100)) {
            $errors[] = 'samsa.consumer.batch_size must be an integer of at least 1.';
        }

        if (! in_array($consumer['commit'] ?? 'batch', ['batch', 'record'], true)) {
            $errors[] = 'samsa.consumer.commit must be "batch" or "record".';
        }

        if (! in_array($consumer['start_from'] ?? 'earliest', ['earliest', 'latest'], true)) {
            $errors[] = 'samsa.consumer.start_from must be "earliest" or "latest".';
        }

        if (! $this->positiveInt($this->config->get('samsa.retry.max_attempts', 3))) {
            $errors[] = 'samsa.retry.max_attempts must be an integer of at least 1.';
        }

        return $errors;
    }

    private function positiveInt(mixed $value): bool
    {
        return (is_int($value) || (is_string($value) && ctype_digit($value))) && (int) $value >= 1;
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

        if ($this->usesDriver('nats')) {
            if (! filter_var($nats['tls'] ?? false, FILTER_VALIDATE_BOOLEAN)) {
                $warnings[] = 'The NATS connection is not encrypted. Enable TLS on the server and set NATS_TLS=true with NATS_TLS_CA_FILE.';
            } elseif (empty($nats['tls_ca_file'])) {
                $warnings[] = 'NATS TLS runs without tls_ca_file, so the server certificate is not verified.';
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
