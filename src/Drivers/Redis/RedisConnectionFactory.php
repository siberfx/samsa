<?php

namespace Siberfx\Samsa\Drivers\Redis;

use Illuminate\Contracts\Config\Repository;
use Illuminate\Redis\Connections\PhpRedisConnection;
use Illuminate\Redis\Connections\PredisConnection;
use Illuminate\Redis\Connectors\PhpRedisConnector;
use Illuminate\Redis\Connectors\PredisConnector;
use Illuminate\Support\Arr;
use Illuminate\Support\ConfigurationUrlParser;
use InvalidArgumentException;

/**
 * Builds the Redis connection for Samsa from a config/database.php connection
 * plus Samsa's own scheme / username / password overrides, so Samsa can use a
 * TLS endpoint or a dedicated ACL user without a second Laravel connection.
 *
 * @internal
 */
final class RedisConnectionFactory
{
    public const OVERRIDES = ['scheme', 'username', 'password'];

    /**
     * The overrides that are actually set.
     *
     * @param  array<string, mixed>  $samsaConfig  samsa.drivers.redis
     * @return array<string, string>
     */
    public static function overrides(array $samsaConfig): array
    {
        $overrides = [];

        foreach (self::OVERRIDES as $name) {
            $value = $samsaConfig[$name] ?? null;

            if (is_string($value) && $value !== '') {
                $overrides[$name] = $value;
            }
        }

        return $overrides;
    }

    /**
     * A config/database.php connection config with the overrides applied.
     *
     * @param  array<string, mixed>  $base
     * @param  array<string, string>  $overrides
     * @return array<string, mixed>
     */
    public static function config(array $base, array $overrides): array
    {
        $parsed = (new ConfigurationUrlParser)->parseConfiguration($base);
        $driver = strtolower((string) ($parsed['driver'] ?? ''));

        if (in_array($driver, ['tcp', 'tls'], true)) {
            $parsed['scheme'] = $driver;
        }

        unset($parsed['driver']);

        return [...$parsed, ...$overrides];
    }

    /**
     * @param  array<string, string>  $overrides
     */
    public static function connect(Repository $config, string $name, array $overrides): PhpRedisConnection|PredisConnection
    {
        $base = $config->get("database.redis.{$name}");

        if (! is_array($base)) {
            throw new InvalidArgumentException("Redis connection [{$name}] not configured.");
        }

        $options = (array) $config->get('database.redis.options', []);
        $options = [...Arr::except($options, 'parameters'), 'parameters' => Arr::get($options, "parameters.{$name}", Arr::get($options, 'parameters', []))];

        $connector = $config->get('database.redis.client', 'phpredis') === 'predis' ? new PredisConnector : new PhpRedisConnector;
        $connection = $connector->connect(self::config($base, $overrides), $options);
        $connection->setName("samsa:{$name}");

        return $connection;
    }
}
