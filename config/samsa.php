<?php

use Siberfx\Samsa\Producer\DefaultPartitioner;
use Siberfx\Samsa\Serialization\JsonSerializer;

return [

    /*
    |--------------------------------------------------------------------------
    | Default driver
    |--------------------------------------------------------------------------
    |
    | Supported: "database", "nats" (needs basis-company/nats), "redis"
    | (Laravel Redis, Redis 6.2+) and "memory".
    |
    */

    'default' => env('SAMSA_DRIVER', 'database'),

    // Check this config when the app boots and throw on errors (unknown driver,
    // missing connection, zero partitions, ...). `samsa:check` shows the same report.
    'validate_config' => env('SAMSA_VALIDATE_CONFIG', true),

    'drivers' => [
        'database' => [
            'connection' => env('SAMSA_DB_CONNECTION'), // null = app default connection
            'table_prefix' => env('SAMSA_DB_TABLE_PREFIX', ''),
        ],

        'nats' => [
            'host' => env('NATS_HOST', '127.0.0.1'),
            'port' => (int) env('NATS_PORT', 4222),
            'user' => env('NATS_USER'),
            'pass' => env('NATS_PASS'),
            'token' => env('NATS_TOKEN'),
            // Read credentials from files instead (e.g. /run/secrets/nats-pass), so they
            // never end up in bootstrap/cache/config.php. A file wins over the inline value.
            'user_file' => env('NATS_USER_FILE'),
            'pass_file' => env('NATS_PASS_FILE'),
            'token_file' => env('NATS_TOKEN_FILE'),
            // TLS: the server must require it (a tls {} block in nats-server.conf).
            // basis-company/nats verifies the server certificate only against
            // tls_ca_file; without one, tls_allow_self_signed must be set explicitly.
            'tls' => env('NATS_TLS', false),
            'tls_ca_file' => env('NATS_TLS_CA_FILE'),
            'tls_cert_file' => env('NATS_TLS_CERT_FILE'), // client certificate (mutual TLS)
            'tls_key_file' => env('NATS_TLS_KEY_FILE'),
            'tls_handshake_first' => env('NATS_TLS_HANDSHAKE_FIRST', false),
            'tls_allow_self_signed' => env('NATS_TLS_ALLOW_SELF_SIGNED', false),
            'timeout' => 1.0,
            'reconnect' => true,
            'storage' => 'file',              // file | memory, for streams Samsa creates
            'replicas' => 1,                  // 3 or 5 in a JetStream cluster
            'prefix' => env('SAMSA_NATS_PREFIX', 'samsa'), // subject root and stream name prefix; unique per app when sharing a server
            'duplicate_window' => 120,        // seconds: dedup keys are honoured within this window
        ],

        'redis' => [
            'connection' => env('SAMSA_REDIS_CONNECTION', 'default'), // a connection from config/database.php
            // Optional overrides on top of that connection: "tls" for an encrypted
            // connection (recommended in production) and a dedicated Redis ACL user.
            'scheme' => env('SAMSA_REDIS_SCHEME'),
            'username' => env('SAMSA_REDIS_USERNAME'),
            'password' => env('SAMSA_REDIS_PASSWORD'),
            'prefix' => env('SAMSA_REDIS_PREFIX', 'samsa:'), // namespace per app when sharing a server
            'dedup_ttl' => 86400,             // seconds a dedup key is remembered
        ],

        'memory' => [],
    ],

    /*
    |--------------------------------------------------------------------------
    | Topics
    |--------------------------------------------------------------------------
    */

    'defaults' => [
        'partitions' => 8,
        'retention' => [
            'max_age_seconds' => 60 * 60 * 24 * 7,
            'max_records_per_partition' => null,
            'respect_slowest_consumer' => false,
        ],
    ],

    'topics' => [
        // 'orders' => ['partitions' => 16, 'retention' => ['max_age_seconds' => 2592000]],
    ],

    // Create unknown topics on first produce (handy locally; keep off in production)
    'auto_create_topics' => env('SAMSA_AUTO_CREATE_TOPICS', false),

    /*
    |--------------------------------------------------------------------------
    | Producing
    |--------------------------------------------------------------------------
    |
    | rate_limit caps records per second across all topics, topic_rate_limits
    | per topic (counted in the default cache store, so shared across processes
    | when it is Redis, database, ...). Over the limit, produce() throws a
    | RateLimitExceededException. Releasing delayed records and retrying dead
    | letters are not limited.
    |
    */

    'producer' => [
        'rate_limit' => env('SAMSA_PRODUCE_RATE_LIMIT'), // null = unlimited
        // Reject payloads above this size (serialized bytes) with a PayloadTooLargeException.
        'max_payload_bytes' => env('SAMSA_MAX_PAYLOAD_BYTES', 1024 * 1024), // null = no limit
        'topic_rate_limits' => [
            // 'broadcasts' => 500,
        ],
    ],

    /*
    |--------------------------------------------------------------------------
    | Consumers
    |--------------------------------------------------------------------------
    */

    'consumer' => [
        'batch_size' => 100,
        'poll_interval_ms' => 250,
        'lease_seconds' => 30,
        'heartbeat_seconds' => 10,
        'commit' => 'batch',          // batch | record
        'start_from' => 'earliest',   // earliest | latest
        'max_partitions_per_worker' => null,
        // Backpressure for slow downstreams (APIs, mail, databases):
        'max_records_per_second' => null,   // per worker; null = as fast as possible
        'pause_after_failures' => null,     // pause after N dead letters in a row; null = never
        'pause_seconds' => 30,
    ],

    'retry' => [
        'max_attempts' => 3,
        'backoff_ms' => [1000, 5000, 15000],
        'dont_retry' => [],
    ],

    'dead_letter' => [
        'enabled' => true,
        // samsa:prune deletes dead letters older than this (null = keep forever)
        'ttl_seconds' => env('SAMSA_DEAD_LETTER_TTL', 60 * 60 * 24 * 7),
        // Values whose key contains one of these words (case-insensitive, at any depth)
        // are masked in a dead letter's payload and headers. Redacted dead letters
        // can't be retried, since that would produce the masked values.
        'redact_fields' => ['password', 'token', 'secret', 'api_key'],
    ],

    /*
    |--------------------------------------------------------------------------
    | Logging
    |--------------------------------------------------------------------------
    |
    | Write Samsa's events to a dedicated log channel (define it in
    | config/logging.php). Only metadata is logged, never payloads; header
    | values whose key contains a redact_fields word are masked.
    |
    */

    'logging' => [
        'channel' => env('SAMSA_LOG_CHANNEL'), // null = off
        'level' => env('SAMSA_LOG_LEVEL', 'info'), // for produces and consumes
        'log_produces' => false,
        'log_consumes' => false,
        'log_failures' => true,               // retries (warning) and dead letters (error)
        'log_rebalances' => true,             // partition assigned / revoked / lost, worker stopping
        'redact_fields' => ['password', 'token', 'secret', 'api_key'],
    ],

    /*
    |--------------------------------------------------------------------------
    | Audit log
    |--------------------------------------------------------------------------
    |
    | One structured entry per produced and consumed record (topic, partition,
    | offset, key, message_id, group, user, time) on a log channel. The user
    | comes from the record header named by user_header; set it when producing.
    |
    */

    'audit' => [
        'enabled' => env('SAMSA_AUDIT', false),
        'channel' => env('SAMSA_AUDIT_CHANNEL'), // null = the default log channel
        'user_header' => 'user_id',
    ],

    'only_once' => [
        // samsa:prune deletes OnlyOnce markers older than this (null = keep forever).
        // Keep it longer than any redelivery can happen (retention + replay window).
        'ttl_seconds' => env('SAMSA_ONLY_ONCE_TTL', 60 * 60 * 24 * 7),
    ],

    'schedule' => [
        'prune' => env('SAMSA_SCHEDULE_PRUNE', true),
        // null = run samsa:release-delayed every second when a queue connection uses the samsa driver
        'release_delayed' => env('SAMSA_SCHEDULE_DELAYED'),
    ],

    /*
    |--------------------------------------------------------------------------
    | Event bridge
    |--------------------------------------------------------------------------
    |
    | Events marked with #[PublishTo] are produced when dispatched. Optionally
    | every ShouldBroadcast event is mirrored to `broadcast_topic` as well.
    |
    */

    'bridge' => [
        'enabled' => true,
        'forward_broadcast_events' => false,
        'broadcast_topic' => 'broadcasts',
        // Which dispatched events may be forwarded automatically, as Str::is patterns
        // (e.g. 'App\Events\Orders\*'). Empty allowed_events = every event;
        // blocked_events always wins. Samsa::publish() is never filtered.
        'allowed_events' => [],
        'blocked_events' => [],
    ],

    'serializer' => JsonSerializer::class,
    'partitioner' => DefaultPartitioner::class,

    /*
    |--------------------------------------------------------------------------
    | Subscriptions
    |--------------------------------------------------------------------------
    |
    | Consumer group => [topic => handler class]. You may also register them
    | in code with Samsa::subscribe($group, $topic, $handler).
    |
    */

    'subscriptions' => [
        // 'billing' => ['orders' => \App\Samsa\Handlers\ChargeOrder::class],
    ],
];
