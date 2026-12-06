# Operations & Artisan Commands

- [Production checklist](#production-checklist)
- [Command reference](#command-reference)
- [Topics](#topics)
- [Status and lag](#status-and-lag)
- [Retention](#retention)
- [Scheduler entries](#scheduler-entries)
- [Deploying](#deploying)
- [Monitoring](#monitoring)
- [Audit log](#audit-log)
- [Sharing a server between apps](#sharing-a-server-between-apps)
- [Switching drivers](#switching-drivers)
- [Backups and disaster recovery](#backups-and-disaster-recovery)
- [Capacity planning](#capacity-planning)

## Production checklist

Go through this list before the first production deploy, and again when you change drivers. Report security problems privately as described in [SECURITY.md](../SECURITY.md).

**Driver**

- [ ] Pick the driver for the job: Database for transactional produce and no new infrastructure, [NATS JetStream](drivers/nats.md) for throughput and replication, [Redis Streams](drivers/redis-streams.md) only with persistence (AOF or RDB) switched on. Never the memory driver.
- [ ] Topics are declared in `samsa.topics` and created on deploy with `samsa:topic:create --from-config`. Leave `SAMSA_AUTO_CREATE_TOPICS=false`.
- [ ] Each app and environment sharing a server has its own prefix (`SAMSA_DB_TABLE_PREFIX`, `SAMSA_REDIS_PREFIX`, `SAMSA_NATS_PREFIX`). See [Sharing a server between apps](#sharing-a-server-between-apps).

**Transport security and secrets**

- [ ] NATS: `NATS_TLS=true` with `NATS_TLS_CA_FILE`, plus `NATS_TLS_CERT_FILE` / `NATS_TLS_KEY_FILE` for mutual TLS. Leave `NATS_TLS_ALLOW_SELF_SIGNED` off.
- [ ] Redis: `SAMSA_REDIS_SCHEME=tls` (or a `tls` scheme on the Redis connection) and ACL credentials (`SAMSA_REDIS_USERNAME` / `SAMSA_REDIS_PASSWORD`).
- [ ] Database: TLS on the database connection Samsa uses, configured in `config/database.php` as for the rest of the app.
- [ ] Secrets come from files or a secret store, not from committed config: `NATS_USER_FILE`, `NATS_PASS_FILE`, `NATS_TOKEN_FILE` read Docker or Kubernetes secrets.
- [ ] Sensitive payload fields are listed in `samsa.dead_letter.redact_fields` and `samsa.logging.redact_fields`, so dead letters and logs don't keep them in clear text.

**Limits**

- [ ] `SAMSA_MAX_PAYLOAD_BYTES` fits your largest legitimate record (default 1 MB). Store large blobs elsewhere and send a reference.
- [ ] `SAMSA_PRODUCE_RATE_LIMIT` and `producer.topic_rate_limits` cap runaway producers.
- [ ] Workers have `max_records_per_second` and `pause_after_failures` set where a downstream service needs protecting, and run under Supervisor with `--max-records` / `--max-time` / `--memory` limits (see [Consuming](consuming.md)).
- [ ] The event bridge only forwards what it should: `bridge.allowed_events` / `bridge.blocked_events`.

**Deploy and monitoring**

- [ ] `php artisan samsa:check --strict` runs in the deploy pipeline and fails it on unsafe settings. Boot validation (`SAMSA_VALIDATE_CONFIG`) stays on.
- [ ] `php artisan samsa:health --max-lag=… --max-dead-letters=…` runs from your monitoring (cron, probe or uptime check) and alerts on exit code `1`. See [Monitoring](#monitoring).
- [ ] `SAMSA_LOG_CHANNEL` points at a channel you actually read; `SAMSA_AUDIT=true` if you need a record of who produced and consumed what. See [Audit log](#audit-log).

**Retention, pruning and backups**

- [ ] The scheduler runs (`schedule:run` every minute), so `samsa:prune` runs hourly. See [Scheduler entries](#scheduler-entries).
- [ ] Each topic's retention matches what consumers and replays need. With `respect_slowest_consumer`, abandoned groups are removed.
- [ ] `SAMSA_DEAD_LETTER_TTL` and `SAMSA_ONLY_ONCE_TTL` (7 days each by default) fit your incident response and redelivery windows.
- [ ] Backups cover the driver's storage, and a restore has been tested. See [Backups and disaster recovery](#backups-and-disaster-recovery).

## Command reference

Every command accepts `--driver=` to target a non-default driver.

| Command | Purpose |
|---|---|
| **Topics** | |
| `samsa:topic:create {name?} --partitions= [--from-config]` | Create a topic, or every topic declared in config |
| `samsa:topic:list` | Topics with partition counts, record counts and retention |
| `samsa:topic:alter {name} --partitions= --force` | Increase partitions (remaps keys; see [Producing](producing.md#choosing-a-partition-count)) |
| `samsa:topic:delete {name} --force` | Delete a topic, its records and all group offsets for it |
| **Producing** | |
| `samsa:produce {topic} {json} [--key=] [--header=k:v]* [--type=]` | Produce one record (for testing and ops) |
| `samsa:tail {topic} [--partition=] [--from=latest]` | Print records as they arrive (like `tail -f`) |
| **Consuming** | |
| `samsa:consume {group} {topic*} [options]` | Run a worker. See [Worker options](consuming.md#worker-options) |
| `samsa:restart` | Ask all workers to exit gracefully after their current batch |
| `samsa:seek {group} {topic} --to= [--partition=] [--dry-run]` | Move a group's offsets. See [Replay and seek](consuming.md#replay-and-seek) |
| `samsa:groups` | All groups with their topics, members and total lag |
| **Inspection** | |
| `samsa:check [--strict]` | Validate the config; warn about settings that are unsafe in production |
| `samsa:health [--max-lag=] [--max-dead-letters=] [--strict] [--json] [--watch]` | Config, driver reachability, topics, lag, dead letters, delayed records; exits 1 when unhealthy |
| `samsa:status [--group=] [--topic=] [--partition=] [--json]` | Per-partition latest offset, committed offset, lag, owner, lease expiry; delayed records per topic |
| `samsa:status --delayed [--topic=] [--json]` | Delayed records waiting per topic (`Samsa::delayed()->count($topic)`) |
| **Dead letters** | |
| `samsa:failed [--group=] [--topic=]` | List dead letters |
| `samsa:failed:show {id}` | Payload, headers, exception and stack trace |
| `samsa:failed:retry {id?} [--all] [--group=] [--in-place]` | Re-produce (or re-handle in place) |
| `samsa:failed:forget {id}` | Delete one dead letter |
| `samsa:failed:flush [--older-than=]` | Delete dead letters in bulk |
| **Maintenance** | |
| `samsa:prune [--topic=] [--dry-run] [--processed-older-than=]` | Apply retention; expire dead letters; clean the `OnlyOnce` table |
| `samsa:release-delayed` | Move due delayed records into their topics |

## Topics

Declare your topology in `config/samsa.php` and apply it on deploy. That way every environment has the same topics:

```php
'topics' => [
    'orders'       => ['partitions' => 16],
    'payments'     => ['partitions' => 16, 'retention' => ['max_age_seconds' => 60 * 60 * 24 * 90]],
    'page-views'   => ['partitions' => 4,  'retention' => ['max_age_seconds' => 60 * 60 * 24]],
    'laravel-jobs' => ['partitions' => 8],
],
```

```bash
php artisan samsa:topic:create --from-config   # idempotent; safe to run on every deploy
```

`--from-config` creates missing topics and updates retention. It never shrinks partitions, and it refuses to grow them without `--force`.

## Status and lag

```bash
php artisan samsa:status --group=billing
```

```
 Group    Topic   Part  Latest  Committed  Lag   Owner          Lease until
 billing  orders  0     10423   10423      0     app-2:31877    12:04:51
 billing  orders  1     9877    9870       7     app-2:31877    12:04:51
 billing  orders  2     11002   10204      798   app-1:2201     12:04:49   ⚠
 billing  orders  3     10340   10340      0     —              —          ⚠ unowned
```

- **Lag** is the number of records the group hasn't committed yet. Lag that keeps growing on one partition means a hot key or a slow or stuck record. Lag growing on every partition means not enough workers, or slow handlers.
- **Unowned** partitions with lag mean there are fewer live workers than expected.
- `--json` prints machine-readable output for scripts and alerts.

In code, for health checks and dashboards:

```php
$lag = Samsa::stats()->lag('billing', 'orders');           // int, total
$parts = Samsa::stats()->partitions('billing', 'orders');  // per-partition details
```

## Retention

Records are deleted according to each topic's retention policy:

| Driver | How retention runs |
|---|---|
| Database | `samsa:prune` deletes in chunks of 5,000 rows per partition. **Schedule it.** |
| NATS | Natively by JetStream (`max_age`, `max_msgs_per_subject`). With `respect_slowest_consumer`, `samsa:prune` purges below the slowest group instead |
| Redis | Approximate `MAXLEN` on produce, plus `samsa:prune` for age-based `XTRIM MINID` trimming |

A full `samsa:prune` (without `--topic`) also deletes dead letters older than `samsa.dead_letter.ttl_seconds` and `OnlyOnce` markers older than `samsa.only_once.ttl_seconds`.

With `respect_slowest_consumer: true`, nothing that any known group hasn't committed yet is deleted, which avoids data loss when a group is far behind. The trade-off is that an abandoned group stops retention for good. Delete abandoned groups with `samsa:seek {group} {topic} --to=latest` or remove their offsets.

## Scheduler entries

Samsa registers these automatically. You only need the scheduler running:

| Task | Frequency | Can be disabled with |
|---|---|---|
| `samsa:prune` | hourly | `SAMSA_SCHEDULE_PRUNE=false` |
| `samsa:release-delayed` | every second, when a queue connection uses the `samsa` driver | `SAMSA_SCHEDULE_DELAYED=false` |

Production cron:

```cron
* * * * * cd /var/www/app && php artisan schedule:run >> /dev/null 2>&1
```

Sub-minute tasks need `schedule:run` to be invoked every minute, as usual. Laravel then keeps the process alive for the remainder of the minute.

## Deploying

1. Deploy code and run migrations (`samsa_*` tables).
2. `php artisan samsa:topic:create --from-config`.
3. `php artisan samsa:restart`, plus `queue:restart` if you use the queue driver.
4. Supervisor restarts the workers with the new code. They resume from their committed offsets.

**Rolling deploys** across several servers are safe. Old and new workers coexist in the group, and partitions move between them through the normal lease mechanism. Make sure new handler code can still process records produced by old code (and vice versa) during the overlap. See [Payload design](producing.md#payload-design).

**Zero-downtime handler changes:** if a new handler version must reprocess history, deploy it under a **new group name** that starts from `earliest`, let it catch up, then switch over and retire the old group.

## Monitoring

Watch these signals:

| Signal | Source | Alert when |
|---|---|---|
| Lag per group | `samsa:status --json`, `Samsa::stats()->lag()` | Growing for > N minutes |
| Dead letters | `RecordDeadLettered` event, `samsa:failed` | Any new entry (or a rate above a threshold) |
| Unowned partitions | `samsa:status --json` | Unowned and lag > 0 for > `lease_seconds × 2` |
| Worker restarts | Supervisor logs, `WorkerStopping` event | Frequent restarts (crash loop) |
| Produce errors | `QueryException` / `DriverException` in your error tracker | Any |

A dedicated log channel (`SAMSA_LOG_CHANNEL`, see [Configuration → Logging](configuration.md#logging)) records retries, dead letters, rebalances and lost leases, and optionally every produce and consume, with correlation IDs and without payloads.

`php artisan samsa:health` runs the important checks in one go and exits with `1` when something is wrong, so it fits a deploy script, a CI smoke test, a Kubernetes probe or a cron-based alert:

```bash
php artisan samsa:health                                  # config, driver, topics, lag, dead letters, delayed
php artisan samsa:health --max-lag=10000 --max-dead-letters=0 --json
php artisan samsa:health --watch --interval=30            # keep checking, e.g. in a tmux pane
```

| Check | Fails when | Warns when |
|---|---|---|
| config | `samsa:check` finds errors | it finds production warnings |
| driver | the storage can't be reached | |
| topic [name] | a topic declared in `samsa.topics` or used by a subscription is missing | |
| group [g] on [t] | lag is above `--max-lag` | a partition has lag but no worker owns it |
| dead letters | more than `--max-dead-letters` are stored | |

With `--strict`, warnings fail too.

Example: a health endpoint for your uptime monitor:

```php
Route::get('/health/samsa', function () {
    $lag = Samsa::stats()->lag('billing', 'orders');

    return response()->json(['lag' => $lag], $lag > 10_000 ? 503 : 200);
});
```

Laravel Pulse: a Samsa recorder and card (lag per group, throughput, dead letters) is planned. Until then, record `RecordConsumed` / `RecordDeadLettered` events with a custom Pulse recorder.

## Audit log

For compliance or abuse investigations, Samsa can write one entry per produced and per consumed record:

```php
'audit' => [
    'enabled'     => env('SAMSA_AUDIT', false),
    'channel'     => env('SAMSA_AUDIT_CHANNEL'), // e.g. a daily channel kept for 90 days
    'user_header' => 'user_id',
],
```

Each entry is `[samsa.audit] produce` or `[samsa.audit] consume`, with `topic`, `partition`, `offset`, `key`, `event_type`, `message_id`, `producer` or `group`, `user` and `at` (UTC, microseconds). Payloads are not logged. The `user` is read from the header named by `user_header`, so add it when producing:

```php
Samsa::topic('orders')->key($order->id)->withHeaders(['user_id' => auth()->id()])->produce($payload);
```

Entries go to a log channel, so how long they are kept is the channel's rotation setting (for example `'days' => 90` on a `daily` channel). There is no separate table to prune. Ship the channel to your SIEM if you need tamper-evident storage.

## Sharing a server between apps

Samsa has no global topic namespace: each driver keeps everything under its own prefix. Two apps (or staging and production) can share one database, Redis or NATS server safely as long as each uses a different prefix:

| Driver | Setting | Env |
|---|---|---|
| Database | `drivers.database.table_prefix` (`samsa_*` tables become `{prefix}samsa_*`) | `SAMSA_DB_TABLE_PREFIX` |
| Redis | `drivers.redis.prefix` (every key) | `SAMSA_REDIS_PREFIX` |
| NATS | `drivers.nats.prefix` (subjects `{prefix}.*`, streams `{PREFIX}_*`, state `{prefix}-state`) | `SAMSA_NATS_PREFIX` |

With the same prefix, both apps see each other's topics, offsets and dead letters. That is the behaviour you want when they are meant to share topics, and data corruption when they are not. Empty Redis and NATS prefixes are rejected at boot. For the Database driver, a separate database (or `SAMSA_DB_CONNECTION`) works too; run the migrations after setting the table prefix.

## Switching drivers

Drivers don't share storage, so switching moves *new* records. History is not migrated automatically:

1. Create the topics on the new driver (`samsa:topic:create --from-config --driver=nats`).
2. Start consumers on the new driver (`--driver=nats`) alongside the old ones.
3. Switch producers (`SAMSA_DRIVER=nats`).
4. Let the old consumers drain (lag 0), then stop them.

If you need history on the new driver, run a relay group that reads the old topic from `earliest` and produces to the new driver with `dedupKey($record->messageId())`. See the [relay pattern](producing.md#guaranteed-delivery-to-nats-or-redis-the-relay-pattern).

## Backups and disaster recovery

- **Database driver:** the log and offsets live in your database, so your normal database backups cover them. Restoring a backup restores records and offsets **consistently**, from the same point in time.
- **NATS:** use JetStream stream snapshots (`nats stream backup`) or R3 replication. Lease and offset state lives in JetStream too.
- **Redis:** use RDB/AOF persistence. Without persistence, Redis Streams is not durable.

After a restore, consumers resume from the restored offsets. Anything produced after the backup is gone, and effects of records consumed after the backup may be repeated, so idempotent handlers matter here too.

## Capacity planning

Rough Database-driver numbers to start from. Measure on your own hardware (`benchmarks/` in the repo):

| Factor | Effect |
|---|---|
| Produce | One `SELECT … FOR UPDATE` + one insert per record. Use `produceBatch()` for bulk writes |
| Partitions | Writes to different partitions run in parallel; writes to one partition are serialized |
| Consume | One indexed range read per partition per batch + one upsert per commit |
| Table size | Plan for `records/day × retention days × average record size`, plus about 30% for indexes |

If you need more than a few thousand records per second sustained, use the [NATS driver](drivers/nats.md).
