<?php

namespace Siberfx\Samsa\Console;

use Carbon\CarbonImmutable;
use Illuminate\Console\Command;
use Siberfx\Samsa\Console\Concerns\ParsesDurations;
use Siberfx\Samsa\Console\Concerns\UsesSamsaDriver;
use Siberfx\Samsa\Contracts\DeadLetterStore;
use Siberfx\Samsa\Data\TopicConfig;
use Siberfx\Samsa\Idempotency\OnlyOnce;

class PruneCommand extends Command
{
    use ParsesDurations;
    use UsesSamsaDriver;

    protected $signature = 'samsa:prune
        {--topic= : Only this topic}
        {--dry-run : Show the retention that would be applied}
        {--processed-older-than= : Also delete OnlyOnce markers older than this, e.g. 30d}
        {--driver= : The Samsa driver to use}';

    protected $description = 'Delete records according to each topic retention policy';

    public function handle(): int
    {
        $client = $this->client();
        $storage = $client->storage();

        $topics = array_filter(
            $storage->log()->topics(),
            fn (TopicConfig $t) => ! $this->option('topic') || $t->name === $this->option('topic'),
        );

        foreach ($topics as $topic) {
            $policy = $topic->retention;

            if ($this->option('dry-run')) {
                $this->components->twoColumnDetail($topic->name, sprintf(
                    'max age: %s, max per partition: %s%s',
                    $policy->maxAgeSeconds === null ? 'none' : $policy->maxAgeSeconds.'s',
                    $policy->maxRecordsPerPartition ?? 'none',
                    $policy->respectSlowestConsumer ? ', respecting the slowest group' : '',
                ));

                continue;
            }

            $protect = null;

            if ($policy->respectSlowestConsumer) {
                $protect = [];

                foreach (range(0, $topic->partitions - 1) as $partition) {
                    $slowest = PHP_INT_MAX;

                    foreach ($storage->offsets()->groups($topic->name) as $group) {
                        $committed = $storage->offsets()->committed($group, $topic->name, $partition);
                        $slowest = min($slowest, $committed === null ? -1 : (int) $committed);
                    }

                    $protect[$partition] = match (true) {
                        $slowest === PHP_INT_MAX => $storage->log()->latestOffset($topic->name, $partition),
                        $slowest < 0 => null,
                        default => (string) $slowest,
                    };
                }
            }

            $deleted = $storage->log()->prune($topic->name, $policy, $protect);
            $this->components->twoColumnDetail($topic->name, "{$deleted} record(s) deleted");
        }

        $this->pruneDeadLetters($client->deadLetters());

        $this->pruneOnlyOnceMarkers();

        return self::SUCCESS;
    }

    /**
     * --processed-older-than wins; otherwise a full prune applies samsa.only_once.ttl_seconds.
     */
    private function pruneOnlyOnceMarkers(): void
    {
        $explicit = $this->option('processed-older-than');
        $ttl = $this->laravel['config']->get('samsa.only_once.ttl_seconds');

        if (! $explicit && ($ttl === null || $ttl === '' || $this->option('topic'))) {
            return;
        }

        $before = $explicit ? $this->ago((string) $explicit) : CarbonImmutable::now('UTC')->subSeconds((int) $ttl);

        if ($this->option('dry-run')) {
            $this->components->twoColumnDetail('OnlyOnce markers', 'older than '.$before->toIso8601String().' would be deleted');

            return;
        }

        $onlyOnce = $this->laravel->make(OnlyOnce::class);

        // Apps that never ran the OnlyOnce migration (e.g. NATS or Redis only) have nothing to prune.
        if (! $explicit && ! $onlyOnce->installed()) {
            return;
        }

        $deleted = $onlyOnce->prune($before);
        $this->components->twoColumnDetail('OnlyOnce markers', "{$deleted} deleted");
    }

    private function pruneDeadLetters(DeadLetterStore $deadLetters): void
    {
        $ttl = $this->laravel['config']->get('samsa.dead_letter.ttl_seconds');

        // Dead letters aren't per topic: only a full prune touches them.
        if ($ttl === null || $ttl === '' || $this->option('topic')) {
            return;
        }

        if ($this->option('dry-run')) {
            $this->components->twoColumnDetail('Dead letters', "older than {$ttl}s would be deleted");

            return;
        }

        $deleted = $deadLetters->flush(CarbonImmutable::now('UTC')->subSeconds((int) $ttl));
        $this->components->twoColumnDetail('Dead letters', "{$deleted} expired");
    }
}
