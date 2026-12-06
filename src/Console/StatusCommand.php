<?php

namespace Siberfx\Samsa\Console;

use Illuminate\Console\Command;
use LogicException;
use Siberfx\Samsa\Client;
use Siberfx\Samsa\Console\Concerns\UsesSamsaDriver;

class StatusCommand extends Command
{
    use UsesSamsaDriver;

    protected $signature = 'samsa:status
        {--group= : Only this group}
        {--topic= : Only this topic}
        {--partition= : Only this partition}
        {--json : Machine-readable output}
        {--delayed : Only show delayed records waiting per topic}
        {--driver= : The Samsa driver to use}';

    protected $description = 'Show offsets, lag and partition owners per consumer group';

    public function handle(): int
    {
        $client = $this->client();

        if ($this->option('delayed')) {
            return $this->showDelayed($this->delayedCounts($client));
        }
        $groups = $client->storage()->offsets()->allGroups();

        // Subscribed groups appear even before their first commit.
        foreach ($this->samsa()->subscriptions()->all() as $group => $topics) {
            $groups[$group] = array_values(array_unique([...($groups[$group] ?? []), ...array_keys($topics)]));
        }

        ksort($groups);
        $rows = [];

        foreach ($groups as $group => $topics) {
            if ($this->option('group') && $this->option('group') !== $group) {
                continue;
            }

            foreach ($topics as $topic) {
                if (($this->option('topic') && $this->option('topic') !== $topic) || $client->storage()->log()->topic($topic) === null) {
                    continue;
                }

                foreach ($client->stats()->partitions($group, $topic) as $row) {
                    if ($this->option('partition') !== null && (int) $this->option('partition') !== $row['partition']) {
                        continue;
                    }

                    $rows[] = ['group' => $group, 'topic' => $topic, ...$row];
                }
            }
        }

        if ($this->option('json')) {
            $this->line((string) json_encode(array_map(fn (array $row) => [
                ...$row,
                'locked_until' => $row['locked_until']?->toIso8601String(),
            ], $rows), JSON_PRETTY_PRINT));

            return self::SUCCESS;
        }

        $delayed = array_filter($this->delayedCounts($client));

        if ($rows === []) {
            $this->components->info('No consumer groups yet.');
            $this->delayedSummary($delayed);

            return self::SUCCESS;
        }

        $this->table(
            ['Group', 'Topic', 'Part', 'Latest', 'Committed', 'Lag', 'Owner', 'Lease until'],
            array_map(fn (array $row) => [
                $row['group'],
                $row['topic'],
                $row['partition'],
                $row['latest'] ?? '-',
                $row['committed'] ?? '-',
                $row['lag'] > 0 && $row['owner'] === null ? "<fg=yellow>{$row['lag']} (unowned)</>" : $row['lag'],
                $row['owner'] ?? '-',
                $row['locked_until']?->format('H:i:s') ?? '-',
            ], $rows),
        );

        $this->delayedSummary($delayed);

        return self::SUCCESS;
    }

    /**
     * Delayed records waiting per topic (empty when the driver has no delayed store).
     *
     * @return array<string, int>
     */
    private function delayedCounts(Client $client): array
    {
        try {
            $store = $client->delayed();
        } catch (LogicException) {
            return [];
        }

        $counts = [];

        foreach ($client->storage()->log()->topics() as $topic) {
            if (! $this->option('topic') || $this->option('topic') === $topic->name) {
                $counts[$topic->name] = $store->count($topic->name);
            }
        }

        ksort($counts);

        return $counts;
    }

    /**
     * @param  array<string, int>  $counts
     */
    private function showDelayed(array $counts): int
    {
        if ($this->option('json')) {
            $this->line((string) json_encode((object) $counts, JSON_PRETTY_PRINT));

            return self::SUCCESS;
        }

        if ($counts === []) {
            $this->components->info('No topics yet.');

            return self::SUCCESS;
        }

        $this->table(['Topic', 'Delayed'], array_map(fn (string $topic, int $count) => [$topic, $count], array_keys($counts), $counts));

        return self::SUCCESS;
    }

    /**
     * @param  array<string, int>  $delayed  topics with delayed records
     */
    private function delayedSummary(array $delayed): void
    {
        foreach ($delayed as $topic => $count) {
            $this->components->twoColumnDetail("Delayed records on [{$topic}]", (string) $count);
        }
    }
}
