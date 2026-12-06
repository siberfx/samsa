<?php

namespace Siberfx\Samsa\Console;

use Illuminate\Console\Command;
use Illuminate\Support\Sleep;
use LogicException;
use Siberfx\Samsa\Client;
use Siberfx\Samsa\Console\Concerns\UsesSamsaDriver;
use Siberfx\Samsa\Support\ConfigValidator;
use Throwable;

class HealthCommand extends Command
{
    use UsesSamsaDriver;

    protected $signature = 'samsa:health
        {--max-lag= : Fail when a subscribed group lags more than this many records on a topic}
        {--max-dead-letters= : Fail when more dead letters than this are stored}
        {--strict : Treat warnings (unsafe config, unowned partitions with lag) as failures}
        {--json : Machine-readable output}
        {--watch : Re-run the checks until interrupted}
        {--interval=10 : Seconds between runs with --watch}
        {--runs=0 : Stop --watch after this many runs (0 = never)}
        {--driver= : The Samsa driver to use}';

    protected $description = 'Check that Samsa is configured, reachable and keeping up; exits 1 when unhealthy';

    private const OK = 'ok';

    private const WARN = 'warn';

    private const FAIL = 'fail';

    public function handle(ConfigValidator $validator): int
    {
        $runs = 0;

        do {
            $checks = $this->checks($validator);
            $healthy = $this->healthy($checks);
            $this->report($checks, $healthy);

            if (! $this->option('watch') || ((int) $this->option('runs') > 0 && ++$runs >= (int) $this->option('runs'))) {
                return $healthy ? self::SUCCESS : self::FAILURE;
            }

            Sleep::for(max(1, (int) $this->option('interval')))->seconds();
        } while (true);
    }

    /**
     * @return list<array{check: string, status: string, detail: string}>
     */
    private function checks(ConfigValidator $validator): array
    {
        $checks = [];

        foreach ($validator->errors() as $error) {
            $checks[] = $this->check('config', self::FAIL, $error);
        }

        foreach ($validator->warnings() as $warning) {
            $checks[] = $this->check('config', self::WARN, $warning);
        }

        if ($checks === []) {
            $checks[] = $this->check('config', self::OK, 'valid');
        }

        try {
            $client = $this->client();
            $existing = [];

            foreach ($client->storage()->log()->topics() as $topic) {
                $existing[$topic->name] = true;
            }

            $checks[] = $this->check("driver [{$client->name()}]", self::OK, 'reachable');
        } catch (Throwable $e) {
            $checks[] = $this->check('driver ['.($this->driverName() ?? $this->samsa()->getDefaultDriver()).']', self::FAIL, 'unreachable: '.$e->getMessage());

            return $checks;
        }

        $subscriptions = $this->samsa()->subscriptions()->all();
        $expected = array_keys((array) $this->laravel['config']->get('samsa.topics', []));

        foreach ($subscriptions as $topics) {
            $expected = [...$expected, ...array_keys($topics)];
        }

        foreach (array_unique($expected) as $topic) {
            $checks[] = isset($existing[$topic])
                ? $this->check("topic [{$topic}]", self::OK, 'exists')
                : $this->check("topic [{$topic}]", self::FAIL, 'missing: run `php artisan samsa:topic:create --from-config`');
        }

        foreach ($subscriptions as $group => $topics) {
            foreach (array_keys($topics) as $topic) {
                if (isset($existing[$topic])) {
                    $checks[] = $this->lagCheck($client, $group, $topic);
                }
            }
        }

        return [...$checks, ...$this->storeChecks($client)];
    }

    /**
     * @return array{check: string, status: string, detail: string}
     */
    private function lagCheck(Client $client, string $group, string $topic): array
    {
        $lag = 0;
        $unowned = [];

        foreach ($client->stats()->partitions($group, $topic) as $row) {
            $lag += $row['lag'];

            if ($row['lag'] > 0 && $row['owner'] === null) {
                $unowned[] = $row['partition'];
            }
        }

        $maxLag = $this->option('max-lag');
        $name = "group [{$group}] on [{$topic}]";

        return match (true) {
            $maxLag !== null && $lag > (int) $maxLag => $this->check($name, self::FAIL, "lag {$lag} exceeds {$maxLag}"),
            $unowned !== [] => $this->check($name, self::WARN, "lag {$lag}, partitions ".implode(',', $unowned).' have lag but no worker'),
            default => $this->check($name, self::OK, "lag {$lag}"),
        };
    }

    /**
     * @return list<array{check: string, status: string, detail: string}>
     */
    private function storeChecks(Client $client): array
    {
        $checks = [];
        $deadLetters = count($client->deadLetters()->all(limit: PHP_INT_MAX));
        $max = $this->option('max-dead-letters');

        $checks[] = $max !== null && $deadLetters > (int) $max
            ? $this->check('dead letters', self::FAIL, "{$deadLetters} stored, more than {$max}")
            : $this->check('dead letters', self::OK, "{$deadLetters} stored");

        try {
            $checks[] = $this->check('delayed records', self::OK, $client->delayed()->count().' waiting');
        } catch (LogicException) {
            // custom driver without a delayed store
        }

        return $checks;
    }

    /**
     * @param  list<array{check: string, status: string, detail: string}>  $checks
     */
    private function healthy(array $checks): bool
    {
        foreach ($checks as $check) {
            if ($check['status'] === self::FAIL || ($check['status'] === self::WARN && $this->option('strict'))) {
                return false;
            }
        }

        return true;
    }

    /**
     * @param  list<array{check: string, status: string, detail: string}>  $checks
     */
    private function report(array $checks, bool $healthy): void
    {
        if ($this->option('json')) {
            $this->line((string) json_encode(['healthy' => $healthy, 'checks' => $checks], JSON_PRETTY_PRINT));

            return;
        }

        foreach ($checks as $check) {
            $color = match ($check['status']) {
                self::OK => 'green',
                self::WARN => 'yellow',
                default => 'red',
            };

            $this->components->twoColumnDetail($check['check'], "<fg={$color}>{$check['detail']}</>");
        }

        $healthy
            ? $this->components->info('Samsa is healthy.')
            : $this->components->error('Samsa is unhealthy.');
    }

    /**
     * @return array{check: string, status: string, detail: string}
     */
    private function check(string $check, string $status, string $detail): array
    {
        return ['check' => $check, 'status' => $status, 'detail' => $detail];
    }
}
