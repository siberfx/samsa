<?php

namespace Siberfx\Samsa\Tests\Support;

use Illuminate\Support\Facades\Log;
use Monolog\Handler\TestHandler;
use Monolog\LogRecord;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Shared setup for Feature/LoggingTest.php.
 */
abstract class LoggingCase extends TestCase
{
    protected function defineEnvironment($app): void
    {
        parent::defineEnvironment($app);

        $app['config']->set('logging.channels.samsa', ['driver' => 'monolog', 'handler' => TestHandler::class]);
        $app['config']->set('samsa.logging', [
            'channel' => 'samsa',
            'level' => 'debug',
            'log_produces' => true,
            'log_consumes' => true,
            'log_failures' => true,
            'log_rebalances' => true,
            'redact_fields' => ['token'],
        ]);
    }

    /**
     * @return list<LogRecord>
     */
    protected function records(): array
    {
        /** @var TestHandler $handler */
        $handler = Log::channel('samsa')->getLogger()->getHandlers()[0];

        return $handler->getRecords();
    }

    /**
     * @return list<string>
     */
    protected function messages(): array
    {
        return array_map(fn (LogRecord $r) => $r->level->getName().' '.$r->message, $this->records());
    }
}
