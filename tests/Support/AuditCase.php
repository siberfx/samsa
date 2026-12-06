<?php

namespace Siberfx\Samsa\Tests\Support;

use Monolog\Handler\TestHandler;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Shared setup for Feature/AuditTest.php: audit entries go to an in-memory channel.
 */
abstract class AuditCase extends TestCase
{
    protected function defineEnvironment($app): void
    {
        parent::defineEnvironment($app);

        $app['config']->set('logging.channels.audit', ['driver' => 'monolog', 'handler' => TestHandler::class]);
        $app['config']->set('samsa.audit', ['enabled' => true, 'channel' => 'audit', 'user_header' => 'user_id']);
    }

    /**
     * @return list<array{message: string, context: array<string, mixed>}>
     */
    protected function auditEntries(): array
    {
        /** @var TestHandler $handler */
        $handler = $this->app['log']->channel('audit')->getLogger()->getHandlers()[0];

        return array_map(fn ($r) => ['message' => $r->message, 'context' => $r->context], $handler->getRecords());
    }
}
