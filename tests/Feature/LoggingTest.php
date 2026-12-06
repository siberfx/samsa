<?php

namespace Siberfx\Samsa\Tests\Feature;

use Illuminate\Support\Facades\Log;
use Monolog\Handler\TestHandler;
use Monolog\LogRecord;
use Siberfx\Samsa\Consumer\WorkerOptions;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Logging\SamsaLogger;
use Siberfx\Samsa\Tests\Fixtures\Journal;
use Siberfx\Samsa\Tests\Fixtures\SometimesFailingHandler;
use Siberfx\Samsa\Tests\TestCase;

final class LoggingTest extends TestCase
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

    protected function setUp(): void
    {
        parent::setUp();

        Journal::reset();
        Samsa::createTopic('orders', 1);
    }

    /**
     * @return list<LogRecord>
     */
    private function records(): array
    {
        /** @var TestHandler $handler */
        $handler = Log::channel('samsa')->getLogger()->getHandlers()[0];

        return $handler->getRecords();
    }

    /**
     * @return list<string>
     */
    private function messages(): array
    {
        return array_map(fn (LogRecord $r) => $r->level->getName().' '.$r->message, $this->records());
    }

    public function test_produces_consumes_failures_and_rebalances_are_logged_without_payloads(): void
    {
        Samsa::subscribe('billing', 'orders', SometimesFailingHandler::class);
        Samsa::produce('orders', ['n' => 0, 'fail' => true, 'card' => '4242'], key: 'k', headers: ['correlation_id' => 'c-1', 'auth_token' => 'abc']);
        Samsa::produce('orders', ['n' => 1], key: 'k');

        Samsa::worker()->run('billing', ['orders'], WorkerOptions::fromConfig((array) config('samsa.consumer'), ['stopWhenEmpty' => true]));

        $messages = $this->messages();
        $this->assertContains('DEBUG [samsa] Record produced', $messages);
        $this->assertContains('WARNING [samsa] Record failed, retrying', $messages);
        $this->assertContains('ERROR [samsa] Record dead-lettered', $messages);
        $this->assertContains('DEBUG [samsa] Record consumed', $messages);
        $this->assertContains('INFO [samsa] Partition assigned', $messages);
        $this->assertContains('INFO [samsa] Worker stopping', $messages);

        $produced = $this->records()[0]->context;
        $this->assertSame('orders', $produced['topic']);
        $this->assertSame('0', $produced['offset']);
        $this->assertSame('c-1', $produced['correlation_id']);
        $this->assertNotNull($produced['message_id']);
        $this->assertSame('[REDACTED]', $produced['headers']['auth_token']);
        $this->assertArrayNotHasKey('payload', $produced);

        $consumed = collect($this->records())->first(fn (LogRecord $r) => $r->message === '[samsa] Record consumed')->context;
        $this->assertSame('billing', $consumed['group']);
        $this->assertIsFloat($consumed['duration_ms']);

        $this->assertStringNotContainsString('4242', json_encode(array_map(fn (LogRecord $r) => $r->context, $this->records())));
    }

    public function test_logging_is_off_without_a_channel(): void
    {
        $logger = new SamsaLogger($this->app['log'], ['channel' => null]);

        $this->assertFalse($logger->enabled());
        $logger->warning('ignored'); // no channel, no error
    }
}
