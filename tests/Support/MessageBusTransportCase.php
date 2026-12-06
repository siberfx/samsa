<?php

namespace Siberfx\Samsa\Tests\Support;

use Siberfx\MessageBus\MessageBusServiceProvider;
use Siberfx\MessageBus\Transport\Serialization\PhpSerializer;
use Siberfx\MessageBus\Transport\TransportManager;
use Siberfx\Samsa\Bus\SamsaTransport;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Tests\TestCase;

/**
 * Shared setup for Feature/MessageBusTransportTest.php.
 */
abstract class MessageBusTransportCase extends TestCase
{
    protected function setUp(): void
    {
        if (! class_exists(TransportManager::class)) {
            $this->markTestSkipped('siberfx/message-bus is not installed (it requires Laravel 13).');
        }

        parent::setUp();

        Samsa::createTopic('bus-events', 2);
    }

    protected function getPackageProviders($app): array
    {
        return class_exists(MessageBusServiceProvider::class)
            ? [...parent::getPackageProviders($app), MessageBusServiceProvider::class]
            : parent::getPackageProviders($app);
    }

    protected function defineEnvironment($app): void
    {
        parent::defineEnvironment($app);

        $app['config']->set('message-bus.transports.events', [
            'driver' => 'samsa',
            'topic' => 'bus-events',
            'group' => 'message-bus',
            'batch_size' => 10,
        ]);
    }

    protected function transport(): SamsaTransport
    {
        return new SamsaTransport($this->app, new PhpSerializer, 'bus-events', 'message-bus', null, 10, 30);
    }
}
