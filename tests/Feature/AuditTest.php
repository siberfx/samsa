<?php

use Illuminate\Events\Dispatcher;
use Siberfx\Samsa\Data\Record;
use Siberfx\Samsa\Events\RecordProduced;
use Siberfx\Samsa\Facades\Samsa;
use Siberfx\Samsa\Logging\AuditLogger;
use Siberfx\Samsa\Tests\Support\AuditCase;

uses(AuditCase::class);

test('every produce and consume is audited with the user and no payload', function () {
    Samsa::createTopic('orders', 1);
    Samsa::subscribe('billing', 'orders', fn (Record $record) => null);

    Samsa::topic('orders')->key('o-1')->withHeaders(['user_id' => 42])->produce(['card' => '4242']);
    Samsa::consumeUntilEmpty('billing', 'orders');

    $entries = $this->auditEntries();
    expect(array_column($entries, 'message'))->toBe(['[samsa.audit] produce', '[samsa.audit] consume']);

    [$produce, $consume] = array_column($entries, 'context');
    expect($produce)->toMatchArray(['action' => 'produce', 'topic' => 'orders', 'partition' => 0, 'offset' => '0', 'key' => 'o-1', 'user' => 42])
        ->and($produce['message_id'])->not->toBeNull()
        ->and($produce['at'])->toBeString();
    expect($consume)->toMatchArray(['action' => 'consume', 'group' => 'billing', 'offset' => '0', 'user' => 42, 'message_id' => $produce['message_id']]);

    expect(json_encode($entries))->not->toContain('4242');
});

test('nothing is audited when disabled', function () {
    $logger = new AuditLogger($this->app['log'], ['enabled' => false]);
    expect($logger->enabled())->toBeFalse();

    $events = new Dispatcher;
    $logger->subscribe($events);
    expect($events->hasListeners(RecordProduced::class))->toBeFalse();
});
