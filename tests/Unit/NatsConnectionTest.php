<?php

namespace Siberfx\Samsa\Tests\Unit;

use PHPUnit\Framework\TestCase;
use Siberfx\Samsa\Drivers\Nats\NatsConnection;
use Siberfx\Samsa\Exceptions\DriverException;

final class NatsConnectionTest extends TestCase
{
    /** @var list<string> */
    private array $files = [];

    protected function tearDown(): void
    {
        foreach ($this->files as $file) {
            @unlink($file);
        }

        parent::tearDown();
    }

    public function test_inline_credentials_are_used_without_files(): void
    {
        $connection = new NatsConnection(['user' => 'samsa', 'pass' => 'inline', 'token' => '']);

        $this->assertSame(['user' => 'samsa', 'pass' => 'inline', 'token' => null], $connection->credentials());
    }

    public function test_credentials_are_read_from_secret_files_and_win_over_inline_values(): void
    {
        $connection = new NatsConnection([
            'user' => 'inline-user',
            'pass' => 'inline-pass',
            'user_file' => $this->secret("samsa\n"),
            'pass_file' => $this->secret("  s3cret \n"),
        ]);

        $this->assertSame(['user' => 'samsa', 'pass' => 's3cret', 'token' => null], $connection->credentials());

        $configuration = $connection->configuration();
        $this->assertSame('samsa', $configuration->user);
        $this->assertSame('s3cret', $configuration->pass);
    }

    public function test_an_unreadable_secret_file_throws(): void
    {
        $connection = new NatsConnection(['token_file' => sys_get_temp_dir().'/samsa-missing-'.bin2hex(random_bytes(4))]);

        $this->expectException(DriverException::class);
        $this->expectExceptionMessage('token_file');

        $connection->credentials();
    }

    private function secret(string $contents): string
    {
        $file = (string) tempnam(sys_get_temp_dir(), 'samsa');
        file_put_contents($file, $contents);

        return $this->files[] = $file;
    }
}
