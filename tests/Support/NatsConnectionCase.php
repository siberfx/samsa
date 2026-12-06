<?php

namespace Siberfx\Samsa\Tests\Support;

use PHPUnit\Framework\TestCase;

/**
 * Shared setup for Unit/NatsConnectionTest.php.
 */
abstract class NatsConnectionCase extends TestCase
{
    /** @var list<string> */
    protected array $files = [];

    protected function secret(string $contents): string
    {
        $file = (string) tempnam(sys_get_temp_dir(), 'samsa');
        file_put_contents($file, $contents);

        return $this->files[] = $file;
    }
}
