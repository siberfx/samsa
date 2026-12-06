<?php

namespace Siberfx\Samsa\Tests\Support;

use Carbon\CarbonImmutable;
use Closure;
use PHPUnit\Framework\Assert;
use ReflectionClass;
use ReflectionMethod;
use Siberfx\Samsa\Contracts\StorageDriver;
use Siberfx\Samsa\Testing\StorageDriverContract;
use Throwable;

/**
 * Runs the shipped StorageDriverContract (a PHPUnit trait for custom-driver
 * authors) from Pest: Pest doesn't run test methods inherited from a trait,
 * so each contract method becomes one Pest test calling run().
 */
final class StorageDriverContractRunner extends Assert
{
    use StorageDriverContract;

    /** @var class-string<Throwable>|null */
    private ?string $expectedException = null;

    /**
     * @param  Closure(): StorageDriver  $factory
     */
    public function __construct(private readonly Closure $factory) {}

    /**
     * The contract's test methods.
     *
     * @return list<string>
     */
    public static function tests(): array
    {
        $methods = (new ReflectionClass(StorageDriverContract::class))->getMethods(ReflectionMethod::IS_PUBLIC);

        return array_values(array_filter(array_map(fn (ReflectionMethod $m) => $m->getName(), $methods), fn (string $name) => str_starts_with($name, 'test_')));
    }

    public function run(string $method): void
    {
        $this->expectedException = null;

        try {
            $this->{$method}();
        } catch (Throwable $e) {
            if ($this->expectedException !== null && $e instanceof $this->expectedException) {
                self::assertInstanceOf($this->expectedException, $e);

                return;
            }

            throw $e;
        } finally {
            CarbonImmutable::setTestNow();
        }

        if ($this->expectedException !== null) {
            self::fail("Failed asserting that exception of type \"{$this->expectedException}\" is thrown.");
        }
    }

    protected function driver(): StorageDriver
    {
        return ($this->factory)();
    }

    /**
     * @param  class-string<Throwable>  $exception
     */
    protected function expectException(string $exception): void
    {
        $this->expectedException = $exception;
    }
}
