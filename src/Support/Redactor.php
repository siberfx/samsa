<?php

namespace Siberfx\Samsa\Support;

/**
 * Masks values whose key contains one of the configured words, at any depth
 * (case-insensitive: "token" matches "token", "api_token" and "X-Auth-Token").
 */
final class Redactor
{
    public const MASK = '[REDACTED]';

    /** @var list<string> */
    private readonly array $needles;

    /**
     * @param  iterable<mixed>  $fields
     */
    public function __construct(iterable $fields = [])
    {
        $needles = [];

        foreach ($fields as $field) {
            if (is_string($field) && trim($field) !== '') {
                $needles[] = strtolower(trim($field));
            }
        }

        $this->needles = array_values(array_unique($needles));
    }

    public function enabled(): bool
    {
        return $this->needles !== [];
    }

    public function matches(string|int $key): bool
    {
        $key = strtolower((string) $key);

        foreach ($this->needles as $needle) {
            if (str_contains($key, $needle)) {
                return true;
            }
        }

        return false;
    }

    /**
     * @template T of array
     *
     * @param  T  $data
     * @return T
     */
    public function redact(array $data): array
    {
        foreach ($data as $key => $value) {
            if ($this->matches($key)) {
                $data[$key] = self::MASK;
            } elseif (is_array($value)) {
                $data[$key] = $this->redact($value);
            }
        }

        return $data;
    }
}
