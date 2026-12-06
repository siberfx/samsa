<?php

namespace Siberfx\Samsa\Exceptions;

class InvalidConfigurationException extends SamsaException
{
    /**
     * @param  list<string>  $errors
     */
    public static function withErrors(array $errors): self
    {
        return new self("Invalid Samsa configuration:\n - ".implode("\n - ", $errors)."\nRun `php artisan samsa:check` for details, or set SAMSA_VALIDATE_CONFIG=false to skip this check.");
    }
}
