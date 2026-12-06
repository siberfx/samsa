<?php

namespace Siberfx\Samsa\Console;

use Illuminate\Console\Command;
use Siberfx\Samsa\Support\ConfigValidator;

class CheckCommand extends Command
{
    protected $signature = 'samsa:check
        {--strict : Fail on warnings too}';

    protected $description = 'Validate the Samsa configuration and flag settings that are unsafe in production';

    public function handle(ConfigValidator $validator): int
    {
        $errors = $validator->errors();
        $warnings = $validator->warnings();

        foreach ($errors as $error) {
            $this->components->error($error);
        }

        foreach ($warnings as $warning) {
            $this->components->warn($warning);
        }

        if ($errors === [] && $warnings === []) {
            $this->components->info('The Samsa configuration looks good.');
        }

        return $errors !== [] || ($this->option('strict') && $warnings !== []) ? self::FAILURE : self::SUCCESS;
    }
}
