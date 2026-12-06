<?php

use Siberfx\Samsa\Drivers\InMemory\InMemoryDriver;

storageDriverContract(fn () => new InMemoryDriver);
