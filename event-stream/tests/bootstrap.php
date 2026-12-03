<?php

declare(strict_types=1);

$autoload = dirname(__DIR__) . '/vendor/autoload.php';

if (! is_file($autoload)) {
    // Standalone install missing; fall back to the monorepo root vendor.
    $autoload = dirname(__DIR__, 2) . '/vendor/autoload.php';
}

$loader = require $autoload;

// A package's autoload-dev only applies when it is the root package.
$loader->addPsr4('HyperfTest\\', __DIR__);
