<?php

declare(strict_types=1);

namespace HyperfTest\Cases;

use PHPUnit\Framework\TestCase;
use Swoole\Coroutine\Scheduler;

abstract class AbstractTestCase extends TestCase
{
    /**
     * Run the given closure inside a Swoole coroutine.
     */
    protected function inCoroutine(callable $closure): void
    {
        $scheduler = new Scheduler();
        $scheduler->add($closure);
        $scheduler->start();
    }
}
