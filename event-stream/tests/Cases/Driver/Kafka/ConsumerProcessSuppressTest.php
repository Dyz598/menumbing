<?php

declare(strict_types=1);

namespace HyperfTest\Cases\Driver\Kafka;

use Hyperf\Contract\ConfigInterface;
use HyperfTest\Cases\AbstractTestCase;
use InvalidArgumentException;
use longlang\phpkafka\Exception\KafkaErrorException;
use longlang\phpkafka\Protocol\ErrorCode;
use Menumbing\EventStream\Consumer\ConsumerProcess;
use Menumbing\EventStream\Enum\Result;
use Mockery;
use PHPUnit\Framework\Attributes\DataProvider;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;
use Throwable;

class ConsumerProcessSuppressTest extends AbstractTestCase
{
    protected function tearDown(): void
    {
        Mockery::close();
    }

    #[DataProvider('suppressible')]
    public function testItSuppressesRecoverableFailuresWhenEnabled(Throwable $error): void
    {
        $this->assertTrue($this->shouldSuppress($error, true));
    }

    #[DataProvider('suppressible')]
    public function testItLogsRecoverableFailuresWhenDisabled(Throwable $error): void
    {
        $this->assertFalse($this->shouldSuppress($error, false));
    }

    public function testItDoesNotSuppressUnrelatedInvalidArguments(): void
    {
        $this->assertFalse($this->shouldSuppress(new InvalidArgumentException('Invalid bootstrapServer'), true));
    }

    public static function suppressible(): array
    {
        return [
            'not leader' => [new KafkaErrorException('[6]', ErrorCode::NOT_LEADER_OR_FOLLOWER)],
            'not coordinator' => [new KafkaErrorException('[16]', ErrorCode::NOT_COORDINATOR)],
            'broker missing from cached list' => [new InvalidArgumentException('Not found brokerId 1')],
        ];
    }

    protected function shouldSuppress(Throwable $error, bool $enabled): bool
    {
        $config = Mockery::mock(ConfigInterface::class);
        $config->expects('get')->with('event_stream.consumer.suppress_recoverable_subscribe_errors', false)->andReturn($enabled);
        $config->shouldReceive('get')->with('event_stream.consumer.recoverable_subscribe_error_codes', Mockery::any())->andReturnArg(1);

        $process = (new ReflectionClass(SuppressTestProcess::class))->newInstanceWithoutConstructor();
        (new ReflectionProperty($process, 'config'))->setValue($process, $config);

        return (new ReflectionMethod($process, 'shouldSuppressRecoverableSubscribeError'))->invoke($process, $error);
    }
}

final class SuppressTestProcess extends ConsumerProcess
{
    protected function handler(): callable
    {
        return static fn () => Result::ACK;
    }
}
