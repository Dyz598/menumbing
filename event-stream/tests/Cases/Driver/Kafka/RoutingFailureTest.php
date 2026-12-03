<?php

declare(strict_types=1);

namespace HyperfTest\Cases\Driver\Kafka;

use HyperfTest\Cases\AbstractTestCase;
use InvalidArgumentException;
use longlang\phpkafka\Exception\KafkaErrorException;
use longlang\phpkafka\Protocol\ErrorCode;
use Menumbing\EventStream\Driver\Kafka\RoutingFailure;
use PHPUnit\Framework\Attributes\DataProvider;
use RuntimeException;
use Throwable;

class RoutingFailureTest extends AbstractTestCase
{
    #[DataProvider('routingFailures')]
    public function testItRecognizesStaleRouting(Throwable $error): void
    {
        $this->assertTrue(RoutingFailure::is($error));
    }

    #[DataProvider('otherFailures')]
    public function testItIgnoresOtherFailures(Throwable $error): void
    {
        $this->assertFalse(RoutingFailure::is($error));
    }

    public static function routingFailures(): array
    {
        return [
            'not leader' => [new KafkaErrorException('[6] not leader', ErrorCode::NOT_LEADER_OR_FOLLOWER)],
            'unknown topic' => [new KafkaErrorException('[3] unknown', ErrorCode::UNKNOWN_TOPIC_OR_PARTITION)],
            'leader not available' => [new KafkaErrorException('[5] no leader', ErrorCode::LEADER_NOT_AVAILABLE)],
            'replica not available' => [new KafkaErrorException('[9] no replica', ErrorCode::REPLICA_NOT_AVAILABLE)],
            'broker missing from cached list' => [new InvalidArgumentException('Not found brokerId 1')],
            'negative broker id' => [new InvalidArgumentException('Not found brokerId -1')],
        ];
    }

    public static function otherFailures(): array
    {
        return [
            'request timed out' => [new KafkaErrorException('[7] timeout', ErrorCode::REQUEST_TIMED_OUT)],
            'written to too few replicas' => [new KafkaErrorException('[20] written', ErrorCode::NOT_ENOUGH_REPLICAS_AFTER_APPEND)],
            'auth failed' => [new KafkaErrorException('[58] sasl', ErrorCode::SASL_AUTHENTICATION_FAILED)],
            'unrelated invalid argument' => [new InvalidArgumentException('Invalid bootstrapServer')],
            'plain runtime error' => [new RuntimeException('boom')],
        ];
    }
}
