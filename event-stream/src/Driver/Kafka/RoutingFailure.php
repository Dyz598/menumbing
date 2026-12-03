<?php

declare(strict_types=1);

namespace Menumbing\EventStream\Driver\Kafka;

use InvalidArgumentException;
use longlang\phpkafka\Exception\KafkaErrorException;
use longlang\phpkafka\Protocol\ErrorCode;
use Throwable;

/**
 * Failures that mean the client's cached routing is stale: a leader moved or the broker list changed.
 */
final class RoutingFailure
{
    /**
     * Broker rejections that guarantee the request was not applied.
     */
    private const REJECTED_CODES = [
        ErrorCode::NOT_LEADER_OR_FOLLOWER,
        ErrorCode::UNKNOWN_TOPIC_OR_PARTITION,
        ErrorCode::LEADER_NOT_AVAILABLE,
        ErrorCode::REPLICA_NOT_AVAILABLE,
    ];

    public static function is(Throwable $error): bool
    {
        if ($error instanceof KafkaErrorException) {
            return in_array($error->getCode(), self::REJECTED_CODES, true);
        }

        // Thrown by longlang\phpkafka\Broker::getClientByBrokerId() before any request is sent.
        return $error instanceof InvalidArgumentException
            && preg_match('/^Not found brokerId -?\d+$/', $error->getMessage()) === 1;
    }
}
