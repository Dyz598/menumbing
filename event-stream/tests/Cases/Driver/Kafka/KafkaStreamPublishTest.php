<?php

declare(strict_types=1);

namespace HyperfTest\Cases\Driver\Kafka;

use Hyperf\Contract\StdoutLoggerInterface;
use Hyperf\Kafka\Exception\TimeoutException;
use Hyperf\Kafka\Producer;
use Hyperf\Kafka\ProducerManager;
use HyperfTest\Cases\AbstractTestCase;
use InvalidArgumentException;
use longlang\phpkafka\Exception\KafkaErrorException;
use longlang\phpkafka\Protocol\ErrorCode;
use Menumbing\Contract\EventStream\IdProviderInterface;
use Menumbing\Contract\EventStream\StreamMessage;
use Menumbing\EventStream\Driver\Kafka\ConsumerFactory;
use Menumbing\EventStream\Driver\Kafka\KafkaStream;
use Mockery;
use Mockery\Matcher\MatcherInterface;
use Mockery\MockInterface;
use PHPUnit\Framework\Attributes\DataProvider;
use RuntimeException;
use Symfony\Component\Serializer\Encoder\JsonEncoder;
use Symfony\Component\Serializer\Normalizer\ObjectNormalizer;
use Symfony\Component\Serializer\Serializer;
use Throwable;

class KafkaStreamPublishTest extends AbstractTestCase
{
    protected function tearDown(): void
    {
        Mockery::close();
    }

    public function testItRetriesARoutingFailureWithTheSameRecord(): void
    {
        $this->inCoroutine(function () {
            $producer = $this->mockProducer();
            $producer->expects('send')->twice()->with('cbs-events', $this->serializedWithId('id-1'), 'id-1')->andThrow(
                new KafkaErrorException('[6] not leader', ErrorCode::NOT_LEADER_OR_FOLLOWER),
                new InvalidArgumentException('Not found brokerId 1')
            );
            $producer->expects('send')->once()->with('cbs-events', $this->serializedWithId('id-1'), 'id-1');

            $logger = Mockery::mock(StdoutLoggerInterface::class);
            $logger->expects('warning')->twice();

            $stream = $this->makeStream($producer, ['publish_retry' => 2, 'publish_retry_sleep' => 0], $logger);

            $this->assertSame('id-1', $stream->publish(new StreamMessage('cbs-events', 'x', ['a' => 1], id: 'id-1')));
        });
    }

    public function testItGivesUpAfterTheConfiguredRetries(): void
    {
        $this->inCoroutine(function () {
            $notLeader = new KafkaErrorException('[6] not leader', ErrorCode::NOT_LEADER_OR_FOLLOWER);
            $producer = $this->mockProducer();
            $producer->expects('send')->times(3)->andThrow($notLeader);

            $stream = $this->makeStream($producer, ['publish_retry' => 2, 'publish_retry_sleep' => 0]);

            $thrown = null;
            try {
                $stream->publish(new StreamMessage('cbs-events', 'x', null, id: 'id-1'));
            } catch (Throwable $e) {
                $thrown = $e;
            }

            $this->assertSame($notLeader, $thrown);
        });
    }

    #[DataProvider('uncertainOutcomes')]
    public function testItDoesNotRetryFailuresWithAnUncertainOutcome(Throwable $error): void
    {
        $this->inCoroutine(function () use ($error) {
            $producer = $this->mockProducer();
            $producer->expects('send')->once()->andThrow($error);

            $stream = $this->makeStream($producer, ['publish_retry' => 2, 'publish_retry_sleep' => 0]);

            $thrown = null;
            try {
                $stream->publish(new StreamMessage('cbs-events', 'x', null, id: 'id-1'));
            } catch (Throwable $e) {
                $thrown = $e;
            }

            $this->assertSame($error, $thrown);
        });
    }

    public static function uncertainOutcomes(): array
    {
        return [
            'timeout' => [new TimeoutException('Send timeout')],
            'request timed out' => [new KafkaErrorException('[7] timed out', ErrorCode::REQUEST_TIMED_OUT)],
            'unknown error' => [new RuntimeException('boom')],
        ];
    }

    public function testItGeneratesTheIdOnce(): void
    {
        $this->inCoroutine(function () {
            $producer = $this->mockProducer();
            $producer->expects('send')->once()->with('cbs-events', Mockery::type('string'), 'generated');
            $id = Mockery::mock(IdProviderInterface::class);
            $id->expects('newId')->once()->andReturn('generated');

            $stream = $this->makeStream($producer, [], null, $id);

            $this->assertSame('generated', $stream->publish(new StreamMessage('cbs-events', 'x', null)));
        });
    }

    protected function serializedWithId(string $id): MatcherInterface
    {
        return Mockery::on(fn (string $value) => str_contains($value, '"id":"' . $id . '"'));
    }

    protected function mockProducer(): MockInterface
    {
        return Mockery::mock(Producer::class);
    }

    protected function makeStream(
        Producer $producer,
        array $options,
        ?StdoutLoggerInterface $logger = null,
        ?IdProviderInterface $id = null,
    ): KafkaStream {
        $producerManager = Mockery::mock(ProducerManager::class);
        $producerManager->expects('getProducer')->with('event-stream')->andReturn($producer);

        return new KafkaStream($producerManager, Mockery::mock(ConsumerFactory::class), new Serializer([new ObjectNormalizer()], [new JsonEncoder()]), $id, [
            'pool'             => 'event-stream',
            'serialize_format' => 'json',
            ...$options,
        ], $logger);
    }
}
