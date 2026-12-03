<?php

declare(strict_types=1);

namespace HyperfTest\Cases\Driver\Kafka;

use Hyperf\Kafka\Producer;
use Hyperf\Kafka\ProducerManager;
use HyperfTest\Cases\AbstractTestCase;
use InvalidArgumentException;
use longlang\phpkafka\Consumer\ConsumeMessage;
use Menumbing\Contract\EventStream\IdProviderInterface;
use Menumbing\EventStream\Driver\Kafka\ConsumerFactory;
use Menumbing\EventStream\Driver\Kafka\KafkaStream;
use Menumbing\EventStream\Driver\Kafka\StreamConsumer;
use Mockery;
use ReflectionProperty;
use Symfony\Component\Serializer\Serializer;

class KafkaStreamAckTest extends AbstractTestCase
{
    protected function tearDown(): void
    {
        Mockery::close();
    }

    public function testItDoesNotBuildAConsumerWhenNothingIsPending(): void
    {
        $factory = Mockery::mock(ConsumerFactory::class);
        $factory->expects('get')->never();
        $factory->expects('release')->never();

        $this->assertFalse($this->makeStream($factory)->ack('loan-backend', 'cbs-events', ['missing']));
    }

    public function testItRetiresTheConsumerWhenTheCommitFailsAndKeepsTheHandle(): void
    {
        $message = new ConsumeMessage(Mockery::mock(StreamConsumer::class), 'cbs-events', 0, 'id-1', '{}', []);
        $options = ['pool' => 'event-stream', 'group_id' => 'loan-backend-cbs-events', 'topic' => ['cbs-events']];

        $consumer = Mockery::mock(StreamConsumer::class);
        $consumer->expects('ack')->once()->with($message)->andThrow(new InvalidArgumentException('Not found brokerId 1'));

        $factory = Mockery::mock(ConsumerFactory::class);
        $factory->expects('get')->once()->with('event-stream', $options)->andReturn($consumer);
        $factory->expects('release')->once()->with('event-stream', $options);

        $stream = $this->makeStream($factory);
        $this->setPending($stream, ['cbs-events.id-1' => $message]);

        try {
            $stream->ack('loan-backend', 'cbs-events', ['id-1']);
            $this->fail('Expected the commit failure to propagate.');
        } catch (InvalidArgumentException) {
            $this->assertSame(['cbs-events.id-1'], array_keys($this->pending($stream)));
        }
    }

    public function testItAcknowledgesPendingMessages(): void
    {
        $message = new ConsumeMessage(Mockery::mock(StreamConsumer::class), 'cbs-events', 0, 'id-1', '{}', []);
        $consumer = Mockery::mock(StreamConsumer::class);
        $consumer->expects('ack')->once()->with($message);

        $factory = Mockery::mock(ConsumerFactory::class);
        $factory->expects('get')->once()->andReturn($consumer);
        $factory->expects('release')->never();

        $stream = $this->makeStream($factory);
        $this->setPending($stream, ['cbs-events.id-1' => $message]);

        $this->assertTrue($stream->ack('loan-backend', 'cbs-events', ['id-1']));
        $this->assertSame([], $this->pending($stream));
    }

    protected function makeStream(ConsumerFactory $factory): KafkaStream
    {
        $producerManager = Mockery::mock(ProducerManager::class);
        $producerManager->expects('getProducer')->andReturn(Mockery::mock(Producer::class));

        return new KafkaStream(
            $producerManager,
            $factory,
            Mockery::mock(Serializer::class),
            Mockery::mock(IdProviderInterface::class),
            ['pool' => 'event-stream']
        );
    }

    protected function setPending(KafkaStream $stream, array $pending): void
    {
        (new ReflectionProperty($stream, 'pendingMessages'))->setValue($stream, $pending);
    }

    protected function pending(KafkaStream $stream): array
    {
        return (new ReflectionProperty($stream, 'pendingMessages'))->getValue($stream);
    }
}
