<?php

declare(strict_types=1);

namespace HyperfTest\Cases\Driver\Kafka;

use Hyperf\Kafka\Producer;
use Hyperf\Kafka\ProducerManager;
use HyperfTest\Cases\AbstractTestCase;
use longlang\phpkafka\Consumer\ConsumeMessage;
use longlang\phpkafka\Consumer\Consumer;
use Menumbing\Contract\EventStream\IdProviderInterface;
use Menumbing\EventStream\Driver\Kafka\ConsumerFactory;
use Menumbing\EventStream\Driver\Kafka\KafkaStream;
use Menumbing\EventStream\Driver\Kafka\StreamConsumer;
use Mockery;
use ReflectionProperty;
use Symfony\Component\Serializer\Encoder\JsonEncoder;
use Symfony\Component\Serializer\Normalizer\ObjectNormalizer;
use Symfony\Component\Serializer\Serializer;
use Throwable;

class KafkaStreamSubscribeTest extends AbstractTestCase
{
    protected function tearDown(): void
    {
        Mockery::close();
    }

    public function testItDrainsABufferedBatchFromASubclassedConsumer(): void
    {
        $this->inCoroutine(function () {
            $consumer = Mockery::mock(StreamConsumer::class);
            $payload = json_encode(['stream' => 'cbs-events', 'type' => 'x', 'data' => ['n' => 1]]);
            $consumer->expects('consume')->times(3)->andReturn(
                new ConsumeMessage($consumer, 'cbs-events', 0, 'id-1', $payload, []),
                new ConsumeMessage($consumer, 'cbs-events', 0, 'id-2', $payload, []),
                null
            );
            $consumer->expects('ack')->never();

            // The driver drains while longlang's private buffer is non-empty.
            (new ReflectionProperty(Consumer::class, 'messages'))->setValue($consumer, ['buffered']);

            $factory = Mockery::mock(ConsumerFactory::class);
            $factory->expects('get')->once()->andReturn($consumer);
            $factory->expects('release')->never();

            $producerManager = Mockery::mock(ProducerManager::class);
            $producerManager->expects('getProducer')->andReturn(Mockery::mock(Producer::class));

            $stream = new KafkaStream($producerManager, $factory, new Serializer([new ObjectNormalizer()], [new JsonEncoder()]), Mockery::mock(IdProviderInterface::class), [
                'pool'               => 'event-stream',
                'serialize_format'   => 'json',
                'deserialize_format' => 'json',
            ]);

            $ids = [];
            try {
                foreach ($stream->subscribe('chaos', 'loan-backend', ['cbs-events']) as $message) {
                    $ids[] = $message->id;
                }
            } catch (Throwable $e) {
                $this->fail('subscribe() threw ' . get_class($e) . ': ' . $e->getMessage());
            }

            $this->assertSame(['id-1', 'id-2'], $ids);
        });
    }
}
