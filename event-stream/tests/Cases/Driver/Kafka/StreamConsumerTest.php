<?php

declare(strict_types=1);

namespace HyperfTest\Cases\Driver\Kafka;

use HyperfTest\Cases\AbstractTestCase;
use longlang\phpkafka\Broker;
use longlang\phpkafka\Consumer\ConsumerConfig;
use longlang\phpkafka\Protocol\Metadata\MetadataResponse;
use Menumbing\EventStream\Driver\Kafka\StreamConsumer;
use Mockery;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;

class StreamConsumerTest extends AbstractTestCase
{
    protected function tearDown(): void
    {
        Mockery::close();
    }

    public function testRefreshMetadataRediscoversBrokersAndReplacesTheStaleCache(): void
    {
        $config = new ConsumerConfig();
        $config->setTopic(['cbs-events']);

        $broker = Mockery::mock(Broker::class);
        $broker->expects('updateBrokers')->once();
        $broker->expects('updateMetadata')->once()->with(['cbs-events'])->andReturn(new MetadataResponse());

        $consumer = $this->makeConsumer($config, $broker);
        $this->setBrokerCache($broker, 'topicsMeta', ['stale']);
        $this->setBrokerCache($broker, 'metaUpdatedTopics', ['cbs-events']);

        $consumer->refreshMetadata();

        $this->assertSame([], $this->brokerCache($broker, 'topicsMeta'));
        $this->assertSame([], $this->brokerCache($broker, 'metaUpdatedTopics'));
    }

    public function testRetireClosesSocketsOnceWithoutLeavingTheGroup(): void
    {
        $broker = Mockery::mock(Broker::class);
        $broker->expects('close')->once();

        $consumer = $this->makeConsumer(new ConsumerConfig(), $broker);
        $this->assertFalse($consumer->isRetired());

        $consumer->retire();
        $consumer->retire();

        $this->assertTrue($consumer->isRetired());
    }

    public function testHeartbeatIsSkippedOnceRetired(): void
    {
        $broker = Mockery::mock(Broker::class);
        $broker->expects('close')->once();

        $consumer = $this->makeConsumer(new ConsumerConfig(), $broker);
        $consumer->retire();

        // No group manager is wired, so reaching longlang's heartbeat would fail.
        (new ReflectionMethod($consumer, 'heartbeat'))->invoke($consumer);

        $this->assertTrue($consumer->isRetired());
    }

    protected function makeConsumer(ConsumerConfig $config, Broker $broker): StreamConsumer
    {
        $consumer = (new ReflectionClass(StreamConsumer::class))->newInstanceWithoutConstructor();
        (new ReflectionProperty($consumer, 'config'))->setValue($consumer, $config);
        (new ReflectionProperty($consumer, 'broker'))->setValue($consumer, $broker);

        return $consumer;
    }

    protected function setBrokerCache(Broker $broker, string $property, mixed $value): void
    {
        (new ReflectionProperty($broker, $property))->setValue($broker, $value);
    }

    protected function brokerCache(Broker $broker, string $property): mixed
    {
        return (new ReflectionProperty($broker, $property))->getValue($broker);
    }
}
