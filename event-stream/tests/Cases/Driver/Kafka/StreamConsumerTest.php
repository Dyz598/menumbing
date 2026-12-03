<?php

declare(strict_types=1);

namespace HyperfTest\Cases\Driver\Kafka;

use HyperfTest\Cases\AbstractTestCase;
use longlang\phpkafka\Broker;
use longlang\phpkafka\Consumer\Consumer;
use longlang\phpkafka\Consumer\ConsumerConfig;
use longlang\phpkafka\Exception\ConnectionException;
use longlang\phpkafka\Exception\KafkaErrorException;
use longlang\phpkafka\Group\CoordinatorType;
use longlang\phpkafka\Group\GroupManager;
use longlang\phpkafka\Protocol\ErrorCode;
use longlang\phpkafka\Protocol\FindCoordinator\FindCoordinatorResponse;
use longlang\phpkafka\Protocol\Metadata\MetadataResponse;
use Menumbing\EventStream\Driver\Kafka\StreamConsumer;
use Mockery;
use ReflectionClass;
use ReflectionMethod;
use ReflectionProperty;
use Throwable;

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
        $config->setGroupId('cbs-events-group');

        $coordinator = new FindCoordinatorResponse();
        $broker = Mockery::mock(Broker::class);
        $broker->expects('updateBrokers')->once();
        $broker->expects('updateMetadata')->once()->with(['cbs-events'])->andReturn(new MetadataResponse());

        $groupManager = Mockery::mock(GroupManager::class);
        $groupManager->expects('findCoordinator')->once()->with('cbs-events-group', CoordinatorType::GROUP, Mockery::any(), Mockery::any())->andReturn($coordinator);

        $consumer = $this->makeConsumer($config, $broker, $groupManager);
        $this->setBrokerCache($broker, 'topicsMeta', ['stale']);
        $this->setBrokerCache($broker, 'metaUpdatedTopics', ['cbs-events']);

        $consumer->refreshMetadata();

        $this->assertSame([], $this->brokerCache($broker, 'topicsMeta'));
        $this->assertSame([], $this->brokerCache($broker, 'metaUpdatedTopics'));
        $this->assertSame($coordinator, (new ReflectionProperty(Consumer::class, 'coordinator'))->getValue($consumer));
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

    public function testRejoinAndHeartbeatRestartAreNoOpsOnceRetired(): void
    {
        $broker = Mockery::mock(Broker::class);
        $broker->expects('close')->once();
        $broker->expects('updateBrokers')->never();

        $consumer = $this->makeConsumer(new ConsumerConfig(), $broker);
        $consumer->retire();

        // No group manager or timer is wired, so reaching longlang would fail.
        $consumer->rejoin();
        (new ReflectionMethod($consumer, 'startHeartbeat'))->invoke($consumer);

        $this->assertTrue($consumer->isRetired());
    }

    public function testAConnectionFailureInTheHeartbeatIsReportedNotThrown(): void
    {
        $config = new ConsumerConfig();
        $config->setGroupId('cbs-events-group');
        $reported = [];
        $config->setExceptionCallback(function (Throwable $e) use (&$reported): void {
            $reported[] = $e;
        });

        $groupManager = Mockery::mock(GroupManager::class);
        $groupManager->expects('heartbeat')->once()->andThrow(new ConnectionException('Could not connect'));

        $consumer = $this->makeConsumer($config, Mockery::mock(Broker::class), $groupManager);

        (new ReflectionMethod($consumer, 'heartbeat'))->invoke($consumer);

        $this->assertCount(1, $reported);
    }

    public function testAKafkaErrorInTheHeartbeatStillReachesTheTimerCallback(): void
    {
        $config = new ConsumerConfig();
        $config->setGroupId('cbs-events-group');
        $config->setExceptionCallback(fn () => $this->fail('The timer callback owns Kafka errors.'));

        $groupManager = Mockery::mock(GroupManager::class);
        $groupManager->expects('heartbeat')->once()->andThrow(new KafkaErrorException('[16]', ErrorCode::NOT_COORDINATOR));

        $consumer = $this->makeConsumer($config, Mockery::mock(Broker::class), $groupManager);

        $this->expectException(KafkaErrorException::class);
        (new ReflectionMethod($consumer, 'heartbeat'))->invoke($consumer);
    }

    protected function makeConsumer(ConsumerConfig $config, Broker $broker, ?GroupManager $groupManager = null): StreamConsumer
    {
        $consumer = (new ReflectionClass(StreamConsumer::class))->newInstanceWithoutConstructor();
        (new ReflectionProperty($consumer, 'config'))->setValue($consumer, $config);
        (new ReflectionProperty($consumer, 'broker'))->setValue($consumer, $broker);
        (new ReflectionProperty($consumer, 'groupManager'))->setValue($consumer, $groupManager);
        (new ReflectionProperty(Consumer::class, 'memberId'))->setValue($consumer, 'member');
        (new ReflectionProperty(Consumer::class, 'generationId'))->setValue($consumer, 1);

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
