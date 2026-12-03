<?php

declare(strict_types=1);

namespace HyperfTest\Cases\Driver\Kafka;

use Hyperf\Contract\ConfigInterface;
use HyperfTest\Cases\AbstractTestCase;
use Menumbing\EventStream\Driver\Kafka\ConsumerFactory;
use Menumbing\EventStream\Driver\Kafka\StreamConsumer;
use Mockery;
use ReflectionProperty;

class ConsumerFactoryTest extends AbstractTestCase
{
    protected function tearDown(): void
    {
        Mockery::close();
    }

    public function testReleaseRetiresTheCachedConsumer(): void
    {
        $factory = new ConsumerFactory(Mockery::mock(ConfigInterface::class));
        $consumer = Mockery::mock(StreamConsumer::class);
        $consumer->expects('retire')->once();

        $this->setCached($factory, ['event-stream:cbs-events:pod' => $consumer]);

        $factory->release('event-stream', ['topic' => ['cbs-events'], 'consumer_name' => 'pod']);

        $this->assertSame([], $this->cached($factory));
    }

    public function testReleaseIsHarmlessWithoutACachedConsumer(): void
    {
        $factory = new ConsumerFactory(Mockery::mock(ConfigInterface::class));

        $factory->release('event-stream', ['topic' => ['cbs-events']]);

        $this->assertSame([], $this->cached($factory));
    }

    protected function setCached(ConsumerFactory $factory, array $consumers): void
    {
        (new ReflectionProperty($factory, 'consumers'))->setValue($factory, $consumers);
    }

    protected function cached(ConsumerFactory $factory): array
    {
        return (new ReflectionProperty($factory, 'consumers'))->getValue($factory);
    }
}
