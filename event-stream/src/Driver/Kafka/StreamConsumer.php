<?php

declare(strict_types=1);

namespace Menumbing\EventStream\Driver\Kafka;

use longlang\phpkafka\Broker;
use longlang\phpkafka\Consumer\Consumer;
use longlang\phpkafka\Exception\KafkaErrorException;
use longlang\phpkafka\Group\CoordinatorType;
use ReflectionProperty;
use Throwable;

/**
 * Consumer that re-reads cluster metadata before every rejoin, so fetches follow the current leader.
 */
class StreamConsumer extends Consumer
{
    private bool $joined = false;

    private bool $retired = false;

    public function rejoin(): void
    {
        if ($this->retired) {
            return;
        }

        // The first join runs inside the parent constructor on metadata fetched a moment ago.
        if ($this->joined) {
            // Stop the heartbeat first: it shares the broker connections the refresh uses.
            $this->stopHeartbeat();
            $this->refreshMetadata();
        }
        $this->joined = true;

        parent::rejoin();
    }

    /**
     * Re-discover brokers, topic leaders and the group coordinator; the parent rejoin
     * then rebuilds fetch routes and offset managers against them.
     */
    public function refreshMetadata(): void
    {
        $this->broker->updateBrokers();

        // Both calls append to the topic cache and lookups take the first match, so it is cleared in between.
        (new ReflectionProperty(Broker::class, 'topicsMeta'))->setValue($this->broker, []);
        (new ReflectionProperty(Broker::class, 'metaUpdatedTopics'))->setValue($this->broker, []);

        $this->broker->updateMetadata($this->config->getTopic());

        // findCoordinator() also replaces the group manager's copy; this one is private to the parent.
        (new ReflectionProperty(Consumer::class, 'coordinator'))->setValue(
            $this,
            $this->groupManager->findCoordinator(
                $this->config->getGroupId(),
                CoordinatorType::GROUP,
                $this->config->getGroupRetry(),
                $this->config->getGroupRetrySleep()
            )
        );
    }

    /**
     * Release the heartbeat timer and sockets without leaving the group, so a replacement
     * rejoins immediately under the same static membership.
     */
    public function retire(): void
    {
        if ($this->retired) {
            return;
        }
        $this->retired = true;
        $this->stopHeartbeat();
        $this->broker->close();
    }

    public function isRetired(): bool
    {
        return $this->retired;
    }

    protected function startHeartbeat(): void
    {
        // The timer keeps a retired instance alive.
        if (! $this->retired) {
            parent::startHeartbeat();
        }
    }

    protected function heartbeat(): void
    {
        if ($this->retired) {
            return;
        }
        try {
            parent::heartbeat();
        } catch (Throwable $e) {
            // A heartbeat already in flight when retire() closed the sockets must not surface.
            if ($this->retired) {
                return;
            }

            // Connection failures are reported here; KafkaErrorException is left to the timer callback.
            if ($e instanceof KafkaErrorException) {
                throw $e;
            }

            if ($callback = $this->config->getExceptionCallback()) {
                $callback($e);
            }
        }
    }
}
