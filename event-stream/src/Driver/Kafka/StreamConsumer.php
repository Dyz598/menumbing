<?php

declare(strict_types=1);

namespace Menumbing\EventStream\Driver\Kafka;

use longlang\phpkafka\Broker;
use longlang\phpkafka\Consumer\Consumer;
use ReflectionProperty;
use Throwable;

/**
 * longlang's consumer never refreshes its routing after construction: rejoin() rebuilds
 * fetch routes from the metadata cached at start-up, so a leader change loops forever.
 */
class StreamConsumer extends Consumer
{
    private bool $joined = false;

    private bool $retired = false;

    public function rejoin(): void
    {
        // The first join runs inside the parent constructor on metadata fetched a moment ago.
        if ($this->joined) {
            $this->stopHeartbeat();
            $this->refreshMetadata();
        }
        $this->joined = true;

        parent::rejoin();
    }

    /**
     * Re-discover brokers and topic leaders; the parent rejoin then rebuilds fetch routes.
     */
    public function refreshMetadata(): void
    {
        $this->broker->updateBrokers();

        // Broker::updateMetadata() appends instead of replacing and every lookup takes the
        // first match, so stale entries must be cleared before fetching again.
        (new ReflectionProperty(Broker::class, 'topicsMeta'))->setValue($this->broker, []);
        (new ReflectionProperty(Broker::class, 'metaUpdatedTopics'))->setValue($this->broker, []);

        $this->broker->updateMetadata($this->config->getTopic());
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
            throw $e;
        }
    }
}
