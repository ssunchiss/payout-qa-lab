from collections import deque


class MemoryBroker:
    """A FIFO test double. An event stays queued until the consumer returns."""

    def __init__(self):
        self.messages = deque()

    def publish(self, payload):
        self.messages.append(payload)

    def deliver_one(self, consumer):
        if not self.messages:
            return False
        consumer(self.messages[0])
        self.messages.popleft()
        return True


def publish_one(store, broker):
    pending = store.next_event()
    if pending is None:
        return False
    broker.publish(pending["payload"])
    store.mark_published(pending["event_id"])
    return True
