from collections import deque
from dataclasses import dataclass, field
import time
from typing import Any, Callable, Optional
import uuid


@dataclass(frozen=True)
class Message:
    id: str
    payload: Any
    published_at: float


@dataclass
class Topic:
    name: str
    messages: deque[Message] = field(default_factory=deque)
    base_offset: int = 0 # how many messages have been trimmed
    subscriber_offsets: dict[str, int] = field(default_factory=dict)

    @property # message index since beginning of time
    def end_offset(self) -> int:
        """Logical offset that will be assigned to the next published message."""
        return self.base_offset + len(self.messages)


class MessageQueue:
    def __init__(self, clock: Callable[[], float] = time.time) -> None:
        self._topics: dict[str, Topic] = {}
        self._clock = clock

    def create_topic(self, topic_name: str) -> None:
        if topic_name in self._topics:
            raise ValueError(f"Topic '{topic_name}' already exists")
        self._topics[topic_name] = Topic(name=topic_name)

    def publish(self, topic_name: str, payload: Any) -> str:
        topic = self._get_topic(topic_name)
        msg = Message(
            id=str(uuid.uuid4()),
            payload=payload,
            published_at=self._clock(),
        )

        if not topic.subscriber_offsets:
            # No active subscribers will ever read this message; advance offset without storing it
            topic.base_offset += 1
        else:
            topic.messages.append(msg)

        return msg.id

    def subscribe(self, topic_name: str, consumer_id: str) -> None:
        topic = self._get_topic(topic_name)
        if consumer_id not in topic.subscriber_offsets:
            topic.subscriber_offsets[consumer_id] = topic.end_offset

    def unsubscribe(self, topic_name: str, consumer_id: str) -> None:
        topic = self._get_topic(topic_name)
        if consumer_id not in topic.subscriber_offsets:
            raise ValueError(
                f"Consumer '{consumer_id}' is not subscribed to '{topic_name}'"
            )
        del topic.subscriber_offsets[consumer_id]
        # Removing a slow/lagging subscriber may immediately free buffered messages
        self._trim(topic)

    def consume(self, topic_name: str, consumer_id: str) -> Optional[Message]:
        topic = self._get_topic(topic_name)
        if consumer_id not in topic.subscriber_offsets:
            raise ValueError(
                f"Consumer '{consumer_id}' is not subscribed to '{topic_name}'"
            )

        offset = topic.subscriber_offsets[consumer_id]
        if offset >= topic.end_offset:
            return None

        msg = topic.messages[offset - topic.base_offset]
        topic.subscriber_offsets[consumer_id] = offset + 1
        self._trim(topic)
        return msg

    def buffered_count(self, topic_name: str) -> int:
        """Number of messages currently retained in memory for a topic."""
        return len(self._get_topic(topic_name).messages)

    def _trim(self, topic: Topic) -> None:
        if not topic.subscriber_offsets:
            topic.base_offset = topic.end_offset
            topic.messages.clear()
            return

        low_watermark = min(topic.subscriber_offsets.values())
        while topic.base_offset < low_watermark:
            topic.messages.popleft()
            topic.base_offset += 1

    def _get_topic(self, topic_name: str) -> Topic:
        if topic_name not in self._topics:
            raise KeyError(f"Topic '{topic_name}' does not exist")
        return self._topics[topic_name]


if __name__ == "__main__":
    mq = MessageQueue()
    mq.create_topic("orders")

    # Published with no subscribers -> not retained in memory
    mq.publish("orders", "order_0")
    assert mq.buffered_count("orders") == 0

    mq.subscribe("orders", "analytics")
    mq.subscribe("orders", "billing")

    mq.publish("orders", "order_1")
    mq.publish("orders", "order_2")
    assert mq.buffered_count("orders") == 2

    # analytics reads both, but billing hasn't read any yet -> both stay buffered
    assert mq.consume("orders", "analytics").payload == "order_1"
    assert mq.consume("orders", "analytics").payload == "order_2"
    assert mq.buffered_count("orders") == 2

    # billing reads order_1 -> low watermark advances, order_1 is trimmed
    assert mq.consume("orders", "billing").payload == "order_1"
    assert mq.buffered_count("orders") == 1

    # billing unsubscribes before reading order_2 -> analytics already read it, so it's trimmed
    mq.unsubscribe("orders", "billing")
    assert mq.buffered_count("orders") == 0

    # Publish one more, then last subscriber leaves -> queue clears completely
    mq.publish("orders", "order_3")
    assert mq.buffered_count("orders") == 1
    mq.unsubscribe("orders", "analytics")
    assert mq.buffered_count("orders") == 0

    print("Low-watermark trimming tests passed!")