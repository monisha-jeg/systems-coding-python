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
    messages: list[Message] = field(default_factory=list)
    subscriber_offsets: dict[str, int] = field(default_factory=dict)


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
        topic.messages.append(msg)
        return msg.id

    def subscribe(self, topic_name: str, consumer_id: str) -> None:
        topic = self._get_topic(topic_name)
        if consumer_id not in topic.subscriber_offsets:
            # Start at the current end of the topic (only future messages)
            topic.subscriber_offsets[consumer_id] = len(topic.messages)

    def consume(self, topic_name: str, consumer_id: str) -> Optional[Message]:
        topic = self._get_topic(topic_name)
        if consumer_id not in topic.subscriber_offsets:
            raise ValueError(
                f"Consumer '{consumer_id}' is not subscribed to '{topic_name}'"
            )

        offset = topic.subscriber_offsets[consumer_id]
        if offset >= len(topic.messages):
            return None

        msg = topic.messages[offset]
        topic.subscriber_offsets[consumer_id] = offset + 1
        return msg

    def _get_topic(self, topic_name: str) -> Topic:
        if topic_name not in self._topics:
            raise KeyError(f"Topic '{topic_name}' does not exist")
        return self._topics[topic_name]


if __name__ == "__main__":
    mq = MessageQueue()
    mq.create_topic("orders")

    # Published before any subscribers exist (not received by later subscribers)
    mq.publish("orders", "order_0")

    mq.subscribe("orders", "analytics")
    mq.subscribe("orders", "billing")

    mq.publish("orders", "order_1")
    mq.publish("orders", "order_2")

    assert mq.consume("orders", "analytics").payload == "order_1"
    assert mq.consume("orders", "analytics").payload == "order_2"
    assert mq.consume("orders", "analytics") is None

    # Independent fan-out for billing
    assert mq.consume("orders", "billing").payload == "order_1"
    assert mq.consume("orders", "billing").payload == "order_2"
    print("Baseline tests passed!")