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
class DeliveryRecord:
    message: Message
    attempts: int
    expires_at: float


@dataclass(frozen=True)
class DeadLetterRecord:
    message: Message
    consumer_id: str
    attempts: int
    failed_at: float


@dataclass
class SubscriptionState:
    next_offset: int
    # failed messages to retry
    ready_queue: deque[DeliveryRecord] = field(default_factory=deque)
    # unacked messages
    in_flight: dict[str, DeliveryRecord] = field(default_factory=dict)


@dataclass
class Topic:
    name: str
    visibility_timeout: float
    max_retries: int
    messages: list[Message] = field(default_factory=list)
    subscriptions: dict[str, SubscriptionState] = field(default_factory=dict)
    dlq: list[DeadLetterRecord] = field(default_factory=list)


class ReliableMessageQueue:
    def __init__(
        self,
        default_visibility_timeout: float = 30.0,
        default_max_retries: int = 3,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if default_visibility_timeout <= 0:
            raise ValueError("visibility_timeout must be positive")
        if default_max_retries < 0:
            raise ValueError("max_retries must be non-negative")

        self._default_visibility_timeout = default_visibility_timeout
        self._default_max_retries = default_max_retries
        self._clock = clock
        self._topics: dict[str, Topic] = {}

    def create_topic(
        self,
        topic_name: str,
        visibility_timeout: Optional[float] = None,
        max_retries: Optional[int] = None,
    ) -> None:
        if topic_name in self._topics:
            raise ValueError(f"Topic '{topic_name}' already exists")

        vt = (
            self._default_visibility_timeout
            if visibility_timeout is None
            else visibility_timeout
        )
        mr = self._default_max_retries if max_retries is None else max_retries

        if vt <= 0:
            raise ValueError("visibility_timeout must be positive")
        if mr < 0:
            raise ValueError("max_retries must be non-negative")

        self._topics[topic_name] = Topic(
            name=topic_name,
            visibility_timeout=vt,
            max_retries=mr,
        )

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
        if consumer_id not in topic.subscriptions:
            topic.subscriptions[consumer_id] = SubscriptionState(
                next_offset=len(topic.messages)
            )

    def consume(self, topic_name: str, consumer_id: str) -> Optional[Message]:
        topic, sub = self._get_subscription(topic_name, consumer_id)
        now = self._clock()
        self._process_expired(topic, consumer_id, sub, now)

        # Prioritize redeliveries over brand-new messages to avoid starvation
        if sub.ready_queue:
            record = sub.ready_queue.popleft()
            record.attempts += 1
            record.expires_at = now + topic.visibility_timeout
        elif sub.next_offset < len(topic.messages):
            msg = topic.messages[sub.next_offset]
            sub.next_offset += 1
            record = DeliveryRecord(
                message=msg,
                attempts=1,
                expires_at=now + topic.visibility_timeout,
            )
        else:
            return None

        sub.in_flight[record.message.id] = record
        return record.message

    def ack(self, topic_name: str, consumer_id: str, message_id: str) -> bool:
        """Confirm processing of an in-flight message. Returns False if unknown or expired."""
        topic, sub = self._get_subscription(topic_name, consumer_id)
        now = self._clock()
        self._process_expired(topic, consumer_id, sub, now)

        if message_id not in sub.in_flight:
            return False

        del sub.in_flight[message_id]
        return True

    def nack(self, topic_name: str, consumer_id: str, message_id: str) -> bool:
        """Explicitly fail an in-flight message immediately (retry or send to DLQ)."""
        topic, sub = self._get_subscription(topic_name, consumer_id)
        now = self._clock()
        self._process_expired(topic, consumer_id, sub, now)

        record = sub.in_flight.pop(message_id, None)
        if record is None:
            return False

        self._handle_failure(topic, consumer_id, sub, record, now)
        return True

    def get_dlq(
        self, topic_name: str, consumer_id: Optional[str] = None
    ) -> list[DeadLetterRecord]:
        """Inspect dead-lettered messages for a topic (optionally filtered by consumer)."""
        topic = self._get_topic(topic_name)
        now = self._clock()

        # Ensure any newly expired messages are swept into the DLQ before returning
        for cid, sub in topic.subscriptions.items():
            if consumer_id is None or cid == consumer_id:
                self._process_expired(topic, cid, sub, now)

        if consumer_id is None:
            return list(topic.dlq)
        return [entry for entry in topic.dlq if entry.consumer_id == consumer_id]

    def _process_expired(
        self,
        topic: Topic,
        consumer_id: str,
        sub: SubscriptionState,
        now: float,
    ) -> None:
        expired_ids = [
            msg_id
            for msg_id, record in sub.in_flight.items()
            if now >= record.expires_at
        ]
        for msg_id in expired_ids:
            record = sub.in_flight.pop(msg_id)
            self._handle_failure(topic, consumer_id, sub, record, now)

    def _handle_failure(
        self,
        topic: Topic,
        consumer_id: str,
        sub: SubscriptionState,
        record: DeliveryRecord,
        now: float,
    ) -> None:
        # Total allowed deliveries = 1 initial attempt + max_retries redeliveries
        if record.attempts > topic.max_retries:
            topic.dlq.append(
                DeadLetterRecord(
                    message=record.message,
                    consumer_id=consumer_id,
                    attempts=record.attempts,
                    failed_at=now,
                )
            )
        else:
            sub.ready_queue.append(record)

    def _get_topic(self, topic_name: str) -> Topic:
        if topic_name not in self._topics:
            raise KeyError(f"Topic '{topic_name}' does not exist")
        return self._topics[topic_name]

    def _get_subscription(
        self, topic_name: str, consumer_id: str
    ) -> tuple[Topic, SubscriptionState]:
        topic = self._get_topic(topic_name)
        if consumer_id not in topic.subscriptions:
            raise ValueError(
                f"Consumer '{consumer_id}' is not subscribed to '{topic_name}'"
            )
        return topic, topic.subscriptions[consumer_id]


# --- Deterministic Tests using a Fake Clock ---

class FakeClock:
    def __init__(self, start: float = 0.0) -> None:
        self.now = start

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


if __name__ == "__main__":
    clock = FakeClock()
    mq = ReliableMessageQueue(
        default_visibility_timeout=10.0,
        default_max_retries=2,  # 1 initial + 2 retries = 3 total attempts
        clock=clock,
    )
    mq.create_topic("orders")
    mq.subscribe("orders", "billing")
    mq.subscribe("orders", "analytics")

    msg_id = mq.publish("orders", "order_1")

    # 1. Happy path: analytics consumes and acks before timeout
    m = mq.consume("orders", "analytics")
    assert m is not None and m.id == msg_id
    assert mq.consume("orders", "analytics") is None  # Still in-flight
    clock.advance(5.0)
    assert mq.ack("orders", "analytics", m.id) is True
    assert mq.ack("orders", "analytics", m.id) is False  # Duplicate ack rejected

    # 2. Timeout + redelivery + DLQ path for billing
    # Attempt 1 (t=5 -> expires at t=15)
    m1 = mq.consume("orders", "billing")
    assert m1 is not None and m1.id == msg_id

    # Timeout expires at t=15; late ack at t=16 is rejected
    clock.advance(11.0)  # now = 16
    assert mq.ack("orders", "billing", m1.id) is False

    # Attempt 2 / Retry 1 (t=16 -> expires at t=26)
    m2 = mq.consume("orders", "billing")
    assert m2 is not None and m2.id == msg_id

    # Explicit nack triggers immediate retry without waiting for timeout
    assert mq.nack("orders", "billing", m2.id) is True

    # Attempt 3 / Retry 2 (t=16 -> expires at t=26)
    m3 = mq.consume("orders", "billing")
    assert m3 is not None and m3.id == msg_id

    # Final attempt times out -> routed to DLQ
    clock.advance(10.0)  # now = 26
    assert mq.consume("orders", "billing") is None

    dlq_entries = mq.get_dlq("orders")
    assert len(dlq_entries) == 1
    assert dlq_entries[0].message.id == msg_id
    assert dlq_entries[0].consumer_id == "billing"
    assert dlq_entries[0].attempts == 3
    assert dlq_entries[0].failed_at == 26.0

    # analytics' DLQ remains empty
    assert mq.get_dlq("orders", consumer_id="analytics") == []

    print("Add-On 1 + DLQ tests passed!")