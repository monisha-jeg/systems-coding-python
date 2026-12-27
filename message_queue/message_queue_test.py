import unittest

from message_queue.message_queue import MessageQueue
from message_queue.message_queue_with_reliability import ReliableMessageQueue
from message_queue.message_queue_with_trimming import (
    MessageQueue as TrimmingMessageQueue,
)


class FakeClock:
    def __init__(self, start=0.0):
        self.now = start

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += seconds


class MessageQueueTest(unittest.TestCase):
    def test_subscribers_receive_independent_fanout_from_their_subscription_offset(self):
        queue = MessageQueue(clock=lambda: 123.0)
        queue.create_topic("orders")
        queue.publish("orders", "before subscription")
        queue.subscribe("orders", "analytics")
        queue.subscribe("orders", "billing")

        message_id = queue.publish("orders", "order 1")
        queue.publish("orders", "order 2")

        analytics_message = queue.consume("orders", "analytics")
        billing_message = queue.consume("orders", "billing")

        self.assertEqual(analytics_message.id, message_id)
        self.assertEqual(analytics_message.payload, "order 1")
        self.assertEqual(analytics_message.published_at, 123.0)
        self.assertEqual(billing_message.payload, "order 1")
        self.assertEqual(queue.consume("orders", "analytics").payload, "order 2")
        self.assertEqual(queue.consume("orders", "billing").payload, "order 2")
        self.assertIsNone(queue.consume("orders", "analytics"))

    def test_topic_and_subscription_errors_are_rejected(self):
        queue = MessageQueue()
        queue.create_topic("orders")

        with self.assertRaises(ValueError):
            queue.create_topic("orders")
        with self.assertRaises(KeyError):
            queue.publish("missing", "payload")
        with self.assertRaises(ValueError):
            queue.consume("orders", "unknown consumer")


class TrimmingMessageQueueTest(unittest.TestCase):
    def test_messages_without_subscribers_are_not_retained(self):
        queue = TrimmingMessageQueue()
        queue.create_topic("orders")

        queue.publish("orders", "discarded")

        self.assertEqual(queue.buffered_count("orders"), 0)
        queue.subscribe("orders", "billing")
        queue.publish("orders", "retained")
        self.assertEqual(queue.consume("orders", "billing").payload, "retained")

    def test_low_watermark_trims_only_messages_read_by_every_subscriber(self):
        queue = TrimmingMessageQueue()
        queue.create_topic("orders")
        queue.subscribe("orders", "analytics")
        queue.subscribe("orders", "billing")
        queue.publish("orders", "order 1")
        queue.publish("orders", "order 2")

        queue.consume("orders", "analytics")
        queue.consume("orders", "analytics")
        self.assertEqual(queue.buffered_count("orders"), 2)

        queue.consume("orders", "billing")
        self.assertEqual(queue.buffered_count("orders"), 1)
        queue.unsubscribe("orders", "billing")
        self.assertEqual(queue.buffered_count("orders"), 0)

    def test_unsubscribing_the_last_consumer_clears_the_topic(self):
        queue = TrimmingMessageQueue()
        queue.create_topic("orders")
        queue.subscribe("orders", "billing")
        queue.publish("orders", "order 1")

        queue.unsubscribe("orders", "billing")

        self.assertEqual(queue.buffered_count("orders"), 0)
        with self.assertRaises(ValueError):
            queue.unsubscribe("orders", "billing")


class ReliableMessageQueueTest(unittest.TestCase):
    def test_ack_removes_an_in_flight_message(self):
        clock = FakeClock()
        queue = ReliableMessageQueue(clock=clock)
        queue.create_topic("orders")
        queue.subscribe("orders", "billing")
        message_id = queue.publish("orders", "order 1")

        message = queue.consume("orders", "billing")
        self.assertEqual(message.id, message_id)
        self.assertTrue(queue.ack("orders", "billing", message_id))
        self.assertFalse(queue.ack("orders", "billing", message_id))
        self.assertIsNone(queue.consume("orders", "billing"))

    def test_expiration_redelivers_then_nack_moves_message_to_dlq(self):
        clock = FakeClock()
        queue = ReliableMessageQueue(
            default_visibility_timeout=10.0,
            default_max_retries=1,
            clock=clock,
        )
        queue.create_topic("orders")
        queue.subscribe("orders", "billing")
        message_id = queue.publish("orders", "order 1")

        first_attempt = queue.consume("orders", "billing")
        clock.advance(10.0)
        self.assertFalse(queue.ack("orders", "billing", message_id))

        second_attempt = queue.consume("orders", "billing")
        self.assertEqual(second_attempt.id, message_id)
        clock.advance(5.0)
        self.assertTrue(queue.nack("orders", "billing", message_id))
        clock.advance(5.0)
        self.assertIsNone(queue.consume("orders", "billing"))

        dlq = queue.get_dlq("orders")
        self.assertEqual(len(dlq), 1)
        self.assertEqual(dlq[0].message.id, message_id)
        self.assertEqual(dlq[0].consumer_id, "billing")
        self.assertEqual(dlq[0].attempts, 2)

    def test_invalid_queue_configuration_is_rejected(self):
        with self.assertRaises(ValueError):
            ReliableMessageQueue(default_visibility_timeout=0)
        with self.assertRaises(ValueError):
            ReliableMessageQueue(default_max_retries=-1)

        queue = ReliableMessageQueue()
        with self.assertRaises(ValueError):
            queue.create_topic("orders", visibility_timeout=0)
        with self.assertRaises(ValueError):
            queue.create_topic("orders", max_retries=-1)


if __name__ == "__main__":
    unittest.main()
