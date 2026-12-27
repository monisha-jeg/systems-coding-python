import unittest
import threading
from unittest.mock import patch

from rate_limiter.basic_rate_limiters import (
    FixedWindowRateLimiter,
    LeakyBucketRateLimiter,
    SlidingLogRateLimiter,
    SlidingWindowCounterRateLimiter,
    TokenBucketRateLimiter,
)


class ConcurrentList(list):
    def __init__(self):
        super().__init__()
        self.barrier = threading.Barrier(2)

    def __len__(self):
        self.barrier.wait(timeout=1)
        return 0

    def __getitem__(self, key):
        if isinstance(key, slice):
            return self
        return super().__getitem__(key)


def run_concurrently(target):
    threads = [threading.Thread(target=target) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=2)


class ConcurrencyTracker:
    def __init__(self):
        self.active = 0
        self.max_active = 0
        self.lock = threading.Lock()
        self.first_entered = threading.Event()
        self.second_entered = threading.Event()

    def enter(self):
        with self.lock:
            self.active += 1
            self.max_active = max(self.max_active, self.active)
            active = self.active

        if active == 1:
            self.first_entered.set()
            self.second_entered.wait(timeout=0.1)
        elif active == 2:
            self.second_entered.set()

    def exit(self):
        with self.lock:
            self.active -= 1


class ConcurrentComparisonInt(int):
    def __new__(cls, value, tracker):
        instance = super().__new__(cls, value)
        instance.tracker = tracker
        return instance

    def __le__(self, other):
        self.tracker.enter()
        try:
            return super().__le__(other)
        finally:
            self.tracker.exit()

    def __lt__(self, other):
        self.tracker.enter()
        try:
            return super().__lt__(other)
        finally:
            self.tracker.exit()

    def __sub__(self, other):
        return self


class ConcurrentComparisonValue:
    def __init__(self, value, tracker):
        self.value = value
        self.tracker = tracker

    def __sub__(self, other):
        return self

    def __gt__(self, other):
        return self.value > other

    def __lt__(self, other):
        self.tracker.enter()
        try:
            return self.value < other
        finally:
            self.tracker.exit()

    def __add__(self, other):
        self.tracker.enter()
        try:
            return self.value + other
        finally:
            self.tracker.exit()


class TokenBucketRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_refills_and_deducts_tokens(self, _):
        limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=2)
        limiter.tokens_left = 0

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=102):
            accepted = limiter.accept(3)
        self.assertTrue(accepted)
        self.assertEqual(limiter.tokens_left, 1)

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=104):
            accepted = limiter.accept(2)
        self.assertTrue(accepted)
        self.assertEqual(limiter.tokens_left, 3)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_does_not_deduct_when_tokens_are_insufficient(self, _):
        limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=2)
        limiter.tokens_left = 0

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=102):
            accepted = limiter.accept(5)

        self.assertFalse(accepted)
        self.assertEqual(limiter.tokens_left, 4)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_caps_tokens_at_max_capacity(self, _):
        limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=2)
        limiter.tokens_left = 0

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=106):
            accepted = limiter.accept(0)

        self.assertTrue(accepted)
        self.assertEqual(limiter.tokens_left, 10)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_is_thread_safe(self, _):
        limiter = TokenBucketRateLimiter(max_capacity=1, refill_rate=0)
        limiter.tokens_left = 1
        tracker = ConcurrencyTracker()
        tokens_needed = ConcurrentComparisonInt(1, tracker)

        run_concurrently(lambda: limiter.accept(tokens_needed))

        self.assertEqual(tracker.max_active, 1)

    def test_accept_accumulates_concurrent_refills(self):
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100):
            limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=1)
        limiter.tokens_left = 0

        second_done = threading.Event()

        def concurrent_time():
            if threading.current_thread().name == "thread-one":
                second_done.wait(timeout=0.2)
                return 101
            return 102

        def accept_and_signal():
            limiter.accept(0)
            second_done.set()

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", side_effect=concurrent_time):
            first_thread = threading.Thread(
                target=limiter.accept,
                args=(0,),
                name="thread-one",
            )
            first_thread.start()

            second_thread = threading.Thread(target=accept_and_signal)
            second_thread.start()

            first_thread.join(timeout=1)
            second_thread.join(timeout=1)

        self.assertEqual(limiter.tokens_left, 2)


class LeakyBucketRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_leaks_tokens_at_configured_rate(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=10, leak_rate=2)
        limiter.tokens_used = 5
        limiter.last_updated_time = 100

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=102):
            accepted = limiter.accept(1)

        self.assertTrue(accepted)
        self.assertEqual(limiter.tokens_used, 2)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_does_not_leak_below_zero(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=10, leak_rate=2)
        limiter.tokens_used = 1
        limiter.last_updated_time = 100

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=102):
            accepted = limiter.accept(1)

        self.assertTrue(accepted)
        self.assertEqual(limiter.tokens_used, 1)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_does_not_exceed_max_capacity(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=2, leak_rate=1)
        limiter.tokens_used = 2

        accepted = limiter.accept(1)

        self.assertFalse(accepted)
        self.assertEqual(limiter.tokens_used, 2)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_does_not_exceed_capacity_with_fractional_waiting(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=2, leak_rate=1)
        limiter.tokens_used = 1.5

        accepted = limiter.accept(1)

        self.assertFalse(accepted)
        self.assertEqual(limiter.tokens_used, 1.5)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_is_thread_safe(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=2, leak_rate=0)
        tracker = ConcurrencyTracker()
        limiter.tokens_used = ConcurrentComparisonValue(1, tracker)

        run_concurrently(lambda: limiter.accept(1))

        self.assertEqual(tracker.max_active, 1)


class FixedWindowRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_resets_at_the_next_window(self, _):
        limiter = FixedWindowRateLimiter(max_capacity=2, window=1)

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100.5):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100.9):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=101):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)

        self.assertEqual(limiter.tokens_used, 1)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_does_not_exceed_capacity_in_current_window(self, _):
        limiter = FixedWindowRateLimiter(max_capacity=2, window=1)

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100.5):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100.9):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100.99):
            accepted = limiter.accept(1)
        self.assertFalse(accepted)

        self.assertEqual(limiter.tokens_used, 2)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_counts_requests_at_the_same_exact_timestamp(self, _):
        limiter = FixedWindowRateLimiter(max_capacity=2, window=1)

        first_accepted = limiter.accept(1)
        second_accepted = limiter.accept(1)

        self.assertTrue(first_accepted)
        self.assertTrue(second_accepted)
        self.assertEqual(limiter.tokens_used, 2)

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_is_thread_safe(self, _):
        limiter = FixedWindowRateLimiter(max_capacity=1, window=1)

        run_concurrently(lambda: limiter.accept(1))

        self.assertEqual(limiter.tokens_used, 1)


class SlidingLogRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_drops_tasks_outside_one_second_window(self, _):
        limiter = SlidingLogRateLimiter(max_capacity=2, window=1)

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100.5):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=101.1):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)

        self.assertEqual(limiter.request_timestamps, [100.5, 101.1])

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_does_not_exceed_capacity_in_window(self, _):
        limiter = SlidingLogRateLimiter(max_capacity=2, window=1)

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100.5):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100.9):
            accepted = limiter.accept(1)
        self.assertFalse(accepted)

        self.assertEqual(limiter.request_timestamps, [100, 100.5])

    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_is_thread_safe(self, _):
        limiter = SlidingLogRateLimiter(max_capacity=1, window=1)
        limiter.request_timestamps = ConcurrentList()

        run_concurrently(lambda: limiter.accept(1))

        self.assertEqual(list.__len__(limiter.request_timestamps), 1)


class SlidingWindowCounterRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=100)
    def test_accept_uses_weighted_previous_window_count(self, _):
        limiter = SlidingWindowCounterRateLimiter(max_capacity=3, window=2)

        first_accepted = limiter.accept(1)
        second_accepted = limiter.accept(1)

        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=102.5):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=103.1):
            accepted = limiter.accept(1)
        self.assertTrue(accepted)
        with patch("rate_limiter.basic_rate_limiters.time.monotonic", return_value=103.9):
            accepted = limiter.accept(1)
        self.assertFalse(accepted)

        self.assertTrue(first_accepted)
        self.assertTrue(second_accepted)
        self.assertEqual(limiter.current_count, 2)
        self.assertEqual(limiter.previous_count, 2)


if __name__ == "__main__":
    unittest.main()
