import unittest
import threading
from unittest.mock import patch

from rate_limiter import (
    FixedWindowRateLimiter,
    LeakyBucketRateLimiter,
    SlidingWindowRateLimiter,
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
    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_refills_and_deducts_tokens(self, _):
        limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=2)

        with patch("rate_limiter.time.time", return_value=102):
            limiter.accept(3)
        self.assertEqual(limiter.tokens, 1)

        with patch("rate_limiter.time.time", return_value=104):
            limiter.accept(2)
        self.assertEqual(limiter.tokens, 3)

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_does_not_deduct_when_tokens_are_insufficient(self, _):
        limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=2)

        with patch("rate_limiter.time.time", return_value=102):
            limiter.accept(5)

        self.assertEqual(limiter.tokens, 4)

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_caps_tokens_at_max_capacity(self, _):
        limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=2)

        with patch("rate_limiter.time.time", return_value=106):
            limiter.accept(0)

        self.assertEqual(limiter.tokens, 10)

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_is_thread_safe(self, _):
        limiter = TokenBucketRateLimiter(max_capacity=1, refill_rate=0)
        limiter.tokens = 1
        tracker = ConcurrencyTracker()
        tokens_needed = ConcurrentComparisonInt(1, tracker)

        run_concurrently(lambda: limiter.accept(tokens_needed))

        self.assertEqual(tracker.max_active, 1)

    def test_accept_accumulates_concurrent_refills(self):
        with patch("rate_limiter.time.time", return_value=100):
            limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=1)

        second_done = threading.Event()

        def concurrent_time():
            if threading.current_thread().name == "thread-one":
                second_done.wait(timeout=0.2)
                return 101
            return 102

        def accept_and_signal():
            limiter.accept(0)
            second_done.set()

        with patch("rate_limiter.time.time", side_effect=concurrent_time):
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

        self.assertEqual(limiter.tokens, 2)


class LeakyBucketRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_leaks_tokens_at_configured_rate(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=10, leak_rate=2)
        limiter.waiting = 5
        limiter.last_updated_time = 100

        with patch("rate_limiter.time.time", return_value=102):
            limiter.accept()

        self.assertEqual(limiter.waiting, 2)

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_does_not_leak_below_zero(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=10, leak_rate=2)
        limiter.waiting = 1
        limiter.last_updated_time = 100

        with patch("rate_limiter.time.time", return_value=102):
            limiter.accept()

        self.assertEqual(limiter.waiting, 1)

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_does_not_exceed_max_capacity(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=2, leak_rate=1)
        limiter.waiting = 2

        limiter.accept()

        self.assertEqual(limiter.waiting, 2)

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_does_not_exceed_capacity_with_fractional_waiting(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=2, leak_rate=1)
        limiter.waiting = 1.5

        limiter.accept()

        self.assertEqual(limiter.waiting, 1.5)

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_is_thread_safe(self, _):
        limiter = LeakyBucketRateLimiter(max_capacity=2, leak_rate=0)
        tracker = ConcurrencyTracker()
        limiter.waiting = ConcurrentComparisonValue(1, tracker)

        run_concurrently(limiter.accept)

        self.assertEqual(tracker.max_active, 1)


class FixedWindowRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_resets_at_the_next_window(self, _):
        limiter = FixedWindowRateLimiter(max_capacity=2)

        with patch("rate_limiter.time.time", return_value=100.5):
            limiter.accept()
        with patch("rate_limiter.time.time", return_value=100.9):
            limiter.accept()
        with patch("rate_limiter.time.time", return_value=101):
            limiter.accept()

        self.assertEqual(limiter.tasks, [101])

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_does_not_exceed_capacity_in_current_window(self, _):
        limiter = FixedWindowRateLimiter(max_capacity=2)

        with patch("rate_limiter.time.time", return_value=100.5):
            limiter.accept()
        with patch("rate_limiter.time.time", return_value=100.9):
            limiter.accept()
        with patch("rate_limiter.time.time", return_value=100.99):
            limiter.accept()

        self.assertEqual(limiter.tasks, [100.5, 100.9])

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_keeps_tasks_at_the_same_exact_timestamp(self, _):
        limiter = FixedWindowRateLimiter(max_capacity=2)

        limiter.accept()
        limiter.accept()

        self.assertEqual(limiter.tasks, [100, 100])

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_is_thread_safe(self, _):
        limiter = FixedWindowRateLimiter(max_capacity=1)
        limiter.tasks = ConcurrentList()

        run_concurrently(limiter.accept)

        self.assertEqual(list.__len__(limiter.tasks), 1)


class SlidingWindowRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_drops_tasks_outside_one_second_window(self, _):
        limiter = SlidingWindowRateLimiter(max_capacity=2)

        with patch("rate_limiter.time.time", return_value=100):
            limiter.accept()
        with patch("rate_limiter.time.time", return_value=100.5):
            limiter.accept()
        with patch("rate_limiter.time.time", return_value=101.1):
            limiter.accept()

        self.assertEqual(limiter.tasks, [100.5, 101.1])

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_does_not_exceed_capacity_in_window(self, _):
        limiter = SlidingWindowRateLimiter(max_capacity=2)

        with patch("rate_limiter.time.time", return_value=100):
            limiter.accept()
        with patch("rate_limiter.time.time", return_value=100.5):
            limiter.accept()
        with patch("rate_limiter.time.time", return_value=100.9):
            limiter.accept()

        self.assertEqual(limiter.tasks, [100, 100.5])

    @patch("rate_limiter.time.time", return_value=100)
    def test_accept_is_thread_safe(self, _):
        limiter = SlidingWindowRateLimiter(max_capacity=1)
        limiter.tasks = ConcurrentList()

        run_concurrently(limiter.accept)

        self.assertEqual(list.__len__(limiter.tasks), 1)


if __name__ == "__main__":
    unittest.main()
