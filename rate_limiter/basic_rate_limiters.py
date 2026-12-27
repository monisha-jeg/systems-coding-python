import time, bisect, threading

class TokenBucketRateLimiter:
    def __init__(self, max_capacity, refill_rate):
        self.max_capacity = max_capacity
        self.refill_rate = refill_rate

        self.tokens_left = self.max_capacity
        self.last_updated_time = time.monotonic()

        self.lock = threading.Lock()

    def accept(self, tokens_needed):
        with self.lock:
            current_time = time.monotonic()
            elapsed_time = current_time - self.last_updated_time

            # update tokens left
            refill_for_elapsed_time =  elapsed_time * self.refill_rate
            tokens_after_refill = self.tokens_left + refill_for_elapsed_time
            self.tokens_left = min(self.max_capacity, tokens_after_refill)
            self.last_updated_time = current_time

            # maybe accept request
            if tokens_needed <= self.tokens_left:
                self.tokens_left -= tokens_needed
                return True
        return False


class LeakyBucketRateLimiter:
    def __init__(self, max_capacity, leak_rate):
        self.max_capacity = max_capacity
        self.leak_rate = leak_rate

        self.tokens_used = 0
        self.last_updated_time = time.monotonic()

        self.lock = threading.Lock()

    def accept(self, tokens_needed):
        with self.lock:
            current_time = time.monotonic()
            elapsed_time =  current_time - self.last_updated_time

            # update used tokens
            leaked_tokens = elapsed_time * self.leak_rate
            self.tokens_used = max(0, self.tokens_used - leaked_tokens)
            self.last_updated_time = current_time

            # maybe accept request
            if self.tokens_used + tokens_needed  <= self.max_capacity:
                self.tokens_used +=  tokens_needed
                return True
            return False


class FixedWindowRateLimiter:
    def __init__(self, max_capacity, window):
        self.max_capacity = max_capacity
        self.window = window

        self.current_window_start = None
        self.tokens_used = 0

        self.lock = threading.Lock()

    def accept(self, tokens_needed):
        with self.lock:
            current_time = time.monotonic()

            # maybe reset count
            current_window_start = (current_time // self.window) * self.window
            if self.current_window_start != current_window_start:
                self.current_window_start = current_window_start
                self.tokens_used = 0

            # maybe accept request
            if self.tokens_used + tokens_needed <= self.max_capacity:
                self.tokens_used += tokens_needed
                return True
            return False


class SlidingLogRateLimiter:
    def __init__(self, max_capacity, window):
        self.max_capacity = max_capacity
        self.window = window

        self.request_timestamps = []

        self.lock = threading.Lock()

    def accept(self, tokens_needed):
        with self.lock:
            current_time = time.monotonic()

            # drop request timestamps outside window
            current_window_start = current_time - self.window
            self.request_timestamps = [
                timestamp
                for timestamp in self.request_timestamps
                if timestamp > current_window_start
            ]

            # maybe accept request
            if len(self.request_timestamps) + tokens_needed <= self.max_capacity:
                self.request_timestamps.extend([current_time] * tokens_needed)
                return True
            return False


class SlidingWindowCounterRateLimiter:
    def __init__(self, max_capacity, window): # assumes window of 1s
        self.max_capacity = max_capacity
        self.window = window

        self.current_window_start = None
        self.current_count = 0
        self.previous_count = 0

        self.lock = threading.Lock()

    def accept(self, tokens_needed):
        with self.lock:
            current_time = time.monotonic()
            current_window_start = (current_time // self.window) * self.window

            # drop request timestamps outside window
            if self.current_window_start is None:
                self.current_window_start = current_window_start
            elif current_window_start > self.current_window_start:
                elapsed_windows = (
                    current_window_start - self.current_window_start
                ) / self.window
                self.previous_count = (
                    self.current_count if elapsed_windows == 1 else 0
                )
                self.current_count = 0
                self.current_window_start = current_window_start

            # maybe accept request
            elapsed_in_window = (
                current_time - self.current_window_start
            ) / self.window
            estimated_count = (
                self.current_count
                + self.previous_count * (1 - elapsed_in_window)
            )

            if estimated_count + tokens_needed <= self.max_capacity:
                self.current_count += tokens_needed
                return True
            return False