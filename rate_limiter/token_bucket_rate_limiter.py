import threading
import time

class TokenBucketRateLimiter:
    def __init__(self, max_capacity, refill_rate):
        self.max_capacity = max_capacity
        self.refill_rate = refill_rate

        self.tokens_left = self.max_capacity
        self.last_updated_time = time.monotonic()

        self.lock = threading.Lock()

    def accept(self, tokens_needed, timeout):

        if tokens_needed > self.max_capacity:
            return False

        deadline = time.monotonic() + timeout

        while True:
            with self.lock:
                current_time = time.monotonic()
                elapsed_time = current_time - self.last_updated_time

                # update tokens left
                refill_for_elapsed_time = elapsed_time * self.refill_rate
                tokens_after_refill = self.tokens_left + refill_for_elapsed_time
                self.tokens_left = min(self.max_capacity, tokens_after_refill)
                self.last_updated_time = current_time

                # maybe use tokens
                if tokens_needed <= self.tokens_left:
                    self.tokens_left -= tokens_needed
                    return True

                # no refill happening
                if self.refill_rate <= 0:
                    return False

                # consider waiting
                wait_time = (
                    tokens_needed - self.tokens_left
                ) / self.refill_rate
                if wait_time > deadline - current_time:
                    return False

            time.sleep(wait_time)