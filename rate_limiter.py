import time, bisect, threading

class TokenBucketRateLimiter:
    def __init__(self, max_capacity, refill_rate):
        self.max_capacity = max_capacity
        self.refill_rate = refill_rate
        self.tokens = 0
        self.last_updated_time = time.time()
        self.lock = threading.Lock()

    def accept(self, tokens_needed):
        with self.lock:
            current_time = time.time()
            # update tokens
            self.tokens = min(self.max_capacity, self.tokens + (current_time - self.last_updated_time) * self.refill_rate)
            self.last_updated_time = current_time

            # deduct tokens
            if tokens_needed <= self.tokens:
                self.tokens -= tokens_needed


class LeakyBucketRateLimiter:
    def __init__(self, max_capacity, leak_rate):
        self.max_capacity = max_capacity
        self.leak_rate = leak_rate
        self.waiting = 0
        self.last_updated_time = time.time()
        self.lock = threading.Lock()

    def accept(self):
        with self.lock:
            current_time = time.time()
            leaked_tokens = (current_time - self.last_updated_time) * self.leak_rate
            self.waiting = max(0, self.waiting - leaked_tokens)
            self.last_updated_time = current_time

            if self.waiting + 1 <= self.max_capacity:
                self.waiting += 1

class FixedWindowRateLimiter:
    def __init__(self, max_capacity): # assumes window of 1s
        self.max_capacity = max_capacity
        self.tasks = []
        self.lock = threading.Lock()

    def accept(self):
        with self.lock:
            current_time = time.time()
            # trim tasks before 1s
            drop_tasks_before = int(current_time)
            self.tasks = [task for task in self.tasks if task >= drop_tasks_before]

            # maybe add task if there is space
            if len(self.tasks) < self.max_capacity:
                self.tasks.append(current_time)

class SlidingWindowRateLimiter:
    def __init__(self, max_capacity): # assumes window of 1s
        self.max_capacity = max_capacity
        self.tasks = []
        self.lock = threading.Lock()

    def accept(self):
        # trim tasks before 1s
        with self.lock:
            current_time = time.time()
            drop_tasks_before = current_time - 1
            self.tasks = [
                task for task in self.tasks if task > drop_tasks_before
            ]

            # maybe add task if there is space
            if len(self.tasks) < self.max_capacity:
                self.tasks.append(current_time)