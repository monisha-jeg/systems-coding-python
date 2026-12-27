from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import heapq
import logging
import threading
import time
from typing import Callable, Optional


class RawThreadTaskScheduler:
    """
    Task scheduler using ONLY raw threading.Thread workers (no ThreadPoolExecutor):
    - No separate dispatcher thread.
    - All `num_workers` threads share the same min-heap and Condition variable.
    - Each worker pulls the next due task, hands off timer duty to another worker
    - If tasks remain, releases the lock, and runs the callback directly.
    """

    def __init__(self, num_workers: int = 1):
        if num_workers < 1:
            raise ValueError("num_workers must be >= 1")

        # Shared lock + wait/notify mechanism for all worker threads
        self.cond = threading.Condition()

        # Min-heap of (run_at, seq_num, task) ordered by earliest time, then FIFO
        self.heap: list[tuple[float, int, Callable[[], None]]] = []

        self.seq = 0

        # Spawn `num_workers` raw daemon threads running worker_loop()
        for idx in range(num_workers):
            threading.Thread(
                target=self.worker_loop,
                name=f"TaskScheduler-Worker-{idx + 1}",
                daemon=True).start()

    def add_task(self, task: Callable[[], None], delay: Optional[float]):
        with self.cond:
            self.seq += 1
            target_time = time.monotonic() + (delay if delay is not None else 0.0)
            heapq.heappush(self.heap, (target_time, self.seq, task))
            # Wake one sleeping worker to recalculate wait time for the new heap[0]. If all workers are busy running tasks, the first one to finish will check the heap.
            self.cond.notify()


    def worker_loop(self) -> None:
        """Main loop run by every raw worker thread: wait -> pop -> execute."""
        while True:
            task = None

            # --- Critical section: wait for and claim the next due task ---
            with self.cond:
                while True:
                    # Sleep indefinitely if there are no pending tasks
                    if not self.heap:
                        self.cond.wait()
                        continue

                    # Peek at the earliest task in O(1)
                    run_at, _, task = self.heap[0]
                    wait_time = run_at - time.monotonic()

                    # Sleep until run_at OR until notified early (new task / shutdown / handoff)
                    if wait_time > 0:
                        self.cond.wait(timeout=wait_time)
                        # Always re-check after waking: another worker may have popped it,
                        # an earlier task may have arrived, or shutdown may have occurred
                        continue

                    # Task is due: pop it from the heap
                    heapq.heappop(self.heap)

                    # CRITICAL MULTI-WORKER HANDOFF:
                    # Because THIS worker is about to leave the lock and run `task.func()`,
                    # wake another idle worker if more tasks remain in the heap so the next
                    # task's timer (or another already-due task) is handled immediately!
                    if self.heap:
                        self.cond.notify()

                    # Leave inner loop so `with self.cond` releases the lock before running func()
                    break

            # --- Outside the lock: execute user callback ---
            # NEVER execute user code while holding self.cond (would block schedule/cancel
            # and prevent other workers from running tasks in parallel)
            if task is not None:
                task()