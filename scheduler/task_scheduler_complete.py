from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
import heapq
import logging
import threading
import time
from typing import Callable, Optional


@dataclass
class ScheduledTask:
    task_id: str
    func: Callable[[], None]
    interval: Optional[float] = None  # None for one-time, >0 for recurring
    cancelled: bool = False


class RawThreadTaskScheduler:
    """
    Task scheduler using ONLY raw threading.Thread workers (no ThreadPoolExecutor):
    - No separate dispatcher thread.
    - All `num_workers` threads share the same min-heap and Condition variable.
    - Each worker pulls the next due task, hands off timer duty to another worker
      if tasks remain, releases the lock, and runs the callback directly.
    """

    def __init__(self, num_workers: int = 1):
        # Ensure at least one worker thread is created
        if num_workers < 1:
            raise ValueError("num_workers must be >= 1")

        # Shared lock + wait/notify mechanism for all worker threads
        self.cond = threading.Condition()

        # Min-heap of (run_at, seq_num, ScheduledTask) ordered by earliest time, then FIFO
        self.heap: list[tuple[float, int, ScheduledTask]] = []

        # Active task lookup map for O(1) cancel()
        self.tasks: dict[str, ScheduledTask] = {}

        # Counter for unique string task IDs ("1", "2", ...)
        self.task_counter = 0

        # Strictly increasing sequence counter for FIFO tie-breaking
        self.seq = 0

        # Flag signaling all worker threads to stop and exit
        self.stopped = False

        # Spawn `num_workers` raw daemon threads running worker_loop()
        self.worker_threads: list[threading.Thread] = []
        for idx in range(num_workers):
            worker = threading.Thread(
                target=self.worker_loop,
                name=f"TaskScheduler-Worker-{idx + 1}",
                daemon=True,
            )
            worker.start()
            self.worker_threads.append(worker)

    def schedule(self, func: Callable[[], None], delay: float = 0.0) -> str:
        """Schedule a one-time task to run after `delay` seconds."""
        return self.add_task(func, delay=delay, run_at=None, interval=None)

    def schedule_at(self, func: Callable[[], None], run_at: float) -> str:
        """Schedule a one-time task for an exact time.monotonic() timestamp."""
        return self.add_task(func, delay=None, run_at=run_at, interval=None)

    def schedule_recurring(
        self,
        func: Callable[[], None],
        interval_seconds: float,
        initial_delay: float = 0.0,
    ) -> str:
        """Schedule a recurring task with fixed-delay rescheduling."""
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be > 0")
        return self.add_task(
            func, delay=initial_delay, run_at=None, interval=interval_seconds
        )

    def cancel(self, task_id: str) -> bool:
        """Cancel a pending task (or stop future runs of a recurring task)."""
        with self.cond:
            task = self.tasks.pop(task_id, None)
            if task is None:
                return False
            # Lazy O(1) cancellation; skipped when popped from the heap
            task.cancelled = True
            return True

    def shutdown(self, wait: bool = True) -> None:
        """Stop accepting new tasks and wake all worker threads to exit."""
        with self.cond:
            # Make shutdown() idempotent
            if self.stopped:
                return

            self.stopped = True

            # Cancel all unstarted queued tasks and clear active lookup table
            for task in self.tasks.values():
                task.cancelled = True
            self.tasks.clear()

            # MUST call notify_all() (not notify()) so EVERY sleeping worker thread wakes up
            # and observes self.stopped == True
            self.cond.notify_all()

        # If wait=True, wait for every worker thread to finish its current task and exit
        if wait:
            current = threading.current_thread()
            for worker in self.worker_threads:
                # Guard against a task calling shutdown(wait=True) on its own thread
                if worker is not current:
                    worker.join()

    def add_task(
        self,
        func: Callable[[], None],
        delay: Optional[float],
        run_at: Optional[float],
        interval: Optional[float],
    ) -> str:
        """Validate state, create ScheduledTask, and insert into the heap."""
        with self.cond:
            if self.stopped:
                raise RuntimeError("Cannot schedule task: scheduler is shut down")

            # Compute timestamp INSIDE lock so timestamp order matches FIFO seq order
            if run_at is not None:
                target_time = run_at
            else:
                clamped_delay = max(0.0, delay if delay is not None else 0.0)
                target_time = time.monotonic() + clamped_delay

            self.task_counter += 1
            task_id = str(self.task_counter)
            task = ScheduledTask(task_id=task_id, func=func, interval=interval)
            self.tasks[task_id] = task

            self.push_locked(target_time, task)
            return task_id

    def push_locked(self, run_at: float, task: ScheduledTask) -> None:
        """Push task onto min-heap and wake one idle worker. Caller MUST hold self.cond."""
        self.seq += 1
        heapq.heappush(self.heap, (run_at, self.seq, task))

        # Wake one sleeping worker to recalculate wait time for the new heap[0].
        # If all workers are busy running tasks, the first one to finish will check the heap.
        self.cond.notify()

    def worker_loop(self) -> None:
        """Main loop run by every raw worker thread: wait -> pop -> execute."""
        while True:
            task: Optional[ScheduledTask] = None

            # --- Critical section: wait for and claim the next due task ---
            with self.cond:
                while True:
                    # Exit worker cleanly once shutdown() is called
                    if self.stopped:
                        return

                    # Discard any lazily cancelled tasks sitting at the top of the heap
                    while self.heap and self.heap[0][2].cancelled:
                        heapq.heappop(self.heap)

                    # Sleep indefinitely if there are no pending tasks
                    if not self.heap:
                        self.cond.wait()
                        continue

                    # Peek at the earliest task in O(1)
                    run_at, seq_num, candidate = self.heap[0]
                    wait_time = run_at - time.monotonic()

                    # Sleep until run_at OR until notified early (new task / shutdown / handoff)
                    if wait_time > 0:
                        self.cond.wait(timeout=wait_time)
                        # Always re-check after waking: another worker may have popped it,
                        # an earlier task may have arrived, or shutdown may have occurred
                        continue

                    # Task is due: pop it from the heap
                    heapq.heappop(self.heap)
                    task = candidate

                    # One-time task has started (no longer cancellable);
                    # recurring task stays in self.tasks so future runs can be cancelled
                    if task.interval is None:
                        self.tasks.pop(task.task_id, None)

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
                self.execute_task(task)

    def execute_task(self, task: ScheduledTask) -> None:
        """Run a popped task with exception isolation and fixed-delay rescheduling."""
        # Skip if cancelled right before starting
        if task.cancelled:
            return

        try:
            task.func()
        except Exception:
            # Catch exceptions so a broken task never kills this worker thread
            logging.exception("Task %s raised an exception", task.task_id)
        finally:
            # Fixed-delay rescheduling for recurring tasks
            if task.interval is not None:
                with self.cond:
                    if not self.stopped and not task.cancelled:
                        next_run = time.monotonic() + task.interval
                        self.push_locked(next_run, task)