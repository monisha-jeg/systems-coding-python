from dataclasses import dataclass
import heapq
import logging
import time
from typing import Callable, Optional


@dataclass
class ScheduledTask:
    """Represents a single scheduled job (one-time or recurring)."""

    task_id: str  # Unique string ID returned to caller
    func: Callable[[], None]  # Zero-arg callable to run when due
    interval: Optional[float] = None  # None = one-time; >0 = recurring delay in seconds
    cancelled: bool = False  # Flag for O(1) lazy cancellation


class SimpleTaskScheduler:
    """Single-threaded, non-thread-safe in-memory task scheduler."""

    def __init__(self):
        # Min-heap of (run_at, seq_num, ScheduledTask)
        # Ordered by earliest run_at, with seq_num giving FIFO tie-breaking
        self.heap: list[tuple[float, int, ScheduledTask]] = []

        # Map of task_id -> ScheduledTask for O(1) cancel()
        self.tasks: dict[str, ScheduledTask] = {}

        # Counters for unique task IDs and FIFO sequence numbers
        self.task_counter = 0
        self.seq = 0

        # Flag allowing a task to stop the run() loop early
        self.stopped = False

    def schedule(self, func: Callable[[], None], delay: float = 0.0) -> str:
        """Schedule a one-time task to run after `delay` seconds."""
        return self.add_task(func, run_at=time.monotonic() + delay, interval=None)

    def schedule_at(self, func: Callable[[], None], run_at: float) -> str:
        """Schedule a one-time task for an exact time.monotonic() timestamp."""
        return self.add_task(func, run_at=run_at, interval=None)

    def schedule_recurring(
        self,
        func: Callable[[], None],
        interval_seconds: float,
        initial_delay: float = 0.0,
    ) -> str:
        """Schedule a recurring task with fixed-delay rescheduling."""
        if interval_seconds <= 0:
            raise ValueError("interval_seconds must be > 0")
        run_at = time.monotonic() + initial_delay
        return self.add_task(func, run_at=run_at, interval=interval_seconds)

    def cancel(self, task_id: str) -> bool:
        """Cancel a pending task (or stop future runs of a recurring task)."""
        task = self.tasks.pop(task_id, None)
        if task is None:
            return False
        # Lazy O(1) cancellation; discarded when it reaches heap[0]
        task.cancelled = True
        return True

    def stop(self) -> None:
        """Stop the run() loop after the current task finishes."""
        self.stopped = True

    def add_task(
        self,
        func: Callable[[], None],
        run_at: float,
        interval: Optional[float],
    ) -> str:
        """Create a ScheduledTask, register it, and push it onto the min-heap."""
        self.task_counter += 1
        task_id = str(self.task_counter)
        task = ScheduledTask(task_id=task_id, func=func, interval=interval)
        self.tasks[task_id] = task

        self.push_task(run_at, task)
        return task_id

    def push_task(self, run_at: float, task: ScheduledTask) -> None:
        """Push a task onto the min-heap with a fresh FIFO sequence number."""
        self.seq += 1
        heapq.heappush(self.heap, (run_at, self.seq, task))

    def run(self) -> None:
        """
        Block and execute scheduled tasks in order until the heap is empty
        or stop() is called.
        """
        self.stopped = False

        while not self.stopped:
            # Lazily discard any cancelled tasks at the front of the heap
            while self.heap and self.heap[0][2].cancelled:
                heapq.heappop(self.heap)

            # All tasks finished
            if not self.heap:
                break

            # Peek at the soonest task in O(1)
            run_at, seq_num, task = self.heap[0]
            wait_time = run_at - time.monotonic()

            # Sleep until the soonest task is due (no other threads can insert earlier tasks)
            if wait_time > 0:
                time.sleep(wait_time)
                continue

            # Pop the due task
            heapq.heappop(self.heap)
            if task.interval is None:
                self.tasks.pop(task.task_id, None)

            # Execute it (callbacks may schedule/cancel other tasks or call stop())
            self.run_task(task)

    def run_task(self, task: ScheduledTask) -> None:
        """Execute a task with exception isolation and fixed-delay rescheduling."""
        try:
            task.func()
        except Exception:
            logging.exception("Task %s raised an exception", task.task_id)
        finally:
            if task.interval is not None and not self.stopped and not task.cancelled:
                next_run = time.monotonic() + task.interval
                self.push_task(next_run, task)


# --- Example usage ---
if __name__ == "__main__":
    scheduler = SimpleTaskScheduler()
    t0 = time.monotonic()

    def log(msg: str) -> None:
        print(f"[{time.monotonic() - t0:.2f}s] {msg}")

    scheduler.schedule(lambda: log("Task A (0.5s)"), delay=0.5)
    scheduler.schedule(lambda: log("Task B (0.2s)"), delay=0.2)

    cancel_id = scheduler.schedule(lambda: log("Task C (cancelled)"), delay=0.3)
    scheduler.cancel(cancel_id)

    # Recurring task that cancels itself after 3 runs
    runs = [0]
    rec_id = ""

    def heartbeat() -> None:
        runs[0] += 1
        log(f"Heartbeat #{runs[0]}")
        if runs[0] == 3:
            scheduler.cancel(rec_id)

    rec_id = scheduler.schedule_recurring(heartbeat, interval_seconds=0.15, initial_delay=0.1)

    # Blocks until all scheduled tasks finish
    scheduler.run()