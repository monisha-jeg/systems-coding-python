import threading
import unittest
from unittest.mock import patch

from scheduler.task_scheduler_complete import RawThreadTaskScheduler


class RawThreadTaskSchedulerCompleteTest(unittest.TestCase):
    def test_equal_deadlines_execute_in_fifo_order(self):
        release_clock = threading.Event()
        executed = []
        done = threading.Event()

        def monotonic():
            return 101.0 if release_clock.is_set() else 100.0

        def first_task():
            executed.append("first")

        def second_task():
            executed.append("second")
            done.set()

        scheduler = RawThreadTaskScheduler()
        with patch(
            "scheduler.task_scheduler_complete.time.monotonic",
            side_effect=monotonic,
        ):
            scheduler.schedule(first_task, delay=0.1)
            scheduler.schedule(second_task, delay=0.1)
            release_clock.set()
            self.assertTrue(done.wait(timeout=1))
            scheduler.shutdown()

        self.assertEqual(executed, ["first", "second"])

    def test_cancel_prevents_pending_task_from_running(self):
        scheduler = RawThreadTaskScheduler()
        executed = threading.Event()

        task_id = scheduler.schedule(executed.set, delay=0.2)
        self.assertTrue(scheduler.cancel(task_id))
        self.assertFalse(scheduler.cancel(task_id))
        self.assertFalse(executed.wait(timeout=0.3))

        scheduler.shutdown()

    def test_exception_does_not_stop_later_task(self):
        scheduler = RawThreadTaskScheduler()
        later_ran = threading.Event()

        def failing_task():
            raise RuntimeError("expected failure")

        scheduler.schedule(failing_task)
        scheduler.schedule(later_ran.set)

        with patch("scheduler.task_scheduler_complete.logging.exception"):
            self.assertTrue(later_ran.wait(timeout=1))
        scheduler.shutdown()

    def test_recurring_task_cancels_itself_after_three_runs(self):
        scheduler = RawThreadTaskScheduler()
        runs = []
        task_id = ""
        done = threading.Event()

        def recurring_task():
            runs.append(len(runs) + 1)
            if len(runs) == 3:
                scheduler.cancel(task_id)
                done.set()

        task_id = scheduler.schedule_recurring(
            recurring_task,
            interval_seconds=0.01,
        )

        self.assertTrue(done.wait(timeout=1))
        scheduler.shutdown()
        self.assertEqual(runs, [1, 2, 3])

    def test_shutdown_rejects_new_tasks(self):
        scheduler = RawThreadTaskScheduler()
        scheduler.shutdown()

        with self.assertRaises(RuntimeError):
            scheduler.schedule(lambda: None)


if __name__ == "__main__":
    unittest.main()
