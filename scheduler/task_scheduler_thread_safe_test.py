import threading
import unittest
from unittest.mock import patch

from scheduler.task_scheduler_thread_safe import RawThreadTaskScheduler


class RawThreadTaskSchedulerTest(unittest.TestCase):
    def test_tasks_with_equal_deadlines_execute_in_fifo_order(self):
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

        with patch(
            "scheduler.task_scheduler_thread_safe.time.monotonic",
            side_effect=monotonic,
        ):
            scheduler = RawThreadTaskScheduler()
            scheduler.add_task(first_task, delay=0.1)
            scheduler.add_task(second_task, delay=0.1)
            release_clock.set()

            self.assertTrue(done.wait(timeout=1))

        self.assertEqual(executed, ["first", "second"])

    def test_none_delay_runs_task_immediately(self):
        done = threading.Event()

        scheduler = RawThreadTaskScheduler()
        scheduler.add_task(done.set, delay=None)

        self.assertTrue(done.wait(timeout=1))

    def test_requires_at_least_one_worker(self):
        with self.assertRaises(ValueError):
            RawThreadTaskScheduler(num_workers=0)


if __name__ == "__main__":
    unittest.main()
