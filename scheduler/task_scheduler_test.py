import threading
import unittest
from unittest.mock import patch

from scheduler.task_scheduler import SimpleTaskScheduler


class SimpleTaskSchedulerTest(unittest.TestCase):
    def test_equal_deadlines_execute_in_fifo_order(self):
        scheduler = SimpleTaskScheduler()
        executed = []

        scheduler.schedule_at(lambda: executed.append("first"), run_at=100.0)
        scheduler.schedule_at(lambda: executed.append("second"), run_at=100.0)

        with patch("scheduler.task_scheduler.time.monotonic", return_value=100.0):
            scheduler.run()

        self.assertEqual(executed, ["first", "second"])

    def test_cancel_prevents_pending_task_from_running(self):
        scheduler = SimpleTaskScheduler()
        executed = []

        task_id = scheduler.schedule_at(
            lambda: executed.append("cancelled"),
            run_at=100.0,
        )
        self.assertTrue(scheduler.cancel(task_id))
        self.assertFalse(scheduler.cancel(task_id))

        with patch("scheduler.task_scheduler.time.monotonic", return_value=100.0):
            scheduler.run()

        self.assertEqual(executed, [])

    def test_recurring_task_cancels_itself_after_three_runs(self):
        scheduler = SimpleTaskScheduler()
        runs = []
        task_id = ""
        current_time = [100.0]

        def recurring_task():
            runs.append(len(runs) + 1)
            if len(runs) == 3:
                scheduler.cancel(task_id)

        task_id = scheduler.schedule_recurring(
            recurring_task,
            interval_seconds=0.1,
            initial_delay=0.0,
        )

        with (
            patch(
                "scheduler.task_scheduler.time.monotonic",
                side_effect=lambda: current_time[0],
            ),
            patch(
                "scheduler.task_scheduler.time.sleep",
                side_effect=lambda seconds: current_time.__setitem__(
                    0,
                    current_time[0] + seconds,
                ),
            ),
        ):
            scheduler.run()

        self.assertEqual(runs, [1, 2, 3])

    def test_exception_does_not_prevent_later_task_from_running(self):
        scheduler = SimpleTaskScheduler()
        executed = []

        def failing_task():
            raise RuntimeError("expected failure")

        scheduler.schedule_at(failing_task, run_at=100.0)
        scheduler.schedule_at(lambda: executed.append("later"), run_at=100.0)

        with (
            patch("scheduler.task_scheduler.time.monotonic", return_value=100.0),
            patch("scheduler.task_scheduler.logging.exception"),
        ):
            scheduler.run()

        self.assertEqual(executed, ["later"])

    def test_recurring_interval_must_be_positive(self):
        scheduler = SimpleTaskScheduler()

        with self.assertRaises(ValueError):
            scheduler.schedule_recurring(lambda: None, interval_seconds=0)


if __name__ == "__main__":
    unittest.main()
