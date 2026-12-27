import unittest
import threading
import time
from atomic_integer import AtomicInteger

class AtomicIntegerTest(unittest.TestCase):

    def test_increment_atomic_integer(self):
        a = AtomicInteger(5)
        new_a = a.increment_and_get(1)
        assert new_a == 6

    def test_multithread_increment_regular_integer_100_times(self):
        # incrementing a regular variable 100 times in two threads may not produce 200
        regular_integer = 0

        def increment_regular_integer():
            nonlocal regular_integer
            for _ in range(100):
                current_value = regular_integer
                time.sleep(0) # allow other thread to seep in
                regular_integer = current_value + 1

        threads = [
            threading.Thread(target=increment_regular_integer)
            for _ in range(2)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        if regular_integer != 200:
            lost_update_seen = True

        self.assertTrue(lost_update_seen)

    def test_multithread_increment_atomic_integer_100_times(self):
        # incrementing a regular variable 100 times in two threads will produce 200
        atomic_integer = AtomicInteger()

        def increment_atomic_integer():
            for _ in range(100):
                atomic_integer.increment_and_get()

        threads = [
            threading.Thread(target=increment_atomic_integer)
            for _ in range(2)
        ]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(atomic_integer.get(), 200)

if __name__ == "__main__":
    unittest.main()