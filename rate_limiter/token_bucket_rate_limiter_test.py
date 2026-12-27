import unittest
from unittest.mock import patch

from rate_limiter.token_bucket_rate_limiter import TokenBucketRateLimiter


class TokenBucketRateLimiterTest(unittest.TestCase):
    @patch("rate_limiter.token_bucket_rate_limiter.time.sleep")
    @patch("rate_limiter.token_bucket_rate_limiter.time.monotonic")
    def test_accept_waits_when_required_tokens_refill_within_timeout(
        self, monotonic, sleep
    ):
        monotonic.side_effect = [100, 100, 100, 102]
        limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=2)
        limiter.tokens_left = 0

        accepted = limiter.accept(tokens_needed=4, timeout=2)

        self.assertTrue(accepted)
        sleep.assert_called_once_with(2)
        self.assertEqual(limiter.tokens_left, 0)

    @patch("rate_limiter.token_bucket_rate_limiter.time.sleep")
    @patch("rate_limiter.token_bucket_rate_limiter.time.monotonic")
    def test_accept_does_not_wait_beyond_timeout(self, monotonic, sleep):
        monotonic.side_effect = [100, 100, 100]
        limiter = TokenBucketRateLimiter(max_capacity=10, refill_rate=2)
        limiter.tokens_left = 0

        accepted = limiter.accept(tokens_needed=4, timeout=1)

        self.assertFalse(accepted)
        sleep.assert_not_called()
        self.assertEqual(limiter.tokens_left, 0)


if __name__ == "__main__":
    unittest.main()
