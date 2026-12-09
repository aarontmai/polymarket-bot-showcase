"""Phase 2.4 (prompt 01): US book polling <= 1 s with 429 backoff.

The default poll cadence is 1.0 s; explicit rate-limit responses
grow a dedicated backoff (5 -> 10 -> 20 -> 40 -> 60 cap) that
dominates the delay and decays on success.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Config
from execution import BookCache
from usbook import USBookFeed, _is_rate_limit


def _feed():
    cfg = Config()
    return USBookFeed(cfg, client=None, cache=BookCache(),
                      slug_cb=lambda: None, tokens_cb=lambda: None)


class PollCadenceTests(unittest.TestCase):
    def test_default_poll_is_one_second(self):
        self.assertEqual(Config().us_book_poll_seconds, 1.0)
        self.assertEqual(Config.from_env().us_book_poll_seconds, 1.0)

    def test_rate_limit_detection(self):
        self.assertTrue(_is_rate_limit(RuntimeError("HTTP 429")))
        self.assertTrue(_is_rate_limit(RuntimeError("error code: 1015")))
        self.assertTrue(_is_rate_limit(RuntimeError("Rate limit exceeded")))
        self.assertTrue(_is_rate_limit(RuntimeError("Too Many Requests")))
        self.assertFalse(_is_rate_limit(RuntimeError("market not found")))
        self.assertFalse(_is_rate_limit(RuntimeError("connection reset")))

    def test_backoff_grows_on_429_and_caps(self):
        feed = _feed()
        exc = RuntimeError("HTTP 429 Too Many Requests")
        self.assertEqual(feed._delay_after(exc, base=1.0), 5.0)
        self.assertEqual(feed._delay_after(exc, base=1.0), 10.0)
        self.assertEqual(feed._delay_after(exc, base=1.0), 20.0)
        self.assertEqual(feed._delay_after(exc, base=1.0), 40.0)
        self.assertEqual(feed._delay_after(exc, base=1.0), 60.0)
        self.assertEqual(feed._delay_after(exc, base=1.0), 60.0)

    def test_backoff_decays_on_success(self):
        feed = _feed()
        exc = RuntimeError("HTTP 429")
        feed._delay_after(exc, base=1.0)
        feed._delay_after(exc, base=1.0)  # backoff now 10
        # Success polls at the base cadence but halves the backoff.
        self.assertEqual(feed._delay_after(None, base=1.0), 1.0)
        self.assertEqual(feed._rl_backoff, 5.0)
        feed._delay_after(None, base=1.0)
        feed._delay_after(None, base=1.0)
        feed._delay_after(None, base=1.0)
        self.assertEqual(feed._rl_backoff, 0.0)

    def test_other_errors_respect_active_backoff(self):
        feed = _feed()
        feed._delay_after(RuntimeError("HTTP 429"), base=1.0)  # -> 5
        # A generic failure must not poll faster than the backoff.
        self.assertEqual(
            feed._delay_after(RuntimeError("boom"), base=1.0), 5.0)
        # But its own (larger) failure delay still wins.
        self.assertEqual(
            feed._delay_after(RuntimeError("boom"), base=8.0), 8.0)


if __name__ == "__main__":
    unittest.main()
