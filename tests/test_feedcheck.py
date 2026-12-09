"""Feed cross-check + clock drift (feedcheck.py): divergence state
machine (sustained-only), the config-gated entry block, and the
two-sample clock-drift rule."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from feedcheck import (CrossCheck, deviation_bps, parse_http_date,
                       parse_kraken_price)


class _Clock:
    def __init__(self):
        self.t = 2_000_000.0

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


def _make(**overrides):
    clock = _Clock()
    events = []
    kwargs = dict(threshold_bps=25.0, sustain_seconds=10.0,
                  drift_threshold_seconds=2.0,
                  emit_fn=lambda event, **kw: events.append((event, kw)),
                  now_fn=clock)
    kwargs.update(overrides)
    return CrossCheck(**kwargs), clock, events


class TestHelpers(unittest.TestCase):
    def test_deviation_bps(self):
        self.assertAlmostEqual(deviation_bps(101.0, 100.0), 100.0)
        self.assertAlmostEqual(deviation_bps(99.0, 100.0), 100.0)
        self.assertEqual(deviation_bps(100.0, 0.0), 0.0)

    def test_parse_kraken_price(self):
        payload = {"error": [], "result": {"XXBTZUSD": {"c": ["91234.5", "1"]}}}
        self.assertEqual(parse_kraken_price(payload), 91234.5)
        self.assertIsNone(parse_kraken_price({"result": {}}))
        self.assertIsNone(parse_kraken_price({}))

    def test_parse_http_date(self):
        ts = parse_http_date("Mon, 08 Dec 2026 20:00:00 GMT")
        self.assertIsNotNone(ts)
        self.assertIsNone(parse_http_date(None))
        self.assertIsNone(parse_http_date("not a date"))


class TestDivergence(unittest.TestCase):
    def test_sustained_divergence_declares_and_clears(self):
        check, clock, events = _make()
        check.observe(primary_price=100.0, cross_price=99.0)  # ~101 bps
        self.assertFalse(check.diverged)  # not yet sustained
        clock.advance(5)
        check.observe(primary_price=100.0, cross_price=99.0)
        self.assertFalse(check.diverged)
        clock.advance(6)  # 11 s sustained
        check.observe(primary_price=100.0, cross_price=99.0)
        self.assertTrue(check.diverged)
        self.assertIn("feed_divergence", [e[0] for e in events])
        # Entry block only when the operator opted in.
        self.assertTrue(check.entries_blocked(True))
        self.assertFalse(check.entries_blocked(False))
        # Convergence clears the episode.
        check.observe(primary_price=99.5, cross_price=99.4)
        self.assertFalse(check.diverged)
        self.assertIn("feed_divergence_cleared", [e[0] for e in events])

    def test_brief_spike_does_not_declare(self):
        check, clock, events = _make()
        check.observe(primary_price=100.0, cross_price=99.0)
        clock.advance(5)
        check.observe(primary_price=99.2, cross_price=99.1)  # back under
        clock.advance(30)
        check.observe(primary_price=100.0, cross_price=99.0)  # over again
        self.assertFalse(check.diverged)  # sustain clock restarted
        self.assertEqual(events, [])

    def test_failed_poll_changes_nothing(self):
        check, clock, events = _make()
        check.observe(primary_price=None, cross_price=None)
        self.assertFalse(check.diverged)
        self.assertIsNone(check.last_deviation_bps)

    def test_small_deviation_never_declares(self):
        check, clock, events = _make()
        for _ in range(5):
            check.observe(primary_price=100.0, cross_price=99.99)  # 1 bp
            clock.advance(10)
        self.assertFalse(check.diverged)


class TestClockDrift(unittest.TestCase):
    def test_two_sample_rule_and_clear(self):
        check, clock, events = _make()
        check.observe(primary_price=100.0, cross_price=100.0,
                      server_ts=clock.t + 5.0)
        self.assertNotIn("clock_drift", [e[0] for e in events])
        clock.advance(5)
        check.observe(primary_price=100.0, cross_price=100.0,
                      server_ts=clock.t + 5.0)
        self.assertIn("clock_drift", [e[0] for e in events])
        clock.advance(5)
        check.observe(primary_price=100.0, cross_price=100.0,
                      server_ts=clock.t + 0.2)
        self.assertIn("clock_drift_cleared", [e[0] for e in events])

    def test_no_server_ts_no_drift(self):
        check, clock, events = _make()
        check.observe(primary_price=100.0, cross_price=100.0)
        self.assertIsNone(check.last_drift_seconds)


if __name__ == "__main__":
    unittest.main()
