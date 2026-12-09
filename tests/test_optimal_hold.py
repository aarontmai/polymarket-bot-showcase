"""Optimal hold + fair-value recalibration (2026-10-20,
QUANT_NOTES Entry #4).

Two changes, both driven by the post-mortem record:

  * Exits: thesis_break (~ -$759 cumulative held-vs-realized,
    incl. -$300 / -$350 whipsaws in 24h) and both take-profits are
    DISABLED by default (THESIS_BREAK_ENABLED / TAKE_PROFIT_ENABLED
    default false). Hold-to-settlement is the default exit; only
    the persisted stop-loss, the 0.97 full-value capture, and the
    force-close remain. The disabled code paths are kept behind
    their switches — the A/B tests below prove the switch is what
    suppresses them.
  * Calibration: the raw model is systematically overconfident
    (pooled post-mortems n=187: predicted 0.830 vs realized 0.791;
    0.75-0.80 band 0.766 vs 0.700 on Entry #3's running sample).
    fair = 0.5 + LAMBDA * (fair_raw - 0.5) with LAMBDA fitted at
    0.88 (moment-match; least-squares 0.919, Brier-optimal 0.920),
    applied at the single production point in Strategy.evaluate.
    The 0.75 floor now applies to the CALIBRATED fair, and entry
    signals / events carry fair_raw alongside fair.

All offline and deterministic (pinned-window constructions reused
from the exit-redesign and confidence-floor suites).
"""

import json
import os
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Config
from reporting import Reporter
from strategy import calibrate_fair
from tests.test_confidence_floor import evaluate_pinned
from tests.test_exit_redesign import first_signal, run_steps, up_position

LAMBDA = 0.88  # the fitted value (Config default / .env)


def raw_cfg():
    """Config with calibration pinned OFF (lambda=1.0) so exit
    scenarios pin exact raw model fair values; the exit switches
    stay at their shipped defaults unless a test sets them."""
    cfg = Config()
    cfg.fair_calibration_lambda = 1.0
    return cfg


class TestCalibrateFair(unittest.TestCase):
    def test_identity_at_half_for_any_lambda(self):
        for lam in (0.0, 0.6, LAMBDA, 0.9, 1.0):
            self.assertEqual(calibrate_fair(0.5, lam), 0.5)

    def test_lambda_one_is_identity(self):
        for p in (0.01, 0.25, 0.5, 0.75, 0.85, 0.99):
            self.assertAlmostEqual(calibrate_fair(p, 1.0), p, places=12)

    def test_monotone_in_p(self):
        grid = [i / 100.0 for i in range(1, 100)]
        adj = [calibrate_fair(p, LAMBDA) for p in grid]
        for a, b in zip(adj, adj[1:]):
            self.assertLess(a, b)

    def test_bounded_inside_unit_interval(self):
        for p in (0.0, 0.001, 0.01, 0.5, 0.99, 0.999, 1.0):
            for lam in (0.6, LAMBDA, 0.9, 1.0):
                out = calibrate_fair(p, lam)
                self.assertGreaterEqual(out, 0.0)
                self.assertLessEqual(out, 1.0)
        # Interior probabilities stay strictly interior under shrink.
        for p in (0.01, 0.25, 0.75, 0.99):
            out = calibrate_fair(p, LAMBDA)
            self.assertGreater(out, 0.0)
            self.assertLess(out, 1.0)

    def test_shrinks_high_probabilities_down_toward_half(self):
        # The fitted shrink at the two band centers of interest.
        self.assertAlmostEqual(calibrate_fair(0.75, LAMBDA), 0.72, places=12)
        self.assertAlmostEqual(calibrate_fair(0.85, LAMBDA), 0.808, places=12)
        self.assertLess(calibrate_fair(0.75, LAMBDA), 0.75)
        self.assertLess(calibrate_fair(0.85, LAMBDA), 0.85)

    def test_shrinks_low_probabilities_up_symmetrically(self):
        # Symmetry keeps the DOWN leg the exact complement of UP.
        for p in (0.1, 0.25, 0.4, 0.75, 0.9):
            self.assertAlmostEqual(
                calibrate_fair(1.0 - p, LAMBDA),
                1.0 - calibrate_fair(p, LAMBDA), places=12)
        self.assertGreater(calibrate_fair(0.25, LAMBDA), 0.25)


class TestShippedDefaults(unittest.TestCase):
    def test_optimal_hold_is_the_default(self):
        cfg = Config()
        self.assertFalse(cfg.thesis_break_enabled)
        self.assertFalse(cfg.take_profit_enabled)
        self.assertEqual(cfg.fair_calibration_lambda, LAMBDA)

    def test_hard_limits_untouched(self):
        # The recalibration must not move any hard risk limit.
        cfg = Config()
        self.assertEqual(cfg.min_entry_fair_value, 0.75)
        self.assertEqual(cfg.max_position_size_usdc, 100.0)
        self.assertEqual(cfg.kelly_multiplier, 1.1)
        self.assertEqual(cfg.stop_loss_cents, 10.0)
        self.assertEqual(cfg.exit_persistence_seconds, 12.0)
        self.assertEqual(cfg.full_value_capture_bid, 0.97)


class TestThesisBreakDisabled(unittest.TestCase):
    # Entry 0.35 UP: stop level 0.25 (inactive at fair 0.40), bid
    # 0.38 (< fair 0.40 so no fair-value TP; return 8.6% < 25% so
    # no early TP). fair 0.40 < 0.50 sustained: under the legacy
    # rules ONLY thesis_break can fire here.
    STEPS = [(k, 0.40, 0.38) for k in range(15)]

    def test_cannot_fire_while_disabled(self):
        cfg = raw_cfg()
        self.assertFalse(cfg.thesis_break_enabled)  # shipped default
        signals = run_steps(cfg, up_position(0.35), self.STEPS)
        self.assertEqual(signals, [None] * len(self.STEPS))

    def test_same_scenario_fires_when_reenabled(self):
        # Control: the switch is the only thing suppressing the rule.
        cfg = raw_cfg()
        cfg.thesis_break_enabled = True
        signals = run_steps(cfg, up_position(0.35), self.STEPS)
        idx, sig = first_signal(signals)
        self.assertIsNotNone(sig)
        self.assertEqual(idx, 12)  # after 12s of persistence
        self.assertEqual(sig.exit_rule, "thesis_break")
        self.assertGreaterEqual(sig.exit_persistence_seconds, 12.0)


class TestTakeProfitDisabled(unittest.TestCase):
    # Entry 0.60 UP, fair decayed to 0.70 (below the 0.75 floor, the
    # legacy TP zone), bid 0.80 >= fair + premium with net > entry:
    # under the legacy rules the fair-value TP fires immediately.
    STEPS = [(k, 0.70, 0.80) for k in range(3)]

    def test_cannot_fire_while_disabled(self):
        cfg = raw_cfg()
        self.assertFalse(cfg.take_profit_enabled)  # shipped default
        signals = run_steps(cfg, up_position(0.60), self.STEPS)
        self.assertEqual(signals, [None] * len(self.STEPS))

    def test_same_scenario_fires_when_reenabled(self):
        cfg = raw_cfg()
        cfg.take_profit_enabled = True
        signals = run_steps(cfg, up_position(0.60), self.STEPS)
        idx, sig = first_signal(signals)
        self.assertIsNotNone(sig)
        self.assertEqual(idx, 0)
        self.assertIn(sig.exit_rule, ("take_profit", "take_profit_early"))
        self.assertFalse(sig.exit_is_capture)


class TestRemainingExitsStillFire(unittest.TestCase):
    def test_capture_fires_under_shipped_defaults(self):
        # Default Config (optimal hold + fitted calibration): leg
        # fair calibrates 0.80 -> 0.764, bid 0.98 >= 0.97 capture.
        cfg = Config()
        signals = run_steps(cfg, up_position(0.60), [(0, 0.80, 0.98)])
        sig = signals[0]
        self.assertIsNotNone(sig)
        self.assertEqual(sig.exit_rule, "take_profit")
        self.assertTrue(sig.exit_is_capture)
        self.assertAlmostEqual(sig.exit_threshold, 0.97)

    def test_stop_loss_fires_under_shipped_defaults(self):
        # Entry 0.75 UP (stop level 0.65); fair_up 0.55 calibrates to
        # 0.544 <= 0.65, sustained: the persisted stop still fires at
        # 12s, with its audit fields intact.
        cfg = Config()
        steps = [(k, 0.55, 0.54) for k in range(15)]
        signals = run_steps(cfg, up_position(0.75), steps)
        idx, sig = first_signal(signals)
        self.assertIsNotNone(sig)
        self.assertEqual(idx, 12)
        self.assertEqual(sig.exit_rule, "stop_loss")
        self.assertGreaterEqual(sig.exit_persistence_seconds, 12.0)
        self.assertAlmostEqual(sig.exit_threshold, 0.65)


class TestCalibratedEntries(unittest.TestCase):
    def test_entry_signal_carries_both_fairs(self):
        cfg = Config()  # fitted lambda 0.88
        # Raw fair_up 0.90 -> calibrated 0.852, ask 0.80.
        strategy, signal = evaluate_pinned(
            cfg, fair_up=0.90, up_ask=0.80, down_ask=0.55)
        self.assertIsNotNone(signal)
        self.assertEqual(signal.label, "UP")
        self.assertAlmostEqual(signal.fair_raw, 0.90, places=6)
        self.assertAlmostEqual(signal.fair, 0.852, places=6)
        self.assertLess(signal.fair, signal.fair_raw)
        self.assertIn("raw", signal.reason)

    def test_floor_applies_to_calibrated_fair(self):
        # Raw fair 0.78 would clear the 0.75 floor uncalibrated; at
        # lambda 0.88 it calibrates to 0.7464 < 0.75 and must block —
        # admitting it would defeat the recalibration.
        cfg = Config()
        strategy, signal = evaluate_pinned(
            cfg, fair_up=0.78, up_ask=0.30, down_ask=0.90)
        self.assertIsNone(signal)
        self.assertIn("confidence floor", strategy.last_skip_reason)
        skip = strategy.last_confidence_skip
        self.assertIsNotNone(skip)
        self.assertAlmostEqual(skip["fair_value"], 0.7464, places=4)
        self.assertAlmostEqual(skip["fair_value_raw"], 0.78, places=2)

    def test_same_entry_admitted_with_calibration_off(self):
        # Control: lambda=1.0 (identity) admits the raw-0.78 entry.
        cfg = Config()
        cfg.fair_calibration_lambda = 1.0
        strategy, signal = evaluate_pinned(
            cfg, fair_up=0.78, up_ask=0.30, down_ask=0.90)
        self.assertIsNotNone(signal)
        self.assertAlmostEqual(signal.fair, signal.fair_raw, places=9)


class TestBothFairsOnEvents(unittest.TestCase):
    def _events(self, tmp):
        with open(os.path.join(tmp, "events.jsonl"), encoding="utf-8") as fh:
            return [json.loads(x) for x in fh if x.strip()]

    def test_entry_event_carries_fair_raw(self):
        with tempfile.TemporaryDirectory() as tmp:
            rep = Reporter(tmp)
            rep.entry(slug="s", leg="UP", price=0.80, shares=100.0,
                      fair_value=0.852, fair_value_raw=0.90,
                      edge_cents=5.2, kelly_fraction=0.26,
                      kelly_multiplier=1.1, greed=None)
            ev = [e for e in self._events(tmp) if e["event"] == "entry"]
            self.assertEqual(len(ev), 1)
            self.assertAlmostEqual(ev[0]["fair_value"], 0.852)
            self.assertAlmostEqual(ev[0]["fair_value_raw"], 0.90)

    def test_skip_event_carries_fair_raw(self):
        with tempfile.TemporaryDirectory() as tmp:
            rep = Reporter(tmp)
            rep.entry_skip_confidence(
                slug="s", leg="UP", fair_value=0.7464,
                fair_value_raw=0.78, floor=0.75, ask_price=0.30,
                edge_cents=44.64)
            ev = [e for e in self._events(tmp)
                  if e["event"] == "entry_skip_confidence"]
            self.assertEqual(len(ev), 1)
            self.assertAlmostEqual(ev[0]["fair_value"], 0.7464)
            self.assertAlmostEqual(ev[0]["fair_value_raw"], 0.78)


if __name__ == "__main__":
    unittest.main()
