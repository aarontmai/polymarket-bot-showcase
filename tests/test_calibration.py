"""Calibration pipeline (2026-11-17): isotonic/Platt calibrator,
market shrinkage, fractional Kelly from p_final, band gating,
Hamming smoothing/debounce, and the strategy wiring behind
CALIBRATION_PIPELINE_ENABLED (default OFF — legacy path unchanged).

All offline, no network, no venue.
"""

import math
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from calibration import (  # noqa: E402
    BandGate, CalibrationArtifact, Debouncer, HammingSmoother, IsoBlock,
    PlattParams, compute_band_gates, fit_isotonic, fit_platt,
    hamming_weights, isotonic_predict,
)
from config import Config  # noqa: E402
from discovery import MarketWindow  # noqa: E402
from greed import GreedScaler  # noqa: E402
from strategy import Strategy, compute_order_size, norm_cdf  # noqa: E402

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
STRIKE = 100_000.0
SIGMA = 0.0002


def spot_for_fair_up(p: float) -> float:
    lo, hi = -6.0, 6.0
    for _ in range(80):
        mid = (lo + hi) / 2
        if norm_cdf(mid) < p:
            lo = mid
        else:
            hi = mid
    z = (lo + hi) / 2
    return STRIKE * math.exp(z * SIGMA * math.sqrt(600.0))


def make_window() -> MarketWindow:
    start = datetime.now(timezone.utc) - timedelta(seconds=300)
    return MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.001, min_order_size=5.0, neg_risk=False,
        strike=STRIKE, strike_source="test",
    )


class _Book:
    def __init__(self, bid=None, ask=None):
        self._bid, self._ask = bid, ask

    def best_bid(self):
        return (self._bid, 500.0) if self._bid is not None else None

    def best_ask(self):
        return (self._ask, 500.0) if self._ask is not None else None


def const_artifact(value=0.90, w=1.0, bands=None):
    """Artifact whose calibrator maps every raw prob to `value`."""
    return CalibrationArtifact(
        method="isotonic", shrinkage_w=w,
        isotonic_blocks=[IsoBlock(0.0, 1.0, value, 1000)],
        bands=bands if bands is not None else [
            BandGate(0.75, 0.80, 200, 0.03, True),
            BandGate(0.80, 0.85, 200, 0.03, True),
            BandGate(0.85, 0.90, 200, 0.03, True),
            BandGate(0.90, 1.01, 200, 0.03, True),
        ],
    )


def pipeline_cfg(artifact, **over):
    cfg = Config()
    cfg.fair_calibration_lambda = 1.0     # raw == lambda fair in tests
    cfg.calibration_pipeline_enabled = True
    cfg.calibration_artifact_path = over.pop("path", "<injected>")
    for k, v in over.items():
        setattr(cfg, k, v)
    return cfg


def evaluate_with(cfg, artifact, *, fair_up=0.90, up_ask=0.80, down_ask=0.95):
    strategy = Strategy.__new__(Strategy)
    # Build via the real constructor on a legacy cfg, then swap in the
    # pipeline state — construction with the pipeline on would try to
    # load an artifact from disk.
    Strategy.__init__(strategy, cfg, GreedScaler(cfg))
    strategy.calibration_artifact = artifact
    signal = strategy.evaluate(
        now_ts=time.time(), window=make_window(),
        up_book=_Book(ask=up_ask), down_book=_Book(ask=down_ask),
        spot=spot_for_fair_up(fair_up), sigma_per_sec=SIGMA,
        momentum_z=0.0, balance_usdc=1000.0,
    )
    return strategy, signal


class TestIsotonic(unittest.TestCase):
    def test_pava_pools_violations(self):
        xs = [0.1, 0.2, 0.3, 0.4]
        ys = [0.0, 1.0, 0.0, 1.0]   # violation at 0.2>0.3 pools to 0.5
        blocks = fit_isotonic(xs, ys)
        vals = [isotonic_predict(blocks, x) for x in xs]
        self.assertEqual(vals, sorted(vals))          # monotone
        self.assertAlmostEqual(isotonic_predict(blocks, 0.25), 0.5)

    def test_predict_clamps_to_ends(self):
        blocks = fit_isotonic([0.2, 0.8], [0.0, 1.0])
        self.assertEqual(isotonic_predict(blocks, 0.0), 0.0)
        self.assertEqual(isotonic_predict(blocks, 1.0), 1.0)


class TestPlatt(unittest.TestCase):
    def test_fit_recovers_direction(self):
        xs = [i / 20 for i in range(21)] * 10
        ys = [1.0 if x > 0.5 else 0.0 for x in xs]
        p = fit_platt(xs, ys)
        self.assertGreater(p.a, 0.0)
        self.assertGreater(p.predict(0.9), p.predict(0.1))
        self.assertTrue(0.0 < p.predict(0.5) < 1.0)


class TestArtifact(unittest.TestCase):
    def test_roundtrip_and_shrinkage(self):
        art = const_artifact(value=0.90, w=0.55)
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "a.json")
            art.save(path)
            back = CalibrationArtifact.load(path)
        self.assertEqual(back.calibrate(0.83), 0.90)
        # p_final = 0.55*0.90 + 0.45*0.80 = 0.855
        self.assertAlmostEqual(back.final(0.83, 0.80), 0.855)
        # explicit w override
        self.assertAlmostEqual(back.final(0.83, 0.80, 1.0), 0.90)

    def test_platt_artifact(self):
        art = CalibrationArtifact(method="platt", shrinkage_w=1.0,
                                  platt=PlattParams(4.0, -2.0))
        self.assertAlmostEqual(art.calibrate(0.5), 0.5)


class TestBandGates(unittest.TestCase):
    def _rows(self, n, win_rate, price, p=0.77):
        wins = int(n * win_rate)
        return ([{"p_cal": p, "won": 1.0, "price": price}] * wins
                + [{"p_cal": p, "won": 0.0, "price": price}] * (n - wins))

    def test_negative_edge_band_disabled_with_samples(self):
        rows = self._rows(200, 0.70, 0.72)      # edge -0.02
        gates = compute_band_gates(rows, min_samples=100)
        g = [g for g in gates if g.lo == 0.75][0]
        self.assertFalse(g.enabled)
        self.assertAlmostEqual(g.realized_edge, -0.02)

    def test_positive_edge_band_enabled(self):
        rows = self._rows(200, 0.75, 0.70)      # edge +0.05
        gates = compute_band_gates(rows, min_samples=100)
        self.assertTrue([g for g in gates if g.lo == 0.75][0].enabled)

    def test_small_sample_band_never_disabled(self):
        rows = self._rows(50, 0.60, 0.72)       # bad edge, too few samples
        gates = compute_band_gates(rows, min_samples=100)
        g = [g for g in gates if g.lo == 0.75][0]
        self.assertTrue(g.enabled)
        self.assertIsNone(g.realized_edge)


class TestSizing(unittest.TestCase):
    def test_fractional_kelly_and_bankroll_cap(self):
        cfg = Config()
        cfg.max_position_size_usdc = 100000.0   # let the % cap bind
        d = compute_order_size(p=0.90, price=0.80, balance_usdc=10000.0,
                               kelly_multiplier=0.25, cfg=cfg,
                               bankroll_cap_pct=0.10)
        # raw kelly = (0.9-0.8)/0.2 = 0.5; x0.25 = 0.125 -> $1,250;
        # bankroll cap 10% -> $1,000 binds.
        self.assertTrue(d.trade)
        self.assertAlmostEqual(d.usdc, 1000.0, places=2)
        self.assertAlmostEqual(d.adjusted_kelly, 0.125)

    def test_legacy_call_unchanged_without_cap(self):
        cfg = Config()
        d = compute_order_size(p=0.60, price=0.50, balance_usdc=1000.0,
                               kelly_multiplier=1.1, cfg=cfg)
        # raw 0.2 x1.1 = 0.22 -> $220, capped by MAX_POSITION $100.
        self.assertAlmostEqual(d.usdc, 100.0, places=2)


class TestSmoothing(unittest.TestCase):
    def test_hamming_weights_symmetric(self):
        w = hamming_weights(5)
        self.assertAlmostEqual(w[0], w[-1])
        self.assertGreater(w[2], w[0])

    def test_smoother_pulls_toward_recent(self):
        s = HammingSmoother(3)
        s.push(0.0)
        out = s.push(1.0)
        self.assertTrue(0.0 < out < 1.0)

    def test_debouncer_needs_streak(self):
        d = Debouncer(3)
        self.assertFalse(d.push(True))
        self.assertFalse(d.push(True))
        self.assertTrue(d.push(True))
        d.push(False)
        self.assertFalse(d.push(True))


class TestStrategyWiring(unittest.TestCase):
    def test_pipeline_off_signal_has_no_final(self):
        cfg = Config()
        cfg.fair_calibration_lambda = 1.0
        strategy, signal = evaluate_with(cfg, None)
        self.assertIsNotNone(signal)
        self.assertIsNone(signal.fair_final)
        self.assertIsNone(signal.fair_calibrated)

    def test_pipeline_on_sizes_from_p_final(self):
        cfg = pipeline_cfg(const_artifact())
        strategy, signal = evaluate_with(cfg, const_artifact())
        self.assertIsNotNone(signal)
        self.assertAlmostEqual(signal.fair_calibrated, 0.90)
        self.assertAlmostEqual(signal.fair_final, 0.90)   # w=1.0
        # fractional Kelly 0.25, not the greed multiplier
        self.assertAlmostEqual(signal.size.kelly_multiplier, 0.25)
        self.assertEqual(signal.prob_band["lo"], 0.90)

    def test_pipeline_shrinkage_applies(self):
        art = const_artifact(value=0.90, w=0.5)
        cfg = pipeline_cfg(art)
        _s, signal = evaluate_with(cfg, art)
        # p_final = 0.5*0.90 + 0.5*0.80 = 0.85
        self.assertAlmostEqual(signal.fair_final, 0.85)

    def test_band_gate_blocks(self):
        bands = [BandGate(0.75, 0.80, 200, 0.03, True),
                 BandGate(0.80, 0.85, 200, 0.03, True),
                 BandGate(0.85, 0.90, 200, 0.03, True),
                 BandGate(0.90, 1.01, 500, -0.04, False)]
        art = const_artifact(bands=bands)
        cfg = pipeline_cfg(art)
        strategy, signal = evaluate_with(cfg, art)
        self.assertIsNone(signal)
        self.assertIsNotNone(strategy.last_band_skip)

    def test_min_final_edge_blocks(self):
        art = const_artifact(value=0.82, w=1.0)
        cfg = pipeline_cfg(art)
        strategy, signal = evaluate_with(cfg, art, up_ask=0.815)
        self.assertIsNone(signal)   # final edge 0.5c < 2.0c threshold
        self.assertIsNotNone(strategy.last_calibration_skip)

    def test_floor_applies_to_calibrated_prob(self):
        art = const_artifact(value=0.70, w=1.0)   # calibrated below floor
        cfg = pipeline_cfg(art)
        strategy, signal = evaluate_with(cfg, art, up_ask=0.60)
        self.assertIsNone(signal)
        self.assertIsNotNone(strategy.last_confidence_skip)


if __name__ == "__main__":
    unittest.main()
