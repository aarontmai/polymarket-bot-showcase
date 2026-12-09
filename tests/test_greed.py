"""Unit tests for the greed scaler (greed.compute_greed_state)."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Config
from greed import compute_greed_state

CFG = Config()  # margin base 2.0c, kelly 1.1, factors [0.6, 1.5], kelly [1.0, 1.3]


def state(**kw):
    defaults = dict(edge_cents=3.0, tau_fraction=0.8, momentum=0.0,
                    vol_ratio=1.0, base_margin_cents=CFG.min_profit_margin_cents,
                    cfg=CFG)
    defaults.update(kw)
    return compute_greed_state(**defaults)


class TestGreedScaler(unittest.TestCase):
    def test_strong_edge_early_calm_lowers_margin(self):
        s = state(edge_cents=6.0, tau_fraction=1.0, vol_ratio=1.0)
        # 1 - 0.40*1*1 = 0.60 -> at the configured floor.
        self.assertAlmostEqual(s.margin_factor, 0.6, places=6)
        self.assertAlmostEqual(s.effective_margin_cents, 1.2, places=6)

    def test_late_window_raises_margin(self):
        early = state(tau_fraction=0.9)
        late = state(tau_fraction=0.05)
        self.assertGreater(late.margin_factor, early.margin_factor)
        self.assertGreater(late.effective_margin_cents, CFG.min_profit_margin_cents)

    def test_chaotic_vol_raises_margin_and_lowers_kelly(self):
        calm = state(vol_ratio=1.0)
        chaos = state(vol_ratio=3.0)
        self.assertGreater(chaos.margin_factor, calm.margin_factor)
        self.assertLess(chaos.kelly_multiplier, calm.kelly_multiplier)

    def test_kelly_boosted_by_edge_and_confirming_momentum(self):
        s = state(edge_cents=6.0, momentum=1.0, vol_ratio=1.0)
        # 1.1 + 0.20*1*1 - 0 - 0 = 1.3 -> ceiling.
        self.assertAlmostEqual(s.kelly_multiplier, 1.3, places=6)

    def test_kelly_floored_on_thin_edge(self):
        s = state(edge_cents=0.0, momentum=0.0, vol_ratio=1.0)
        # 1.1 - 0.10*(1-0) = 1.0 -> floor.
        self.assertAlmostEqual(s.kelly_multiplier, 1.0, places=6)

    def test_premium_scales_with_favorable_momentum_only(self):
        self.assertAlmostEqual(state(momentum=1.0).premium_cents, 1.0, places=6)
        self.assertAlmostEqual(state(momentum=0.5).premium_cents, 0.5, places=6)
        self.assertEqual(state(momentum=-0.7).premium_cents, 0.0)

    def test_all_outputs_stay_within_configured_bounds(self):
        for edge in (0.0, 3.0, 20.0):
            for tau in (0.0, 0.5, 1.0):
                for vol in (0.5, 1.0, 5.0):
                    s = state(edge_cents=edge, tau_fraction=tau, vol_ratio=vol,
                              momentum=1.0)
                    self.assertGreaterEqual(s.margin_factor, CFG.greed_margin_min_factor)
                    self.assertLessEqual(s.margin_factor, CFG.greed_margin_max_factor)
                    self.assertGreaterEqual(s.kelly_multiplier, CFG.greed_kelly_min)
                    self.assertLessEqual(s.kelly_multiplier, CFG.greed_kelly_max)


if __name__ == "__main__":
    unittest.main()
