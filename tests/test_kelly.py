"""Unit tests for modified-Kelly sizing (strategy.kelly_fraction /
compute_order_size), including the 1.1x aggressive multiplier and caps."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Config
from strategy import compute_order_size, kelly_fraction


class TestKellyFraction(unittest.TestCase):
    def test_known_value(self):
        # p=0.60, price=0.50 -> (0.6-0.5)/(1-0.5) = 0.20
        self.assertAlmostEqual(kelly_fraction(0.60, 0.50), 0.20)

    def test_no_edge_is_zero(self):
        self.assertEqual(kelly_fraction(0.50, 0.50), 0.0)
        self.assertEqual(kelly_fraction(0.40, 0.50), 0.0)

    def test_degenerate_prices(self):
        self.assertEqual(kelly_fraction(0.90, 0.0), 0.0)
        self.assertEqual(kelly_fraction(0.90, 1.0), 0.0)


class TestComputeOrderSize(unittest.TestCase):
    def setUp(self):
        self.cfg = Config()  # defaults: max $100, min 5 shares, kelly 1.1

    def test_aggressive_multiplier_applied(self):
        # p=.60 @ .50: raw Kelly .20, x1.1 = .22 of $1000 balance = $220,
        # but MAX_POSITION_SIZE_USDC=100 caps it -> 200 shares @ .50.
        d = compute_order_size(p=0.60, price=0.50, balance_usdc=1000.0,
                               kelly_multiplier=1.1, cfg=self.cfg)
        self.assertTrue(d.trade)
        self.assertAlmostEqual(d.raw_kelly, 0.20)
        self.assertAlmostEqual(d.adjusted_kelly, 0.22)
        self.assertAlmostEqual(d.usdc, 100.0)
        self.assertAlmostEqual(d.shares, 200.0)

    def test_multiplier_one_is_standard_kelly(self):
        cfg = Config(max_position_size_usdc=10_000.0)
        d = compute_order_size(p=0.60, price=0.50, balance_usdc=1000.0,
                               kelly_multiplier=1.0, cfg=cfg)
        self.assertTrue(d.trade)
        self.assertAlmostEqual(d.usdc, 200.0, places=1)  # 0.20 * 1000 (2dp share rounding)

    def test_never_exceeds_balance(self):
        cfg = Config(max_position_size_usdc=10_000.0)
        # Huge edge, tiny price: raw Kelly ~0.99, x1.3 clamps adj to 1.0,
        # so size == balance, never more.
        d = compute_order_size(p=0.99, price=0.05, balance_usdc=250.0,
                               kelly_multiplier=1.3, cfg=cfg)
        self.assertTrue(d.trade)
        self.assertLessEqual(d.usdc, 250.0)

    def test_no_edge_no_trade(self):
        d = compute_order_size(p=0.40, price=0.50, balance_usdc=1000.0,
                               kelly_multiplier=1.1, cfg=self.cfg)
        self.assertFalse(d.trade)

    def test_below_venue_minimum_no_trade(self):
        # Real edge (p=0.95 @ 0.90 -> raw Kelly 0.50) but a tiny balance
        # makes the Kelly size fall below the 5-share venue minimum.
        d = compute_order_size(p=0.95, price=0.90, balance_usdc=3.0,
                               kelly_multiplier=1.1, cfg=self.cfg)
        self.assertFalse(d.trade)
        self.assertIn("minimum", d.reason)


if __name__ == "__main__":
    unittest.main()
