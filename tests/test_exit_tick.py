"""Phase 2.5 (prompt 01): exit limit prices are rounded to the
window's tick_size (entries already were). The old code hardcoded
a 0.001 tick, producing off-tick exit limits on 0.01-tick windows.
"""

import os
import sys
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Config
from discovery import MarketWindow
from greed import GreedScaler
from strategy import Position, Strategy

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


class _Book:
    def __init__(self, bid, ask):
        self._bid = bid
        self._ask = ask

    def best_bid(self):
        return (self._bid, 500.0) if self._bid else None

    def best_ask(self):
        return (self._ask, 500.0) if self._ask else None


class ExitTickTests(unittest.TestCase):
    def _force_close_signal(self, tick_size):
        cfg = Config()
        strategy = Strategy(cfg, GreedScaler(cfg))
        now = datetime.now(timezone.utc)
        window = MarketWindow(
            slug="btc-updown-15m-test", title="test",
            condition_id="0xtest", up_token_id=UP, down_token_id=DOWN,
            window_start=now - timedelta(seconds=895),
            window_end=now + timedelta(seconds=5),  # tau ~5 <= 10
            tick_size=tick_size, min_order_size=5.0, neg_risk=False,
            strike=100_000.0, strike_source="test")
        strategy.position = Position(UP, "UP", 10.0, 0.50, 100_000.0,
                                     time.time())
        return strategy.evaluate(
            now_ts=now.timestamp(), window=window,
            up_book=_Book(0.437, 0.44), down_book=_Book(0.56, 0.57),
            spot=100_000.0, sigma_per_sec=0.0002, momentum_z=0.0,
            balance_usdc=1000.0)

    def test_exit_limit_on_window_tick_001(self):
        sig = self._force_close_signal(0.01)
        self.assertIsNotNone(sig)
        self.assertEqual(sig.exit_rule, "force_close")
        # bid 0.437 - slippage 0.01 = 0.427 -> floor to the 0.01
        # tick grid = 0.42 (old hardcoded-0.001 code gave 0.427).
        self.assertAlmostEqual(sig.limit_price, 0.42, places=9)
        self.assertAlmostEqual(sig.limit_price / 0.01,
                               round(sig.limit_price / 0.01), places=6)

    def test_exit_limit_fine_tick_unchanged(self):
        sig = self._force_close_signal(0.001)
        self.assertIsNotNone(sig)
        self.assertAlmostEqual(sig.limit_price, 0.427, places=9)


if __name__ == "__main__":
    unittest.main()
