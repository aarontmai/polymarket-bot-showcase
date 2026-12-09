"""Phase 2.6 (prompt 01): FORCE_CLOSE_ENABLED (default True — NOT
flipped) and per-window force-close cost logging.

Disabled, a position rides to settlement (no force-close signal in
the final seconds). At window roll, every force-closed trade emits
a force_close_cost event: realized vs held-to-settlement.
"""

import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot import Bot
from config import Config
from discovery import MarketWindow
from greed import GreedScaler
from reporting import Reporter
from strategy import Position, Strategy

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


class _Book:
    def __init__(self, bid, ask):
        self._bid, self._ask = bid, ask

    def best_bid(self):
        return (self._bid, 500.0) if self._bid else None

    def best_ask(self):
        return (self._ask, 500.0) if self._ask else None


def _ending_window():
    now = datetime.now(timezone.utc)
    return MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=now - timedelta(seconds=895),
        window_end=now + timedelta(seconds=5),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test")


class ForceCloseSwitchTests(unittest.TestCase):
    def test_default_is_true(self):
        self.assertTrue(Config().force_close_enabled)
        self.assertTrue(Config.from_env().force_close_enabled)

    def _evaluate(self, enabled):
        cfg = Config()
        cfg.force_close_enabled = enabled
        strategy = Strategy(cfg, GreedScaler(cfg))
        window = _ending_window()
        strategy.position = Position(UP, "UP", 10.0, 0.50, 100_000.0,
                                     time.time())
        return strategy.evaluate(
            now_ts=datetime.now(timezone.utc).timestamp(), window=window,
            up_book=_Book(0.60, 0.61), down_book=_Book(0.39, 0.40),
            spot=100_000.0, sigma_per_sec=0.0002, momentum_z=0.0,
            balance_usdc=1000.0)

    def test_enabled_force_closes(self):
        sig = self._evaluate(True)
        self.assertIsNotNone(sig)
        self.assertEqual(sig.exit_rule, "force_close")

    def test_disabled_rides_to_settlement(self):
        self.assertIsNone(self._evaluate(False))


class ForceCloseCostTests(unittest.TestCase):
    def test_cost_event_at_roll(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                cfg = Config()
                bot = Bot(cfg, reporter=Reporter(tmp),
                          state_path=os.path.join(tmp, "state.json"))
                bot.window = _ending_window()
                # A force-closed UP trade: 100 sh @ 0.40, exited at
                # 0.90 for +$50 realized. Window settles UP, so
                # holding would have paid 100*(1.0-0.40) = +$60 —
                # force-close cost = +$10.
                bot._pending_learning = [{
                    "window_slug": bot.window.slug, "leg": "UP",
                    "entry": {"shares": 100.0, "price": 0.40,
                              "fair_value": 0.80},
                    "exit": {"exit_rule": "force_close",
                             "realized_pnl_usdc": 50.0},
                    "first_exit_signal": None,
                }]
                bot._traded_this_window = True
                await bot._roll_window(final_spot=100_100.0)
                with open(os.path.join(tmp, "events.jsonl")) as fh:
                    events = [json.loads(l) for l in fh if l.strip()]
                costs = [e for e in events
                         if e["event"] == "force_close_cost"]
                self.assertEqual(len(costs), 1)
                self.assertAlmostEqual(costs[0]["realized"], 50.0)
                self.assertAlmostEqual(costs[0]["held"], 60.0)
                self.assertAlmostEqual(costs[0]["cost"], 10.0)
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
