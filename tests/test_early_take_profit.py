"""Early take-profit (the operator's tuning, 2026-10-17): a position up at
least TAKE_PROFIT_MIN_RETURN (default +25%) over its entry basis banks
early — reason take_profit_early — ONLY when its remaining edge
(fair - bid) has fallen below the greed scaler's current effective
margin (no strong reason to hold). A fat remaining edge keeps the
position open; below the return threshold nothing fires. The return
is measured against Position.entry_price, which for live positions IS
the venue-adopted avgPx basis.

Offline; books are stubs, fair values are set via spot (same z-score
inversion as test_confidence_floor).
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

from bot import Bot, _classify_exit_reason
from config import Config
from discovery import MarketWindow
from execution import OrderResult
from gateway import ExecutionGateway
from greed import GreedScaler
from reporting import Reporter
from strategy import Position, Signal, Strategy
from tests.test_confidence_floor import _Book, make_window, spot_for_fair_up


def make_cfg():
    """Config for early-TP tests: the take-profit paths are DISABLED
    by default since the 2026-10-20 optimal-hold change, so these
    tests of the (kept) code path opt back in explicitly;
    calibration is pinned OFF (lambda=1.0) because the scenarios pin
    exact raw model fair values."""
    cfg = Config()
    cfg.take_profit_enabled = True
    cfg.fair_calibration_lambda = 1.0
    return cfg


UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
SIGMA = 0.0002


def evaluate_exit(cfg, *, position, fair_up, up_bid, down_bid):
    strategy = Strategy(cfg, GreedScaler(cfg))
    strategy.position = position
    return strategy.evaluate(
        now_ts=time.time(), window=make_window(),
        up_book=_Book(bid=up_bid), down_book=_Book(bid=down_bid),
        spot=spot_for_fair_up(fair_up), sigma_per_sec=SIGMA,
        momentum_z=0.0, balance_usdc=1000.0,
    )


def up_position(entry=0.40, shares=100.0) -> Position:
    return Position(token_id=UP, label="UP", shares=shares,
                    entry_price=entry, entry_spot=100_000.0,
                    opened_ts=time.time())


class TestEarlyTakeProfit(unittest.TestCase):
    def test_fires_at_plus26_with_thin_remaining_edge(self):
        cfg = make_cfg()
        # Entry 0.40, bid 0.504 -> +26.0%. fair 0.51 -> remaining edge
        # 0.6c, well under the ~2c effective margin -> bank it.
        signal = evaluate_exit(cfg, position=up_position(), fair_up=0.51,
                               up_bid=0.504, down_bid=0.48)
        self.assertIsNotNone(signal)
        self.assertEqual(signal.kind, "SELL")
        self.assertIn("take-profit-early", signal.reason)
        self.assertAlmostEqual(signal.exit_return, 0.26, places=2)
        self.assertAlmostEqual(signal.exit_remaining_edge_cents, 0.6,
                               places=1)

    def test_does_not_fire_at_plus26_with_fat_remaining_edge(self):
        cfg = make_cfg()
        # Same +26% mark, but fair 0.66 -> remaining edge 15.6c: the
        # model still sees plenty of reason to hold.
        signal = evaluate_exit(cfg, position=up_position(), fair_up=0.66,
                               up_bid=0.504, down_bid=0.33)
        self.assertIsNone(signal)

    def test_does_not_fire_at_plus10_even_with_thin_edge(self):
        cfg = make_cfg()
        # Bid 0.44 -> +10% only; fair 0.445 -> remaining edge 0.5c
        # (thin) — below the +25% return threshold, so no early bank.
        signal = evaluate_exit(cfg, position=up_position(), fair_up=0.445,
                               up_bid=0.44, down_bid=0.54)
        self.assertIsNone(signal)

    def test_threshold_is_configurable(self):
        cfg = make_cfg()
        cfg.take_profit_min_return = 0.30
        signal = evaluate_exit(cfg, position=up_position(), fair_up=0.51,
                               up_bid=0.504, down_bid=0.48)
        self.assertIsNone(signal)  # +26% < +30% threshold now

    def test_uses_venue_adopted_entry_price(self):
        # Live merged position: the gateway adopts the venue's net
        # (DOWN 100 sh; the venue reports avgPx in the held leg's
        # own terms — leg entry basis 0.40, cost $40). The early-TP
        # return must be measured against THAT basis.
        cfg = make_cfg()
        gateway = ExecutionGateway(cfg)
        adopted = gateway.adopt(
            {"net": -100.0, "avg_px": 0.40, "cost": 40.0},
            up_token_id=UP, down_token_id=DOWN,
            entry_spot=100_000.0, now=time.time())
        self.assertIsNotNone(adopted)
        self.assertEqual(adopted.label, "DOWN")
        self.assertAlmostEqual(adopted.entry_price, 0.40)
        # DOWN bid 0.504 -> +26% over the adopted basis; fair_down
        # 0.51 (fair_up 0.49) -> remaining edge 0.6c -> fires.
        signal = evaluate_exit(cfg, position=adopted, fair_up=0.49,
                               up_bid=0.48, down_bid=0.504)
        self.assertIsNotNone(signal)
        self.assertEqual(signal.label, "DOWN")
        self.assertIn("take-profit-early", signal.reason)
        self.assertAlmostEqual(signal.exit_return, 0.26, places=2)

    def test_classifier_prefers_early_over_plain_take_profit(self):
        self.assertEqual(
            _classify_exit_reason(
                "take-profit-early: return 26.0% >= 25% min"),
            "take_profit_early")
        self.assertEqual(
            _classify_exit_reason("take-profit: bid 0.740 >= fair 0.600"),
            "take_profit")


class _ImmediateAdapter:
    LIVE_IMPLEMENTED = False

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        return OrderResult(order_id=f"imm-{side}", status="filled",
                           filled_shares=shares, avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return 1000.0

    async def settle_position(self, position, won):
        pass


class TestEarlyTakeProfitReporting(unittest.TestCase):
    def test_exit_event_and_postmortem_carry_the_figures(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                cfg = make_cfg()
                cfg.dry_run = True
                bot = Bot(cfg, adapter=_ImmediateAdapter(),
                          reporter=Reporter(tmp),
                          state_path=os.path.join(tmp, "state.json"))
                start = datetime.now(timezone.utc) - timedelta(seconds=300)
                bot.window = MarketWindow(
                    slug="btc-updown-15m-test", title="test",
                    condition_id="0xtest", up_token_id=UP,
                    down_token_id=DOWN, window_start=start,
                    window_end=start + timedelta(seconds=900),
                    tick_size=0.01, min_order_size=5.0, neg_risk=False,
                    strike=100_000.0, strike_source="test")
                # Phase 2 gates (prompt 01): seed fresh US books.
                for _tok in (UP, DOWN):
                    bot.us_book_cache.register(_tok).apply_snapshot(
                        [{"price": 0.54, "size": 500.0}],
                        [{"price": 0.55, "size": 500.0}])
                buy = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.40, shares=100.0, usdc=40.0,
                             fair=0.80, edge_cents=40.0, reason="entry",
                             ask_price=0.40)
                await bot._execute(buy, spot=100_300.0)
                bot._first_exit_signal = {"ts": time.time(),
                                          "reason": "take_profit_early",
                                          "price": 0.50}
                sell = Signal(
                    kind="SELL", label="UP", token_id=UP, limit_price=0.504,
                    shares=100.0, usdc=50.4, fair=0.51, edge_cents=-0.6,
                    reason=("take-profit-early: return 26.0% >= 25% min, "
                            "remaining edge 0.60c < effective margin 2.02c"),
                    exit_return=0.26, exit_remaining_edge_cents=0.6)
                await bot._execute(sell, spot=100_300.0)
                await bot._roll_window(final_spot=100_500.0)
                with open(os.path.join(tmp, "events.jsonl"),
                          encoding="utf-8") as fh:
                    events = [json.loads(x) for x in fh if x.strip()]
                exits = [e for e in events if e["event"] == "exit"]
                self.assertTrue(exits)
                self.assertEqual(exits[-1]["reason"], "take_profit_early")
                self.assertAlmostEqual(exits[-1]["return_at_exit"], 0.26)
                self.assertAlmostEqual(
                    exits[-1]["remaining_edge_cents"], 0.6)
                with open(os.path.join(tmp, "learning.jsonl"),
                          encoding="utf-8") as fh:
                    records = [json.loads(x) for x in fh if x.strip()]
                pm = [r for r in records
                      if r.get("record") == "trade_postmortem"]
                self.assertEqual(len(pm), 1)
                self.assertEqual(pm[0]["exit"]["reason"],
                                 "take_profit_early")
                self.assertAlmostEqual(pm[0]["exit"]["return_at_exit"],
                                       0.26)
                self.assertAlmostEqual(
                    pm[0]["exit"]["remaining_edge_cents"], 0.6)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
