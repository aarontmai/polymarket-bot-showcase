"""Post-mortem integrity for the DEFERRED-FILL path (meta-cognition).

On Polymarket US the common live fill pattern is: place -> read-back
pending/failed -> OrderResult(status=open, filled=0) -> the fill only
surfaces at the TTL cancel read. Before the fix, the post-mortem entry
record was created in Bot._execute from the PLACE-TIME result only, so
deferred-fill trades got no entry record, no entry event, and no
learning post-mortem at all (2026-10-17 audit: 2 trade_postmortem
records vs 44 venue_divergence notes in learning.jsonl, only 1 with
populated counterfactuals). The record is now created at
fill-application time (Bot._note_entry_fill, from _apply_fill_delta).

These tests simulate a normal window on the deferred path end to end:
deferred BUY fill via TTL cancel -> exit close (and, in the second
test, settlement) -> window roll -> a FULLY populated post-mortem.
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
from execution import OrderResult
from reporting import Reporter
from strategy import Signal

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


class DeferredFillAdapter:
    """Mirrors the US adapter's read-back-failure pattern: BUYs return
    open/filled=0 at place time (unconfirmed); the fill total only
    becomes known at the cancel read. SELLs fill immediately."""

    LIVE_IMPLEMENTED = False

    def __init__(self):
        self.orders = {}
        self.settled = []

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        oid = f"def-{len(self.orders) + 1}"
        self.orders[oid] = {"side": side, "shares": shares,
                            "limit_price": limit_price}
        if side == "BUY":
            return OrderResult(order_id=oid, status="open",
                               filled_shares=0.0, avg_price=0.0,
                               confirmed=False,
                               message="read-back failed; TTL will reconcile")
        return OrderResult(order_id=oid, status="filled",
                           filled_shares=shares, avg_price=limit_price)

    async def cancel_order(self, order_id):
        o = self.orders[order_id]
        return OrderResult(order_id=order_id, status="cancelled",
                           filled_shares=o["shares"],
                           avg_price=o["limit_price"])

    async def get_available_balance(self):
        return 1000.0

    async def settle_position(self, position, won):
        self.settled.append((position.label, won))


def make_window() -> MarketWindow:
    start = datetime.now(timezone.utc) - timedelta(seconds=300)
    return MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )


def make_bot(tmp: str) -> Bot:
    cfg = Config()
    cfg.dry_run = True
    cfg.order_ttl_seconds = 0.05  # fast TTL so the deferred fill lands
    bot = Bot(cfg, adapter=DeferredFillAdapter(), reporter=Reporter(tmp),
              state_path=os.path.join(tmp, "state.json"))
    # Phase 2 gates (prompt 01): entries require fresh US books
    # for both legs — seed them so this file's own subject is
    # exercised, not the gate.
    for _tok in (UP, DOWN):
        bot.us_book_cache.register(_tok).apply_snapshot(
            [{"price": 0.54, "size": 500.0}],
            [{"price": 0.55, "size": 500.0}])
    return bot


def read_learning(tmp: str) -> list:
    path = os.path.join(tmp, "learning.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


def buy_signal() -> Signal:
    return Signal(kind="BUY", label="UP", token_id=UP, limit_price=0.41,
                  shares=100.0, usdc=41.0, fair=0.80, edge_cents=39.0,
                  reason="ask 0.400 < fair 0.800 by 39.0c", ask_price=0.40)


class TestDeferredFillPostMortem(unittest.TestCase):
    def test_deferred_fill_then_exit_close_writes_full_postmortem(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_bot(tmp)
                bot.window = make_window()
                await bot._execute(buy_signal(), spot=100_300.0)
                # Deferred: nothing applied at place time.
                self.assertIsNone(bot.strategy.position)
                self.assertIsNone(bot._open_trade)
                # TTL cancel read lands the fill.
                await asyncio.sleep(0.3)
                self.assertIsNotNone(bot.strategy.position)
                self.assertAlmostEqual(bot.strategy.position.shares, 100.0)
                self.assertAlmostEqual(bot.strategy.position.entry_price,
                                       0.41)
                # THE fix: the entry record now exists, fully populated.
                self.assertIsNotNone(bot._open_trade)
                entry = bot._open_trade["entry"]
                self.assertAlmostEqual(entry["price"], 0.41)
                self.assertAlmostEqual(entry["shares"], 100.0)
                self.assertAlmostEqual(entry["fair_value"], 0.80)
                self.assertAlmostEqual(entry["slippage_vs_ask"], 0.01)
                # An entry EVENT was emitted for watchers, too.
                with open(os.path.join(tmp, "events.jsonl"),
                          encoding="utf-8") as fh:
                    events = [json.loads(x) for x in fh if x.strip()]
                self.assertTrue(any(e["event"] == "entry"
                                    for e in events))
                # Model produced an exit signal (captured as _tick does),
                # then the exit executes and closes the position.
                bot._first_exit_signal = {"ts": time.time(),
                                          "reason": "take_profit",
                                          "price": 0.70}
                sell = Signal(kind="SELL", label="UP", token_id=UP,
                              limit_price=0.74, shares=100.0, usdc=74.0,
                              fair=0.60, edge_cents=14.0,
                              reason="take-profit: bid 0.740 >= fair 0.600")
                await bot._execute(sell, spot=100_300.0)
                self.assertIsNone(bot.strategy.position)
                self.assertEqual(len(bot._pending_learning), 1)
                await bot._roll_window(final_spot=100_500.0)  # UP wins
                records = [r for r in read_learning(tmp)
                           if r.get("record") == "trade_postmortem"]
                self.assertEqual(len(records), 1)
                rec = records[0]
                self.assertAlmostEqual(rec["entry"]["price"], 0.41)
                self.assertAlmostEqual(rec["entry"]["shares"], 100.0)
                self.assertAlmostEqual(rec["entry"]["fair_value"], 0.80)
                self.assertEqual(rec["exit"]["reason"], "take_profit")
                self.assertAlmostEqual(rec["exit"]["realized_pnl_usdc"],
                                       33.0)
                cf = rec["counterfactuals"]
                self.assertEqual(cf["window_outcome"], "UP")
                self.assertAlmostEqual(
                    cf["pnl_if_held_to_settlement_usdc"], 59.0)
                self.assertAlmostEqual(
                    cf["pnl_if_first_exit_signal_usdc"], 29.0)
                self.assertIs(cf["fair_on_right_side"], True)

        asyncio.run(run())

    def test_deferred_fill_held_to_settlement_writes_full_postmortem(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_bot(tmp)
                bot.window = make_window()
                await bot._execute(buy_signal(), spot=100_300.0)
                await asyncio.sleep(0.3)
                self.assertIsNotNone(bot._open_trade)
                # The model DID produce an exit signal late in the
                # window (force-close) but it never executed; the
                # position rides to settlement and loses (DOWN wins).
                bot._first_exit_signal = {"ts": time.time(),
                                          "reason": "force_close",
                                          "price": 0.05}
                await bot._roll_window(final_spot=99_500.0)  # DOWN wins
                records = [r for r in read_learning(tmp)
                           if r.get("record") == "trade_postmortem"]
                self.assertEqual(len(records), 1)
                rec = records[0]
                self.assertEqual(rec["exit"]["reason"], "settlement")
                self.assertAlmostEqual(rec["exit"]["realized_pnl_usdc"],
                                       -41.0)
                cf = rec["counterfactuals"]
                self.assertEqual(cf["window_outcome"], "DOWN")
                self.assertAlmostEqual(
                    cf["pnl_if_held_to_settlement_usdc"], -41.0)
                self.assertAlmostEqual(
                    cf["pnl_if_first_exit_signal_usdc"], -36.0)
                self.assertIs(cf["fair_on_right_side"], False)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
