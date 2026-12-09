"""Regression test for the bot-level fill-application bug found live on
2026-10-17: _OpenOrderState initialized `applied_filled` to the order's
already-filled shares, so _apply_fill_delta always computed a delta of 0,
the strategy position never opened, and the bot re-entered (and the dry-run
adapter filled) the same signal every 0.25s tick until the simulated cash
was drained.

This test drives Bot._execute with a stub adapter — the path the offline
strategy/adapter integration test does not cover.
"""

import asyncio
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


class _StubAdapter:
    LIVE_IMPLEMENTED = False

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        return OrderResult(order_id="stub-1", status="filled",
                           filled_shares=shares, avg_price=0.40)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled",
                           filled_shares=0.0)

    async def get_available_balance(self):
        return 1000.0


def _make_bot(tmpdir: str) -> Bot:
    cfg = Config()
    bot = Bot(cfg, adapter=_StubAdapter(), reporter=Reporter(tmpdir))
    now = datetime.now(timezone.utc)
    bot.window = MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=now - timedelta(seconds=300),
        window_end=now + timedelta(seconds=600),
        tick_size=0.001, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )
    # Phase 2 gates (prompt 01): entries require fresh US books
    # for both legs — seed them so this file's own subject is
    # exercised, not the gate.
    for _tok in (UP, DOWN):
        bot.us_book_cache.register(_tok).apply_snapshot(
            [{"price": 0.54, "size": 500.0}],
            [{"price": 0.55, "size": 500.0}])
    return bot


class TestBotFillApplication(unittest.TestCase):
    def test_executed_buy_fill_opens_position(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = _make_bot(tmp)
                signal = Signal(
                    kind="BUY", label="UP", token_id=UP, limit_price=0.41,
                    shares=100.0, usdc=40.0, fair=0.73, edge_cents=33.0,
                    reason="ask 0.400 < fair 0.730 by 33.0c",
                )
                await bot._execute(signal, spot=100_300.0)
                # THE regression assertion: the fill must reach the strategy.
                self.assertIsNotNone(bot.strategy.position)
                self.assertAlmostEqual(bot.strategy.position.shares, 100.0)
                self.assertAlmostEqual(bot.strategy.position.entry_price, 0.40)
                # An entry event must have been reported.
                self.assertTrue(bot._traded_this_window)

        asyncio.run(run())

    def test_sell_fill_books_pnl_and_closes(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = _make_bot(tmp)
                bot.strategy.apply_buy_fill(UP, "UP", 100.0, 0.40, 100_300.0,
                                            time.time())
                state_signal = Signal(
                    kind="SELL", label="UP", token_id=UP, limit_price=0.73,
                    shares=100.0, usdc=74.0, fair=0.60, edge_cents=14.0,
                    reason="take-profit: bid 0.740 >= fair 0.600",
                )
                from bot import _OpenOrderState
                state = _OpenOrderState(
                    OrderResult("stub-2", "filled", 0.0, 0.0), state_signal)
                await bot._apply_fill_delta(state, 100.0, 0.74, 100_300.0)
                self.assertIsNone(bot.strategy.position)
                self.assertAlmostEqual(bot._cum_pnl, 100.0 * (0.74 - 0.40))

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
