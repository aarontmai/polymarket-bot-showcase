"""Phase 2.1-2.3 (prompt 01): entry gates.

2.1 entries require the US book for BOTH legs (entry_skip_book_source)
2.2 entries blocked when strike_source is spot_snapshot_late
    (entry_skip_strike)
2.3 entries blocked when the leg's US book age exceeds
    ENTRY_MAX_BOOK_AGE_SECONDS (entry_skip_book_age)
Exits are never gated. Dry-run mirrors live.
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
from strategy import Position, Signal

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


class _CountingAdapter:
    LIVE_IMPLEMENTED = True

    def __init__(self):
        self.placed = []
        self.latency = None

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        self.placed.append(side)
        return OrderResult(order_id="stub-1", status="filled",
                           filled_shares=shares, avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled",
                           filled_shares=0.0)

    async def get_available_balance(self):
        return 1000.0

    async def get_market_position(self, slug):
        return {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
                "avg_px": 0.0, "cost": 0.0, "realized": 0.0}


def _make_bot(tmp, *, dry_run=True, strike_source="metadata",
              us_age=0.0, seed_us=True):
    cfg = Config()
    cfg.dry_run = dry_run
    adapter = _CountingAdapter()
    bot = Bot(cfg, adapter=adapter, reporter=Reporter(tmp),
              state_path=os.path.join(tmp, "state.json"))
    now = datetime.now(timezone.utc)
    bot.window = MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=now - timedelta(seconds=300),
        window_end=now + timedelta(seconds=600),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source=strike_source)
    if seed_us:
        for tok in (UP, DOWN):
            book = bot.us_book_cache.register(tok)
            book.apply_snapshot([{"price": 0.54, "size": 500.0}],
                                [{"price": 0.55, "size": 500.0}])
            if us_age:
                book.last_update_ts = time.time() - us_age
    else:
        for tok in (UP, DOWN):
            bot.book_cache.register(tok).apply_snapshot(
                [{"price": 0.54, "size": 500.0}],
                [{"price": 0.55, "size": 500.0}])
    bot.gateway.begin_window(bot.window.slug, None)
    return bot, adapter


def _buy():
    return Signal(kind="BUY", label="UP", token_id=UP, limit_price=0.56,
                  shares=10.0, usdc=5.6, fair=0.85, edge_cents=30.0,
                  reason="test", ask_price=0.55)


def _events(tmp):
    path = os.path.join(tmp, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path) as fh:
        return [json.loads(line) for line in fh if line.strip()]


class EntryGateTests(unittest.TestCase):
    def test_global_book_blocks_entry_2_1(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp, seed_us=False)
                await bot._execute(_buy(), spot=100_000.0)
                await bot._execute(_buy(), spot=100_000.0)
                self.assertEqual(adapter.placed, [])
                skips = [e for e in _events(tmp)
                         if e["event"] == "entry_skip_book_source"]
                self.assertEqual(len(skips), 1)  # deduped per window+leg
                self.assertEqual(skips[0]["source"], "global")
        asyncio.run(run())

    def test_late_strike_blocks_entry_2_2(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(
                    tmp, strike_source="spot_snapshot_late")
                await bot._execute(_buy(), spot=100_000.0)
                self.assertEqual(adapter.placed, [])
                skips = [e for e in _events(tmp)
                         if e["event"] == "entry_skip_strike"]
                self.assertEqual(len(skips), 1)
                self.assertEqual(skips[0]["strike_source"],
                                 "spot_snapshot_late")
        asyncio.run(run())

    def test_aged_us_book_blocks_entry_2_3(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                # 10 s old: fresh enough to be the pricing source
                # (12 s stale bound) but too old to enter on (3 s).
                bot, adapter = _make_bot(tmp, us_age=10.0)
                await bot._execute(_buy(), spot=100_000.0)
                self.assertEqual(adapter.placed, [])
                skips = [e for e in _events(tmp)
                         if e["event"] == "entry_skip_book_age"]
                self.assertEqual(len(skips), 1)
                self.assertGreater(skips[0]["book_age_seconds"], 3.0)
        asyncio.run(run())

    def test_fresh_us_book_and_good_strike_allow_entry(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                await bot._execute(_buy(), spot=100_000.0)
                self.assertEqual(adapter.placed, ["BUY"])
        asyncio.run(run())

    def test_exits_never_gated(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp, seed_us=False)
                bot.strategy.position = Position(
                    UP, "UP", 10.0, 0.50, 100_000.0, time.time())
                sell = Signal(kind="SELL", label="UP", token_id=UP,
                              limit_price=0.60, shares=10.0, usdc=6.0,
                              fair=0.90, edge_cents=10.0,
                              reason="take-profit: test",
                              exit_rule="take_profit")
                await bot._execute(sell, spot=100_000.0)
                self.assertEqual(adapter.placed, ["SELL"])
        asyncio.run(run())

    def test_live_mode_also_gated(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp, dry_run=False, seed_us=False)
                await bot._execute(_buy(), spot=100_000.0)
                self.assertEqual(adapter.placed, [])
                skips = [e for e in _events(tmp)
                         if e["event"] == "entry_skip_book_source"]
                self.assertEqual(len(skips), 1)
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
