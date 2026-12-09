"""Class 9 stop-execution rewrite (2026-10-27, QUANT_NOTES Entry #13
build note) — regression tests.

Root cause established by the backtest
(~/workspace/goals/polymarket-btc-scalping-bot/hidden_files/
stop-rewrite-backtest.py): the strategy priced stop exits off the
PRICING book (the US venue book when fresh), but the dry-run adapter
filled every order by walking the GLOBAL book only. When the two
books disagreed by >1c, a stop SELL at (US bid - 1c) found no global
bids and sat unfilled while the market collapsed — e.g. the
2026-10-27 18:45 window: first signal limit 0.689, filled 97s later
at 0.37 (persistence 108.85s). Post-recalibration stop drag was
$1,803.24 over 140 stops (mean $12.88/stop), 80% of it in the >20s
persistence tail.

The rewrite:
  (1) DryRunAdapter SELLs walk the pricing book when it is fresh
      for the token (BUYs unchanged — entry fill realism is a
      separate quant question).
  (2) Dry-run stop placements are single-active: a second stop SELL
      for a token with an unresolved SELL is deferred (live already
      defers via the gateway). force_close / capture exits are never
      deferred — exits stay un-blockable (Class 6 lesson).
  (3) Deep-limit fallback: a stop still unfilled 20s after its first
      signal re-prices to (current bid - 10c, floor 0.01).
The stop RULE is unchanged: STOP_LOSS_CENTS=10, persistence 12s.
"""

import asyncio
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from book import BookCache
from bot import Bot
from config import Config
from discovery import MarketWindow
from execution import DryRunAdapter, OrderResult
from reporting import Reporter
from strategy import Signal

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


def _window():
    now = datetime.now(timezone.utc)
    return MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=now - timedelta(seconds=300),
        window_end=now + timedelta(seconds=600),
        tick_size=0.001, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )


def _book_with(bids, asks=()):
    cache = BookCache()
    book = cache.register(UP)
    book.apply_snapshot(
        [{"price": p, "size": s} for p, s in bids],
        [{"price": p, "size": s} for p, s in asks])
    return cache


def _stop_signal(limit=0.689, bid=0.699, rule="stop_loss"):
    return Signal(
        kind="SELL", label="UP", token_id=UP, limit_price=limit,
        shares=140.84, usdc=140.84 * limit, fair=0.515, edge_cents=0.0,
        reason="stop-loss: fair 0.515 <= entry 0.720 - 10c, sustained 12.0s",
        exit_rule=rule, exit_persistence_seconds=12.0,
        exit_threshold=0.62, exit_bid_price=bid,
    )


class TestPricingBookFill(unittest.TestCase):
    """(1) SELLs fill against the pricing book when it is fresh."""

    def test_sell_fills_from_pricing_book_not_global(self):
        async def run():
            cfg = Config()
            cfg.paper_fill_model = "legacy"  # Class 9 tests pin the legacy fill model (Phase 1)
            # Global book: only a 0.37 bid — the old code walked this
            # and the 0.689 stop limit found nothing.
            glob = _book_with(bids=[(0.37, 500.0)])
            # Pricing (US) book: best bid 0.699, the book the exit
            # was priced from.
            pricing = _book_with(bids=[(0.699, 500.0)])
            adapter = DryRunAdapter(cfg, glob, pricing_cache=pricing)
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="SELL", limit_price=0.689, shares=140.84)
            self.assertEqual(res.status, "filled")
            self.assertAlmostEqual(res.filled_shares, 140.84)
            self.assertAlmostEqual(res.avg_price, 0.699)

        asyncio.run(run())

    def test_sell_without_pricing_book_keeps_old_behaviour(self):
        """No pricing cache wired (e.g. a passed-in adapter): the
        0.689 limit finds no global bids and stays open — the exact
        pre-fix behaviour, preserved as the control case."""
        async def run():
            cfg = Config()
            cfg.paper_fill_model = "legacy"  # Class 9 tests pin the legacy fill model (Phase 1)
            glob = _book_with(bids=[(0.37, 500.0)])
            adapter = DryRunAdapter(cfg, glob)
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="SELL", limit_price=0.689, shares=140.84)
            self.assertEqual(res.status, "open")
            self.assertAlmostEqual(res.filled_shares, 0.0)

        asyncio.run(run())

    def test_sell_falls_back_to_global_when_pricing_book_stale(self):
        async def run():
            cfg = Config()
            cfg.paper_fill_model = "legacy"  # Class 9 tests pin the legacy fill model (Phase 1)
            glob = _book_with(bids=[(0.37, 500.0)])
            pricing = _book_with(bids=[(0.699, 500.0)])
            # Age the pricing snapshot past US_BOOK_STALE_SECONDS.
            pricing.get(UP).last_update_ts = (
                time.time() - cfg.us_book_stale_seconds - 60.0)
            adapter = DryRunAdapter(cfg, glob, pricing_cache=pricing)
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="SELL", limit_price=0.689, shares=140.84)
            self.assertEqual(res.status, "open")
            self.assertAlmostEqual(res.filled_shares, 0.0)
            # A limit the global book CAN meet still fills from it.
            res2 = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="SELL", limit_price=0.37, shares=10.0)
            self.assertAlmostEqual(res2.filled_shares, 10.0)
            self.assertAlmostEqual(res2.avg_price, 0.37)

        asyncio.run(run())

    def test_buy_still_uses_global_book(self):
        """BUY fills are deliberately unchanged by this rewrite."""
        async def run():
            cfg = Config()
            cfg.paper_fill_model = "legacy"  # Class 9 tests pin the legacy fill model (Phase 1)
            glob = _book_with(bids=[(0.37, 500.0)], asks=[(0.40, 500.0)])
            pricing = _book_with(bids=[(0.699, 500.0)], asks=[(0.30, 500.0)])
            adapter = DryRunAdapter(cfg, glob, pricing_cache=pricing)
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="BUY", limit_price=0.40, shares=10.0)
            self.assertAlmostEqual(res.filled_shares, 10.0)
            # Global ask, not the pricing book's 0.30 ask.
            self.assertAlmostEqual(res.avg_price, 0.40)

        asyncio.run(run())

    def test_108s_case_would_have_filled_near_threshold(self):
        """The 2026-10-27 18:45 window in miniature: US bid 0.699 /
        global bid 0.37, stop limit 0.689, threshold 0.62. Old code:
        0 filled for 97s, eventual fill 0.37. New code: fills at
        0.699 — above the 0.62 threshold, near the first signal."""
        async def run():
            cfg = Config()
            cfg.paper_fill_model = "legacy"  # Class 9 tests pin the legacy fill model (Phase 1)
            glob = _book_with(bids=[(0.37, 500.0)])
            pricing = _book_with(bids=[(0.699, 500.0)])
            adapter = DryRunAdapter(cfg, glob, pricing_cache=pricing)
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="SELL", limit_price=0.689, shares=140.84)
            self.assertAlmostEqual(res.filled_shares, 140.84)
            self.assertGreaterEqual(res.avg_price, 0.62)
            self.assertAlmostEqual(res.avg_price, 0.699)

        asyncio.run(run())


class _RecordingAdapter:
    """Stub adapter: records placements, never fills (orders stay
    open) so the deferral / fallback paths can be observed."""

    def __init__(self):
        self.placements = []

    async def place_limit_order(self, *, window, label, instrument_id,
                                side, limit_price, shares):
        self.placements.append({
            "side": side, "limit_price": limit_price, "shares": shares,
        })
        return OrderResult(order_id=f"stub-{len(self.placements)}",
                           status="open", filled_shares=0.0)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled",
                           filled_shares=0.0)

    async def get_available_balance(self):
        return 1000.0


def _make_bot(tmpdir):
    cfg = Config()
    cfg.paper_fill_model = "legacy"  # Class 9 tests pin the legacy fill model (Phase 1)
    adapter = _RecordingAdapter()
    bot = Bot(cfg, adapter=adapter, reporter=Reporter(tmpdir))
    bot.window = _window()
    bot.strategy.apply_buy_fill(UP, "UP", 140.84, 0.72, 100_300.0,
                                time.time())
    return bot, adapter


async def _cancel_pending(bot):
    for task in list(bot._tasks):
        task.cancel()
    if bot._tasks:
        await asyncio.gather(*bot._tasks, return_exceptions=True)


class TestSingleActiveStopOrder(unittest.TestCase):
    """(2) Duplicate stop placements are suppressed while one stop
    order for the token is unresolved; force_close is never blocked."""

    def test_duplicate_stop_suppressed_while_open(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                try:
                    bot._first_exit_signal = {
                        "ts": time.time(), "exit_rule": "stop_loss",
                        "price": 0.689}
                    await bot._execute(_stop_signal(), spot=100_300.0)
                    self.assertEqual(len(adapter.placements), 1)
                    self.assertEqual(len(bot._open_orders), 1)
                    # Second tick, same stop signal: no new placement.
                    await bot._execute(_stop_signal(), spot=100_300.0)
                    self.assertEqual(len(adapter.placements), 1)
                    self.assertEqual(len(bot._open_orders), 1)
                finally:
                    await _cancel_pending(bot)

        asyncio.run(run())

    def test_force_close_never_deferred(self):
        """Class 6 lesson: exits stay un-blockable. A force-close
        SELL places even while a stop order is unresolved."""
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                try:
                    bot._first_exit_signal = {
                        "ts": time.time(), "exit_rule": "stop_loss",
                        "price": 0.689}
                    await bot._execute(_stop_signal(), spot=100_300.0)
                    self.assertEqual(len(adapter.placements), 1)
                    fc = _stop_signal(limit=0.37, bid=0.38,
                                      rule="force_close")
                    await bot._execute(fc, spot=100_300.0)
                    self.assertEqual(len(adapter.placements), 2)
                    self.assertAlmostEqual(
                        adapter.placements[1]["limit_price"], 0.37)
                finally:
                    await _cancel_pending(bot)

        asyncio.run(run())

    def test_capture_not_deferred_by_open_stop(self):
        """A capture exit also places while a stop order is open —
        the deferral gates stop re-placement only, never exits."""
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                try:
                    bot._first_exit_signal = {
                        "ts": time.time(), "exit_rule": "stop_loss",
                        "price": 0.689}
                    await bot._execute(_stop_signal(), spot=100_300.0)
                    cap = _stop_signal(limit=0.97, bid=0.98,
                                       rule="take_profit")
                    cap.exit_is_capture = True
                    await bot._execute(cap, spot=100_300.0)
                    self.assertEqual(len(adapter.placements), 2)
                finally:
                    await _cancel_pending(bot)

        asyncio.run(run())


class TestStopFallbackReprice(unittest.TestCase):
    """(3) After STOP_FALLBACK_SECONDS unfilled, the stop re-prices
    to a deep marketable limit (bid - 10c, floor 0.01)."""

    def test_fallback_fires_after_20s_unfilled(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                try:
                    bot._first_exit_signal = {
                        "ts": time.time() - 25.0, "exit_rule": "stop_loss",
                        "price": 0.689}
                    sig = _stop_signal(limit=0.54, bid=0.55)
                    await bot._execute(sig, spot=100_300.0)
                    self.assertEqual(len(adapter.placements), 1)
                    # 0.55 - 0.10 = 0.45, not the bid-1c 0.54.
                    self.assertAlmostEqual(
                        adapter.placements[0]["limit_price"], 0.45)
                finally:
                    await _cancel_pending(bot)

        asyncio.run(run())

    def test_no_fallback_before_20s(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                try:
                    bot._first_exit_signal = {
                        "ts": time.time(), "exit_rule": "stop_loss",
                        "price": 0.689}
                    sig = _stop_signal(limit=0.54, bid=0.55)
                    await bot._execute(sig, spot=100_300.0)
                    self.assertAlmostEqual(
                        adapter.placements[0]["limit_price"], 0.54)
                finally:
                    await _cancel_pending(bot)

        asyncio.run(run())

    def test_fallback_never_below_floor(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                try:
                    bot._first_exit_signal = {
                        "ts": time.time() - 60.0, "exit_rule": "stop_loss",
                        "price": 0.689}
                    sig = _stop_signal(limit=0.07, bid=0.08)
                    await bot._execute(sig, spot=100_300.0)
                    self.assertAlmostEqual(
                        adapter.placements[0]["limit_price"], 0.01)
                finally:
                    await _cancel_pending(bot)

        asyncio.run(run())

    def test_fallback_only_for_stop_loss(self):
        """A stale first signal must not re-price a capture exit."""
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                try:
                    bot._first_exit_signal = {
                        "ts": time.time() - 60.0, "exit_rule": "stop_loss",
                        "price": 0.689}
                    cap = _stop_signal(limit=0.97, bid=0.98,
                                       rule="take_profit")
                    await bot._execute(cap, spot=100_300.0)
                    self.assertAlmostEqual(
                        adapter.placements[0]["limit_price"], 0.97)
                finally:
                    await _cancel_pending(bot)

        asyncio.run(run())


class TestStopRewriteConfig(unittest.TestCase):
    def test_defaults(self):
        cfg = Config()
        cfg.paper_fill_model = "legacy"  # Class 9 tests pin the legacy fill model (Phase 1)
        self.assertEqual(cfg.stop_loss_cents, 10.0)
        self.assertEqual(cfg.exit_persistence_seconds, 12.0)
        self.assertEqual(cfg.stop_fallback_seconds, 20.0)
        self.assertEqual(cfg.stop_fallback_depth_cents, 10.0)


if __name__ == "__main__":
    unittest.main()
