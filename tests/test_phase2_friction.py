"""Phase 2 friction-program tests (2026-10-20, the operator: "implement
it all"): fee-aware margin, depth-aware sizing, maker-first
execution, blow-up fuses, hourly self-audit, slippage telemetry,
US-book parsing. All offline — no network, no real orders.
"""

import asyncio
import json
import math
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from book import BookCache, OrderBook
from bot import Bot, _OpenOrderState
from config import Config
from discovery import MarketWindow
from execution import DryRunAdapter, OrderResult
from greed import GreedScaler
from latency import LatencyTracker, SlippageTracker
from reporting import Reporter
from strategy import Signal, Strategy, norm_cdf
from usbook import mirror, parse_us_book

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
STRIKE = 100_000.0
SIGMA = 0.0002
TAU = 600.0
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}


def make_cfg():
    cfg = Config()
    cfg.fair_calibration_lambda = 1.0  # pin exact fairs (see floor tests)
    # These tests exercise bot plumbing (maker-first, gateway, fuses)
    # against instant fills; the fill model itself is Phase 1's subject
    # (tests/test_fillsim.py, tests/test_realistic_fills.py).
    cfg.paper_fill_model = "legacy"
    return cfg


def spot_for_fair_up(p: float) -> float:
    lo, hi = -6.0, 6.0
    for _ in range(80):
        mid = (lo + hi) / 2
        if norm_cdf(mid) < p:
            lo = mid
        else:
            hi = mid
    return STRIKE * math.exp(((lo + hi) / 2) * SIGMA * math.sqrt(TAU))


def make_window(slug="btc-updown-15m-test") -> MarketWindow:
    start = datetime.now(timezone.utc) - timedelta(seconds=300)
    return MarketWindow(
        slug=slug, title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=STRIKE, strike_source="test")


class _Book:
    def __init__(self, bid=None, ask=None):
        self._bid, self._ask = bid, ask

    def best_bid(self):
        return (self._bid, 500.0) if self._bid is not None else None

    def best_ask(self):
        return (self._ask, 500.0) if self._ask is not None else None


def evaluate(cfg, *, fair_up, up_book, down_book=None):
    strategy = Strategy(cfg, GreedScaler(cfg))
    signal = strategy.evaluate(
        now_ts=time.time(), window=make_window(),
        up_book=up_book, down_book=down_book or _Book(ask=0.30),
        spot=spot_for_fair_up(fair_up), sigma_per_sec=SIGMA,
        momentum_z=0.0, balance_usdc=1000.0)
    return strategy, signal


# ------------------------------------------------------------ fee margin
class TestFeeAwareMargin(unittest.TestCase):
    def test_subcost_entry_skipped_and_counted(self):
        # fair .78 / ask .755: edge 2.5c clears the greed margin
        # (~1.8c) but not the round-trip cost floor (~2.98c).
        strategy, signal = evaluate(
            make_cfg(), fair_up=0.78, up_book=_Book(ask=0.755))
        self.assertIsNone(signal)
        skip = strategy.last_cost_skip
        self.assertIsNotNone(skip)
        self.assertAlmostEqual(skip["entry_fee_cents"], 1.285, places=2)
        self.assertAlmostEqual(skip["exit_fee_cents"], 1.192, places=2)
        self.assertAlmostEqual(skip["slippage_buffer_cents"], 0.5)
        self.assertGreater(skip["cost_floor_cents"],
                           skip["greed_margin_cents"])

    def test_same_entry_admitted_when_fee_margin_disabled(self):
        cfg = make_cfg()
        cfg.fee_aware_margin_enabled = False
        _, signal = evaluate(cfg, fair_up=0.78, up_book=_Book(ask=0.755))
        self.assertIsNotNone(signal)
        self.assertIsNone(signal.cost_breakdown)

    def test_admitted_entry_carries_cost_breakdown(self):
        _, signal = evaluate(make_cfg(), fair_up=0.85,
                             up_book=_Book(ask=0.79))
        self.assertIsNotNone(signal)
        cb = signal.cost_breakdown
        self.assertIsNotNone(cb)
        self.assertEqual(cb["required_margin_cents"],
                         max(cb["greed_margin_cents"],
                             cb["cost_floor_cents"]))
        self.assertLess(cb["cost_floor_cents"], signal.edge_cents)


# ------------------------------------------------------------ depth cap
class TestDepthCap(unittest.TestCase):
    def _book(self, levels):
        book = OrderBook(UP)
        book.apply_snapshot([{"price": 0.78, "size": 1000.0}],
                            [{"price": p, "size": s} for p, s in levels])
        return book

    def test_shares_capped_at_depth_within_band(self):
        # Kelly wants ~126 sh; depth within 2c of the .79 ask is 70.
        _, signal = evaluate(
            make_cfg(), fair_up=0.85,
            up_book=self._book([(0.79, 40.0), (0.80, 30.0),
                                (0.85, 5000.0)]))
        self.assertIsNotNone(signal)
        self.assertAlmostEqual(signal.shares, 70.0)
        self.assertTrue(signal.depth_cap["capped"])
        self.assertAlmostEqual(signal.depth_cap["depth_shares"], 70.0)

    def test_depth_below_minimum_skips(self):
        strategy, signal = evaluate(
            make_cfg(), fair_up=0.85,
            up_book=self._book([(0.79, 3.0)]))
        self.assertIsNone(signal)
        self.assertIn("depth", strategy.last_skip_reason)


# ------------------------------------------------------------ maker-first
class TestMakerFirst(unittest.TestCase):
    def _bot(self, tmp):
        cfg = make_cfg()
        bot = Bot(cfg, reporter=Reporter(tmp),
                  state_path=os.path.join(tmp, "state.json"))
        bot.window = make_window()
        book = bot.book_cache.register(UP)
        book.apply_snapshot([{"price": 0.50, "size": 100.0}],
                            [{"price": 0.55, "size": 100.0}])
        # Phase 2 gates (prompt 01): the US cache is the entry book —
        # mirror the same levels there (and a fresh DOWN book).
        ubook = bot.us_book_cache.register(UP)
        ubook.apply_snapshot([{"price": 0.50, "size": 100.0}],
                             [{"price": 0.55, "size": 100.0}])
        dbook = bot.us_book_cache.register(DOWN)
        dbook.apply_snapshot([{"price": 0.44, "size": 100.0}],
                             [{"price": 0.45, "size": 100.0}])
        return bot

    def _signal(self, required=3.0):
        return Signal(
            kind="BUY", label="UP", token_id=UP, limit_price=0.56,
            shares=50.0, usdc=27.5, fair=0.80, edge_cents=25.0,
            reason="test", ask_price=0.55,
            cost_breakdown={"required_margin_cents": required,
                            "cost_floor_cents": required,
                            "entry_fee_cents": 1.4,
                            "exit_fee_cents": 1.1,
                            "slippage_buffer_cents": 0.5,
                            "greed_margin_cents": 1.8})

    def test_first_attempt_rests_at_improved_bid(self):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            sig = self._signal()
            bot._plan_maker_first(sig)
            self.assertEqual(sig.execution_style, "maker")
            # Bid .50 + 1 tick (edge at .51 still clears the 3c
            # requirement by a wide margin).
            self.assertAlmostEqual(sig.limit_price, 0.51)
            self.assertEqual(bot._maker_stats["attempts"], 1)
            # The next fresh signal for the leg crosses as taker.
            sig2 = self._signal()
            bot._plan_maker_first(sig2)
            self.assertEqual(sig2.execution_style, "taker_after_maker")
            self.assertAlmostEqual(sig2.limit_price, 0.56)

    def test_no_improve_when_edge_thin(self):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot(tmp)
            sig = self._signal(required=29.5)
            bot._plan_maker_first(sig)
            self.assertEqual(sig.execution_style, "maker")
            self.assertAlmostEqual(sig.limit_price, 0.50)

    def test_no_order_spam_while_maker_rests(self):
        # Regression (paper gate, 2026-10-20): with a maker order
        # resting, repeated fresh BUY signals must NOT place more
        # orders — the pending order owns the entry attempt. The
        # un-guarded flow placed a taker order every tick.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._bot(tmp)
                bot.gateway.begin_window(bot.window.slug, None)
                placed = []
                orig = bot.adapter.place_limit_order

                async def counting(**kwargs):
                    placed.append(kwargs)
                    return await orig(**kwargs)

                bot.adapter.place_limit_order = counting
                sig = self._signal()
                for _ in range(5):
                    await bot._execute(sig, spot=100_000.0)
                self.assertEqual(len(placed), 1)
                self.assertEqual(len(bot._open_orders), 1)
                # Once the pending order resolves, the next fresh
                # signal may place the taker fallback.
                bot._open_orders.clear()
                await bot._execute(sig, spot=100_000.0)
                self.assertEqual(len(placed), 2)
                self.assertEqual(bot._maker_stats["taker_after"], 1)
        asyncio.run(run())

    def test_dryrun_maker_fill_when_book_trades_down(self):
        async def run():
            cfg = make_cfg()
            cache = BookCache()
            adapter = DryRunAdapter(cfg, cache)
            book = cache.register(UP)
            book.apply_snapshot([], [{"price": 0.55, "size": 500.0}])
            window = make_window()
            result = await adapter.place_limit_order(
                window=window, label="UP", instrument_id=UP,
                side="BUY", limit_price=0.51, shares=50.0)
            self.assertEqual(result.status, "open")
            self.assertEqual(result.filled_shares, 0.0)
            # The book trades down through our resting bid.
            book.apply_snapshot([], [{"price": 0.50, "size": 500.0}])
            final = await adapter.cancel_order(result.order_id)
            self.assertAlmostEqual(final.filled_shares, 50.0)
            self.assertAlmostEqual(final.avg_price, 0.51)
            # Control: book never trades down -> no fill.
            result2 = await adapter.place_limit_order(
                window=window, label="UP", instrument_id=UP,
                side="BUY", limit_price=0.45, shares=50.0)
            final2 = await adapter.cancel_order(result2.order_id)
            self.assertEqual(final2.filled_shares, 0.0)
        asyncio.run(run())


# ----------------------------------------------------------------- fuses
class FuseStub:
    LIVE_IMPLEMENTED = True

    def __init__(self, venue=None):
        self.placed = []
        self.venue_position = dict(venue or EMPTY_VENUE)
        self.latency = None

    async def place_limit_order(self, *, window, label, instrument_id,
                                side, limit_price, shares):
        self.placed.append({"side": side, "label": label,
                            "shares": shares})
        return OrderResult(order_id="stub", status="filled",
                           filled_shares=shares, avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return 2500.0

    async def get_market_position(self, slug):
        return dict(self.venue_position)

    async def settle_position(self, position, won):
        return None

    async def get_market_finals(self):
        return {}

    async def get_market_trade_cashflows(self):
        return {}


def make_live_bot(tmp, adapter):
    cfg = Config()
    cfg.dry_run = False
    bot = Bot(cfg, adapter=adapter, reporter=Reporter(tmp),
              state_path=os.path.join(tmp, "state.json"))
    bot.window = make_window()
    bot.gateway.begin_window(bot._current_venue_slug(), dict(EMPTY_VENUE))
    return bot


def read_events(tmp):
    path = os.path.join(tmp, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


class TestDailyLossFuse(unittest.TestCase):
    def test_loss_halt_blocks_entries_not_exits(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 10.0, "qty_sold": 0.0,
                         "net": 10.0, "avg_px": 0.50, "cost": 5.0,
                         "realized": 0.0}
                adapter = FuseStub(venue=venue)
                bot = make_live_bot(tmp, adapter)
                today = bot._day_date
                slug = f"cpc-btc-updown-15m-{today}-1200z"
                bot._book_window(slug, -45.0, source="window_close")
                self.assertTrue(bot._entries_halted())
                halts = [e for e in read_events(tmp)
                         if e["event"] == "fuse_halt"]
                self.assertEqual(len(halts), 1)
                # Entries refused...
                buy = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.5, shares=10.0, usdc=5.0,
                             fair=0.8, edge_cents=30.0, reason="t")
                await bot._execute(buy, spot=100_000.0)
                self.assertEqual(adapter.placed, [])
                # ...exits still execute against the venue position.
                bot.strategy.apply_buy_fill(UP, "UP", 10.0, 0.50,
                                            100_000.0, time.time())
                sell = Signal(kind="SELL", label="UP", token_id=UP,
                              limit_price=0.40, shares=10.0, usdc=0.0,
                              fair=0.3, edge_cents=0.0, reason="stop")
                await bot._execute(sell, spot=100_000.0)
                self.assertEqual(len(adapter.placed), 1)
                self.assertEqual(adapter.placed[0]["side"], "SELL")
        asyncio.run(run())

    def test_below_threshold_no_halt(self):
        with tempfile.TemporaryDirectory() as tmp:
            bot = make_live_bot(tmp, FuseStub())
            today = bot._day_date
            bot._book_window(f"cpc-btc-updown-15m-{today}-1200z",
                             -39.99, source="window_close")
            self.assertFalse(bot._entries_halted())


# -------------------------------------------------------------- self-audit
class TestSelfAudit(unittest.TestCase):
    def _bot_with_ledger(self, tmp):
        adapter = FuseStub()
        bot = make_live_bot(tmp, adapter)
        today = bot._day_date
        slug_a = f"cpc-btc-updown-15m-{today}-1200z"
        slug_b = f"cpc-btc-updown-15m-{today}-1215z"
        bot._booked_windows = {
            slug_a: {"pnl": 10.0, "date": today,
                     "source": "window_close"},
            slug_b: {"pnl": -5.0, "date": today,
                     "source": "startup_reconcile_trades"},
        }
        bot._cum_pnl = 5.0
        adapter.get_market_finals = lambda: asyncio.sleep(
            0, result={slug_a: 10.0})
        adapter.get_market_trade_cashflows = lambda: asyncio.sleep(
            0, result={slug_b: {"pnl": -5.0, "net_qty": 0.0,
                                "orders": 2}})
        return bot, slug_a

    def test_audit_clean_when_ledger_matches_venue(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, _ = self._bot_with_ledger(tmp)
                await bot._run_self_audit()
                audits = [e for e in read_events(tmp)
                          if e["event"] == "self_audit"]
                self.assertEqual(len(audits), 1)
                self.assertTrue(audits[0]["ok"])
                self.assertEqual(audits[0]["checked_markets"], 2)
        asyncio.run(run())

    def test_audit_flags_tampered_ledger(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, slug_a = self._bot_with_ledger(tmp)
                bot._booked_windows[slug_a]["pnl"] = 99.0
                bot._cum_pnl = 94.0
                await bot._run_self_audit()
                audits = [e for e in read_events(tmp)
                          if e["event"] == "self_audit"]
                self.assertFalse(audits[0]["ok"])
                errors = [e for e in read_events(tmp)
                          if e["event"] == "error"
                          and e["source"] == "self_audit"]
                self.assertEqual(len(errors), 1)
        asyncio.run(run())


    def test_paper_audit_midwindow_invariant(self):
        # Mid-window, realized exit P/L has moved the ledger ahead
        # of the last window_close by exactly _window_pnl — the
        # audit must call that CLEAN (the naive comparison flagged
        # it in the 2026-10-20 paper gate).
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                cfg = Config()
                cfg.dry_run = True
                bot = Bot(cfg, adapter=FuseStub(), reporter=Reporter(tmp),
                          state_path=os.path.join(tmp, "state.json"))
                bot._started_ts = time.time() - 60
                bot._cum_pnl = -171.75
                bot._window_pnl = -41.30
                with open(os.path.join(tmp, "events.jsonl"), "w",
                          encoding="utf-8") as fh:
                    fh.write(json.dumps({
                        "event": "window_close",
                        "ts": datetime.now(timezone.utc).isoformat(),
                        "cumulative_pnl_usdc": -130.45}) + "\n")
                await bot._run_self_audit()
                audits = [e for e in read_events(tmp)
                          if e["event"] == "self_audit"]
                self.assertEqual(len(audits), 1)
                self.assertTrue(audits[0]["ok"])
                # Tamper: ledger no longer explained by close+window.
                bot._cum_pnl = 0.0
                await bot._run_self_audit()
                audits = [e for e in read_events(tmp)
                          if e["event"] == "self_audit"]
                self.assertFalse(audits[-1]["ok"])
        asyncio.run(run())


# --------------------------------------------------------------- telemetry
class TestSlippageTelemetry(unittest.TestCase):
    def test_buffer_defaults_then_tracks_p95(self):
        cfg = make_cfg()
        tracker = SlippageTracker(cfg.slippage_stats_window)
        self.assertAlmostEqual(tracker.buffer_cents(cfg), 0.5)
        for _ in range(12):
            tracker.record("entry", 2.0)
        self.assertAlmostEqual(tracker.buffer_cents(cfg), 2.0)
        stats = tracker.stats("entry")
        self.assertEqual(stats["count"], 12)
        self.assertAlmostEqual(stats["p95_cents"], 2.0)

    def test_fill_application_records_telemetry(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = FuseStub()
                adapter.latency = LatencyTracker(50)
                bot = make_live_bot(tmp, adapter)
                sig = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.71, shares=10.0, usdc=7.1,
                             fair=0.8, edge_cents=10.0, reason="t",
                             ask_price=0.70)
                state = _OpenOrderState(
                    OrderResult(order_id="o1", status="open"), sig)
                await bot._apply_fill_delta(state, 10.0, 0.72,
                                            100_000.0)
                entry_stats = bot.slippage.stats("entry")
                self.assertEqual(entry_stats["count"], 1)
                self.assertAlmostEqual(entry_stats["mean_cents"], 2.0)
                fill_stats = adapter.latency.stats("order_fill")
                self.assertEqual(fill_stats["count"], 1)
        asyncio.run(run())


# ---------------------------------------------------------------- US book
class TestUSBookParsing(unittest.TestCase):
    def test_parse_and_mirror(self):
        resp = {"marketData": {
            "bids": [{"px": {"value": "0.57"}, "qty": "100"},
                     {"px": {"value": "0.56"}, "qty": "50"}],
            "offers": [{"px": {"value": "0.58"}, "qty": "80"}]}}
        bids, offers = parse_us_book(resp)
        self.assertEqual(bids[0], {"price": 0.57, "size": 100.0})
        self.assertEqual(offers[0], {"price": 0.58, "size": 80.0})
        # DOWN asks mirror YES bids through 1 - p.
        down_asks = mirror(bids)
        self.assertAlmostEqual(down_asks[0]["price"], 0.43)
        self.assertEqual(down_asks[0]["size"], 100.0)
        # One-sided book (offers empty) parses cleanly.
        bids2, offers2 = parse_us_book(
            {"marketData": {"bids": [{"px": {"value": "0.99"},
                                      "qty": "10"}],
                            "offers": []}})
        self.assertEqual(len(bids2), 1)
        self.assertEqual(offers2, [])
        self.assertIsNone(parse_us_book({"nope": 1}))


if __name__ == "__main__":
    unittest.main()
