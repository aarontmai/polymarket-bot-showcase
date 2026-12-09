"""Tests for the second 2026-10-17 fix round:

  * Gateway ANTI-CHURN (gateway.py): cumulative window turnover cap,
    re-entry cooldown, max round trips — the rebuilt bot obeyed the
    concurrent-exposure envelope yet churned ~2,100 bought / ~1,960
    sold shares in one window (80 fills, -$85.00 inside the cap).
  * VENUE-ANCHORED LEDGER (bot.py/state.py): live cum/day P/L derive
    from per-market finals booked from venue truth (window close:
    positions-row realized + settlement adjustment; startup:
    resolution activities). Legacy local-fill-math figures (state
    printed -$1,776 cumulative vs ~-$21 venue truth) are discarded
    on sight, never restored.

All mocked/offline — no network, no real orders.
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
from gateway import ExecutionGateway, GatewayBlocked
from reporting import Reporter
from state import BotState

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}
PKW = dict(window=None, label="UP", instrument_id=UP, side="BUY",
           limit_price=0.5, shares=10.0)


def filled(order_id, shares, price, confirmed=True):
    return OrderResult(order_id=order_id, status="filled",
                       filled_shares=shares, avg_price=price,
                       confirmed=confirmed)


class PlaceStub:
    def __init__(self, results):
        self._results = list(results)
        self.placed = []

    async def place_limit_order(self, **kwargs):
        self.placed.append(kwargs)
        return self._results.pop(0)


def make_gateway() -> ExecutionGateway:
    cfg = Config()
    cfg.dry_run = False
    gw = ExecutionGateway(cfg)
    gw.begin_window("slug", dict(EMPTY_VENUE))
    return gw


async def place(gw, adapter, side="BUY", label="UP", usd=5.0):
    return await gw.place(
        adapter, key=gw.next_key("slug"), side=side, label=label,
        current=None, additional_usd=usd, override_fired=False,
        place_kwargs=dict(PKW, side=side, label=label))


# ---------------------------------------------------------------- anti-churn
class TestTurnoverCap(unittest.TestCase):
    def test_turnover_accumulates_and_blocks_at_cap(self):
        async def run():
            gw = make_gateway()  # cap default $1,000
            adapter = PlaceStub([filled("a", 1000.0, 0.5),
                                 filled("b", 1000.0, 0.5),
                                 filled("c", 10.0, 0.5)])
            await place(gw, adapter, usd=500.0)
            self.assertAlmostEqual(gw.window_turnover_usd, 500.0)
            await place(gw, adapter, usd=500.0)
            self.assertAlmostEqual(gw.window_turnover_usd, 1000.0)
            with self.assertRaises(GatewayBlocked) as ctx:
                await place(gw, adapter, usd=5.0)
            self.assertEqual(ctx.exception.kind, "turnover_cap")
            self.assertEqual(len(adapter.placed), 2)  # never reached venue
        asyncio.run(run())

    def test_override_does_not_lift_turnover_cap(self):
        gw = make_gateway()
        gw.window_turnover_usd = 1000.0
        with self.assertRaises(GatewayBlocked) as ctx:
            gw.assert_can_enter(side="BUY", label="UP", current=None,
                                additional_usd=5.0, override_fired=True)
        self.assertEqual(ctx.exception.kind, "turnover_cap")

    def test_exits_never_blocked_by_turnover(self):
        async def run():
            gw = make_gateway()
            gw.window_turnover_usd = 5000.0  # way past the cap
            adapter = PlaceStub([filled("x", 10.0, 0.5)])
            result = await place(gw, adapter, side="SELL", usd=0.0)
            self.assertEqual(result.status, "filled")
            # Exit fills do not add to turnover.
            self.assertAlmostEqual(gw.window_turnover_usd, 5000.0)
        asyncio.run(run())

    def test_unconfirmed_fill_counts_only_when_confirmed(self):
        async def run():
            gw = make_gateway()
            adapter = PlaceStub([OrderResult(
                order_id="u1", status="open", filled_shares=0.0,
                confirmed=False, message="read-back failed")])
            key = gw.next_key("slug")
            await gw.place(adapter, key=key, side="BUY", label="UP",
                           current=None, additional_usd=50.0,
                           override_fired=False, place_kwargs=dict(PKW))
            self.assertAlmostEqual(gw.window_turnover_usd, 0.0)
            self.assertTrue(gw.lock_engaged())
            # The resolving cancel read confirms 100 sh @ 0.50.
            gw.confirm(key, filled("u1", 100.0, 0.5))
            self.assertAlmostEqual(gw.window_turnover_usd, 50.0)
            self.assertFalse(gw.lock_engaged())
            # Re-confirming the same totals counts nothing twice.
            gw.confirm(key, filled("u1", 100.0, 0.5))
            self.assertAlmostEqual(gw.window_turnover_usd, 50.0)
        asyncio.run(run())


class TestReentryCooldown(unittest.TestCase):
    def test_cooldown_blocks_then_expires(self):
        async def run():
            gw = make_gateway()  # cooldown default 30 s
            adapter = PlaceStub([filled("in", 100.0, 0.5),
                                 filled("out", 100.0, 0.55),
                                 filled("in2", 10.0, 0.5)])
            await place(gw, adapter, usd=50.0)
            t_exit = time.time()
            await place(gw, adapter, side="SELL", usd=0.0)
            with self.assertRaises(GatewayBlocked) as ctx:
                gw.assert_can_enter(side="BUY", label="UP", current=None,
                                    additional_usd=5.0,
                                    override_fired=False, now=t_exit + 10)
            self.assertEqual(ctx.exception.kind, "reentry_cooldown")
            # After the cooldown the same entry is allowed (and placed).
            gw.assert_can_enter(side="BUY", label="UP", current=None,
                                additional_usd=5.0, override_fired=False,
                                now=t_exit + 31)
            await gw.place(adapter, key=gw.next_key("slug"), side="BUY",
                           label="UP", current=None, additional_usd=5.0,
                           override_fired=False, place_kwargs=dict(PKW),
                           now=t_exit + 31)
            self.assertEqual(len(adapter.placed), 3)
        asyncio.run(run())


class TestRoundTripCap(unittest.TestCase):
    def test_cycles_counted_and_capped_and_reset_next_window(self):
        async def run():
            gw = make_gateway()  # max round trips default 3
            results = [filled(f"e{i}", 100.0, 0.5) for i in range(4)]
            adapter = PlaceStub(results)
            for cycle in range(3):
                await place(gw, adapter, usd=50.0)
                gw.sync_venue(dict(EMPTY_VENUE))  # adoption finds flat
                self.assertEqual(gw.window_round_trips, cycle + 1)
            with self.assertRaises(GatewayBlocked) as ctx:
                await place(gw, adapter, usd=50.0)
            self.assertEqual(ctx.exception.kind, "round_trip_cap")
            # Next window: every anti-churn counter resets.
            gw.begin_window("slug2", dict(EMPTY_VENUE))
            self.assertEqual(gw.window_round_trips, 0)
            self.assertAlmostEqual(gw.window_turnover_usd, 0.0)
            await place(gw, adapter, usd=50.0)  # allowed again
            self.assertEqual(len(adapter.placed), 4)
        asyncio.run(run())

    def test_adds_and_partial_exits_do_not_count_as_round_trips(self):
        gw = make_gateway()
        gw.sync_venue({"net": 50.0, "avg_px": 0.5, "cost": 25.0})
        gw.sync_venue({"net": 80.0, "avg_px": 0.5, "cost": 40.0})  # add
        gw.sync_venue({"net": 30.0, "avg_px": 0.5, "cost": 15.0})  # reduce
        self.assertEqual(gw.window_round_trips, 0)
        gw.sync_venue(dict(EMPTY_VENUE))  # now flat: one cycle done
        self.assertEqual(gw.window_round_trips, 1)


# --------------------------------------------------------------------- ledger
def make_window() -> MarketWindow:
    start = datetime.now(timezone.utc) - timedelta(seconds=300)
    return MarketWindow(
        slug="btc-updown-15m-1792261800", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test")


class LedgerStub:
    """Live adapter stub: positions surface + programmable finals."""

    LIVE_IMPLEMENTED = True

    def __init__(self, venue=None, finals=None):
        self.placed = []
        self.venue_position = dict(venue or EMPTY_VENUE)
        self.finals = finals  # dict, or None = venue unreachable
        self.latency = None

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        self.placed.append({"side": side, "label": label})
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
        return self.finals


def make_live_bot(tmp: str, adapter, state: BotState = None) -> Bot:
    state_path = os.path.join(tmp, "state.json")
    if state is not None:
        state.save(state_path)
    cfg = Config()
    cfg.dry_run = False
    return Bot(cfg, adapter=adapter, reporter=Reporter(tmp),
               state_path=state_path)


def read_events(tmp: str) -> list[dict]:
    path = os.path.join(tmp, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


class TestWindowCloseBooking(unittest.TestCase):
    # The 2026-10-17 2000z market, from the venue's own resolution:
    # realized -108.1393 pre-settlement, residual +137.85 @ cost
    # 117.1725, UP won -> final -87.4618.
    VENUE = {"qty_bought": 2097.91, "qty_sold": 1960.06, "net": 137.85,
             "avg_px": 0.85, "cost": 117.1725, "realized": -108.1393}

    def test_close_books_venue_final_not_local_math(self):
        # PR #6 contract (H-20261123-2): a residual window does NOT
        # book at close - the venue's published final does not exist
        # seconds after the close, and booking from the spot reading
        # is exactly the Nov 23 phantom-win failure. The close
        # records a flagged PROVISIONAL with the spot-based estimate;
        # the venue final books it later via
        # _correct_provisional_finals (source=venue_final_correction)
        # at the same venue-exact figure.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                stub = LedgerStub(venue=self.VENUE)
                bot = make_live_bot(tmp, stub)
                bot.window = make_window()
                bot._traded_this_window = True
                await bot._roll_window(final_spot=100_100.0)  # UP wins
                # Unbooked at close; provisional estimate recorded.
                self.assertEqual(bot._booked_windows, {})
                self.assertAlmostEqual(bot._cum_pnl, 0.0)
                self.assertEqual(len(bot._provisional_windows), 1)
                (venue_slug, prov), = bot._provisional_windows.items()
                self.assertAlmostEqual(prov["estimate"], -87.4618)
                self.assertEqual(prov["spot_outcome"], "UP")
                closes = [e for e in read_events(tmp)
                          if e["event"] == "window_close"]
                self.assertEqual(len(closes), 1)
                self.assertTrue(closes[0]["provisional"])
                self.assertAlmostEqual(closes[0]["cumulative_pnl_usdc"],
                                       0.0)
                with open(os.path.join(tmp, "status.json"),
                          encoding="utf-8") as fh:
                    self.assertEqual(json.load(fh)["ledger_source"],
                                     "venue")
                # The venue final lands: the correction books the
                # venue-exact figure, replacing the estimate.
                stub.finals = {venue_slug: -87.4618}
                await bot._correct_provisional_finals()
                self.assertEqual(bot._provisional_windows, {})
                self.assertEqual(len(bot._booked_windows), 1)
                entry = bot._booked_windows[venue_slug]
                self.assertAlmostEqual(entry["pnl"], -87.4618)
                self.assertEqual(entry["source"],
                                 "venue_final_correction")
                self.assertAlmostEqual(bot._cum_pnl, -87.4618)
                self.assertAlmostEqual(bot._day_pnl, -87.4618)
                self.assertEqual(bot._windows_traded, 1)
                corrected = [e for e in read_events(tmp)
                             if e["event"] == "settlement_corrected"]
                self.assertEqual(len(corrected), 1)
                self.assertAlmostEqual(
                    corrected[0]["final_pnl_usdc"], -87.4618)
                self.assertAlmostEqual(
                    corrected[0]["provisional_estimate"], -87.4618)
        asyncio.run(run())

    def test_close_without_venue_row_stays_unbooked(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                stub = LedgerStub(venue=self.VENUE)
                stub.get_market_position = lambda slug: asyncio.sleep(
                    0, result=None)  # venue read fails at close
                bot = make_live_bot(tmp, stub)
                bot.window = make_window()
                bot._traded_this_window = True
                await bot._roll_window(final_spot=100_100.0)
                self.assertEqual(bot._booked_windows, {})
                self.assertAlmostEqual(bot._cum_pnl, 0.0)
                errors = [e for e in read_events(tmp)
                          if e["event"] == "error"
                          and e["source"] == "ledger"]
                self.assertEqual(len(errors), 1)
        asyncio.run(run())


class TestReanchor(unittest.TestCase):
    def _legacy_state(self, bot_day: str) -> BotState:
        return BotState(cum_pnl=-1776.97, day_pnl=-1393.87,
                        day_date=bot_day, windows_traded=3, wins=0)

    def test_reanchor_discards_legacy_and_seeds_baseline(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                probe = make_live_bot(tmp, LedgerStub())
                today = probe._day_date
                slug_a = f"cpc-btc-updown-15m-{today}-1915z"
                slug_b = f"cpc-btc-updown-15m-{today}-2000z"
                finals = {
                    slug_a: 66.706, slug_b: -87.4618,
                    "cpc-btc-updown-15m-2026-10-11-2045z": -24.2649,
                    "crossd-c05f835290237207": -237.59,  # not a bot market
                }
                stub = LedgerStub(finals=finals)
                bot = make_live_bot(tmp, stub,
                                    state=self._legacy_state(today))
                # Legacy figures were discarded at restore, pre-reconcile.
                self.assertAlmostEqual(bot._cum_pnl, 0.0)
                await bot.reconcile_ledger()
                self.assertAlmostEqual(bot._cum_pnl, -20.7558)
                self.assertAlmostEqual(bot._day_pnl, -20.7558)
                self.assertEqual(bot._windows_traded, 2)
                self.assertEqual(bot._wins, 1)
                self.assertIsNotNone(bot._ledger_anchor)
                events = [e for e in read_events(tmp)
                          if e["event"] == "ledger_reanchored"]
                self.assertEqual(len(events), 1)
                self.assertAlmostEqual(events[0]["old"]["cum_pnl"],
                                       -1776.97)
                self.assertAlmostEqual(
                    events[0]["new_baseline"]["cum_pnl"], -20.7558)
                self.assertEqual(set(events[0]["markets"]),
                                 {slug_a, slug_b})
                # Second reconcile: no double-count, no second event.
                await bot.reconcile_ledger()
                self.assertAlmostEqual(bot._cum_pnl, -20.7558)
                self.assertEqual(len([e for e in read_events(tmp)
                                      if e["event"] == "ledger_reanchored"]),
                                 1)
                # Restart on the saved state: anchored figures survive
                # without any reconcile (derived from booked finals).
                bot2 = make_live_bot(tmp, LedgerStub(finals=finals))
                self.assertAlmostEqual(bot2._cum_pnl, -20.7558)
                self.assertEqual(len(bot2._booked_windows), 2)
        asyncio.run(run())

    def test_reconcile_unreachable_fails_closed_and_retries(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                probe = make_live_bot(tmp, LedgerStub())
                today = probe._day_date
                stub = LedgerStub(finals=None)  # venue unreachable
                bot = make_live_bot(tmp, stub,
                                    state=self._legacy_state(today))
                await bot.reconcile_ledger()
                # Legacy NOT resurrected; anchor NOT written (retryable).
                self.assertAlmostEqual(bot._cum_pnl, 0.0)
                self.assertIsNone(bot._ledger_anchor)
                errors = [e for e in read_events(tmp)
                          if e["event"] == "error"
                          and e["source"] == "ledger"]
                self.assertEqual(len(errors), 1)
                # Venue back: the retry seeds the baseline + anchor.
                stub.finals = {f"cpc-btc-updown-15m-{today}-1915z": 66.706}
                await bot.reconcile_ledger()
                self.assertAlmostEqual(bot._cum_pnl, 66.706)
                self.assertIsNotNone(bot._ledger_anchor)
        asyncio.run(run())


class _FakePortfolioFinals:
    def __init__(self, pages=None, exc=None):
        self._pages = list(pages or [])
        self._exc = exc

    def activities(self, params):
        if self._exc is not None:
            raise self._exc
        return self._pages.pop(0) if self._pages else {"activities": [],
                                                       "eof": True}


class TestAdapterMarketFinals(unittest.TestCase):
    def _adapter(self, portfolio):
        from execution import PolymarketUSAdapter
        cfg = Config()
        cfg.us_api_key_id = "test-key-id"
        cfg.us_secret_key = "test-secret"

        class _Client:
            pass

        client = _Client()
        client.portfolio = portfolio
        return PolymarketUSAdapter(cfg, client=client)

    @staticmethod
    def _resolution(slug, realized):
        return {"type": "ACTIVITY_TYPE_POSITION_RESOLUTION",
                "positionResolution": {
                    "marketSlug": slug,
                    "afterPosition": {"realized": {"value": str(realized)}}}}

    def test_finals_parsed_across_pages(self):
        async def run():
            page1 = {"activities": [
                self._resolution("cpc-btc-updown-15m-2026-10-17-1915z",
                                 66.706),
                {"type": "ACTIVITY_TYPE_TRADE", "trade": {}}],
                "nextCursor": "c2", "eof": False}
            page2 = {"activities": [
                self._resolution("cpc-btc-updown-15m-2026-10-17-2000z",
                                 -87.4618)],
                "eof": True}
            adapter = self._adapter(_FakePortfolioFinals([page1, page2]))
            adapter.FINALS_PAGE_PAUSE_SECONDS = 0.0
            finals = await adapter.get_market_finals()
            self.assertAlmostEqual(
                finals["cpc-btc-updown-15m-2026-10-17-1915z"], 66.706)
            self.assertAlmostEqual(
                finals["cpc-btc-updown-15m-2026-10-17-2000z"], -87.4618)
        asyncio.run(run())

    def test_finals_failure_is_none_fail_closed(self):
        async def run():
            adapter = self._adapter(
                _FakePortfolioFinals(exc=RuntimeError("venue down")))
            self.assertIsNone(await adapter.get_market_finals())
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
