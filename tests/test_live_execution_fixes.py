"""Regression tests for the 2026-10-20 LIVE execution incident.

Three failure classes, each reproduced from the live evidence
(bot-dryrun.log / reports/events.jsonl / venue activities of
2026-10-20, windows 1945z and 2015z UTC):

  RC1  Duplicate fills: an order whose place-time read-back failed
       (venue 404 on a just-created order) filled at the venue; the
       pre-entry venue adoption set the position from the snapshot,
       and the TTL-cancel read then applied the SAME fill again via
       _apply_fill_delta — local position exactly 2x the venue's on
       both live trades.
  RC2  Phantom opposite leg: exits were sized from local state with
       no venue check. Trade 2's stop-loss sold a believed 197.84 sh
       against a venue holding of 98.92; the overshoot flipped the
       venue net to -98.92 (a DOWN position of exactly entry size,
       no entry event), which a second stop-loss then "exited".
  RC3  Ledger booking gap: a fully-exited window's venue positions
       row reads all-zero at close (row dropped) and no resolution
       activity is ever emitted for it, so _book_window_close booked
       $0.00 for a window whose venue-truth final was -$78.34.

All offline with stub adapters — no network, no real orders.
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

from bot import Bot, _OpenOrderState
from config import Config
from discovery import MarketWindow
from execution import OrderResult
from reporting import Reporter
from strategy import Signal

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}


def make_window(start: datetime | None = None) -> MarketWindow:
    start = start or (datetime.now(timezone.utc) - timedelta(seconds=300))
    return MarketWindow(
        slug=f"btc-updown-15m-{int(start.timestamp())}",
        title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test")


def buy_signal(shares=98.92, price=0.74):
    return Signal(kind="BUY", label="UP", token_id=UP,
                  limit_price=price, shares=shares, usdc=shares * price,
                  fair=0.81, edge_cents=7.0, reason="test entry")


def sell_signal(shares, label="UP"):
    return Signal(kind="SELL", label=label,
                  token_id=UP if label == "UP" else DOWN,
                  limit_price=0.47, shares=shares, usdc=0.0,
                  fair=0.40, edge_cents=0.0, reason="stop-loss test")


class IncidentStub:
    """Live adapter stub with a programmable venue position, cancel
    result, finals, and trade-cashflow reconstruction."""

    LIVE_IMPLEMENTED = True

    def __init__(self, venue=None, finals=None, flows=None):
        self.placed: list[dict] = []
        self.venue_position = dict(venue or EMPTY_VENUE)
        self.finals = finals
        self.flows = flows
        self.cancel_final: OrderResult | None = None
        self.open_orders_seen_at_cancel: list | None = None
        self.bot_ref: Bot | None = None
        self.latency = None

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        self.placed.append({"side": side, "label": label,
                            "shares": shares, "limit_price": limit_price})
        return OrderResult(order_id=f"stub-{len(self.placed)}",
                           status="filled", filled_shares=shares,
                           avg_price=limit_price)

    async def cancel_order(self, order_id):
        if self.bot_ref is not None:
            self.open_orders_seen_at_cancel = list(self.bot_ref._open_orders)
        return self.cancel_final or OrderResult(
            order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return 2500.0

    async def get_market_position(self, slug):
        return dict(self.venue_position)

    async def settle_position(self, position, won):
        return None

    async def get_market_finals(self):
        return self.finals

    async def get_market_trade_cashflows(self):
        return self.flows


def make_live_bot(tmp: str, adapter) -> Bot:
    cfg = Config()
    cfg.dry_run = False
    bot = Bot(cfg, adapter=adapter,
              reporter=Reporter(tmp),
              state_path=os.path.join(tmp, "state.json"))
    bot.window = make_window()
    bot.gateway.begin_window(bot._current_venue_slug(),
                             dict(EMPTY_VENUE))
    return bot


def read_events(tmp: str) -> list[dict]:
    path = os.path.join(tmp, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


# ------------------------------------------------------------------- RC1
class TestExactlyOnceFill(unittest.TestCase):
    """Trade 2 replay: read-back-failed order fills at the venue;
    adoption must defer while it is unresolved, the TTL read applies
    the fill exactly once, and later adoption agrees."""

    def test_unconfirmed_fill_not_double_applied(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 98.92, "qty_sold": 0.0,
                         "net": 98.92, "avg_px": 0.74,
                         "cost": 73.2008, "realized": 0.0}
                stub = IncidentStub(venue=venue)
                bot = make_live_bot(tmp, stub)
                stub.bot_ref = bot
                bot.cfg.order_ttl_seconds = 0.01
                # Place-time result: read-back failed, fills UNKNOWN.
                result = OrderResult(order_id="ord-1", status="open",
                                     filled_shares=0.0, avg_price=0.0,
                                     confirmed=False,
                                     message="read-back failed")
                state = _OpenOrderState(result, buy_signal())
                bot._open_orders["ord-1"] = state
                # The order has in fact filled at the venue. A
                # pre-entry adoption now must NOT set the position —
                # the pending order owns its fill.
                adopted = bot._adopt_venue_position(
                    dict(venue), source="pre_entry")
                self.assertIsNone(bot.strategy.position)
                self.assertIsNone(adopted)
                # TTL cancel read reports the fill; it is applied
                # exactly once, and the order was still a member of
                # _open_orders while the read resolved.
                stub.cancel_final = OrderResult(
                    order_id="ord-1", status="partial",
                    filled_shares=98.92, avg_price=0.74, confirmed=True)
                await bot._ttl_cancel("ord-1", lambda: 100_000.0)
                self.assertEqual(stub.open_orders_seen_at_cancel,
                                 ["ord-1"])
                pos = bot.strategy.position
                self.assertIsNotNone(pos)
                self.assertEqual(pos.label, "UP")
                self.assertAlmostEqual(pos.shares, 98.92)  # NOT 197.84
                self.assertAlmostEqual(state.applied_filled, 98.92)
                self.assertEqual(bot._open_orders, {})
                entries = [e for e in read_events(tmp)
                           if e["event"] == "entry"]
                self.assertEqual(len(entries), 1)
                self.assertAlmostEqual(entries[0]["shares"], 98.92)
                # Adoption after resolution agrees with local state —
                # still exactly 98.92, no divergence, no doubling.
                bot._adopt_venue_position(dict(venue),
                                           source="pre_entry")
                self.assertAlmostEqual(bot.strategy.position.shares,
                                       98.92)
        asyncio.run(run())

    def test_failed_ttl_read_recovers_via_adoption(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 50.0, "qty_sold": 0.0,
                         "net": 50.0, "avg_px": 0.70, "cost": 35.0,
                         "realized": 0.0}
                stub = IncidentStub(venue=venue)
                bot = make_live_bot(tmp, stub)
                bot.cfg.order_ttl_seconds = 0.01

                async def boom(order_id):
                    raise RuntimeError("post-cancel read failed")
                stub.cancel_order = boom
                result = OrderResult(order_id="ord-9", status="open",
                                     confirmed=False)
                bot._open_orders["ord-9"] = _OpenOrderState(
                    result, buy_signal(shares=50.0, price=0.70))
                await bot._ttl_cancel("ord-9", lambda: 100_000.0)
                # Membership dropped on failure so adoption (the
                # remaining channel) can recover the position — once.
                self.assertEqual(bot._open_orders, {})
                self.assertIsNone(bot.strategy.position)
                bot._adopt_venue_position(dict(venue),
                                          source="pre_entry")
                self.assertAlmostEqual(bot.strategy.position.shares,
                                       50.0)
        asyncio.run(run())


# ------------------------------------------------------------------- RC2
class TestExitVenueEnforcement(unittest.TestCase):
    """Exits are verified against the venue before placement:
    clamped to the venue holding, refused on flat/opposite venue,
    deferred while any order is unresolved."""

    def _bot_with_local(self, tmp, venue, local_shares, local_price=0.74):
        stub = IncidentStub(venue=venue)
        bot = make_live_bot(tmp, stub)
        if local_shares:
            bot.strategy.apply_buy_fill(UP, "UP", local_shares,
                                        local_price, 100_000.0,
                                        time.time())
        return bot, stub

    def test_exit_clamped_to_venue_holding(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 98.92, "qty_sold": 0.0,
                         "net": 98.92, "avg_px": 0.74,
                         "cost": 73.2008, "realized": 0.0}
                # Local fiction from the incident: 197.84 believed.
                bot, stub = self._bot_with_local(tmp, venue, 197.84)
                sig = sell_signal(197.84)
                kwargs = dict(window=bot.window, label="UP",
                              instrument_id=UP, side="SELL",
                              limit_price=0.47, shares=197.84)
                result = await bot._place_via_gateway(sig, kwargs)
                self.assertIsNotNone(result)
                self.assertEqual(len(stub.placed), 1)
                # The order that reached the venue is the venue's
                # 98.92 — the overshoot that flipped trade 2's leg
                # can no longer be sent.
                self.assertAlmostEqual(stub.placed[0]["shares"], 98.92)
                self.assertAlmostEqual(sig.shares, 98.92)
        asyncio.run(run())

    def test_exit_refused_when_venue_flat(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, stub = self._bot_with_local(tmp, EMPTY_VENUE, 50.0)
                result = await bot._place_via_gateway(
                    sell_signal(50.0),
                    dict(window=bot.window, label="UP",
                         instrument_id=UP, side="SELL",
                         limit_price=0.47, shares=50.0))
                self.assertIsNone(result)
                self.assertEqual(stub.placed, [])
                # Local fiction reconciled from venue truth.
                self.assertIsNone(bot.strategy.position)
        asyncio.run(run())

    def test_exit_refused_when_venue_holds_opposite_leg(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 0.0, "qty_sold": 98.92,
                         "net": -98.92, "avg_px": 0.94,
                         "cost": 5.9328, "realized": -67.268}
                bot, stub = self._bot_with_local(tmp, venue, 98.92)
                result = await bot._place_via_gateway(
                    sell_signal(98.92, label="UP"),
                    dict(window=bot.window, label="UP",
                         instrument_id=UP, side="SELL",
                         limit_price=0.47, shares=98.92))
                self.assertIsNone(result)
                self.assertEqual(stub.placed, [])
                # Venue truth adopted: the bot now sees the DOWN leg
                # the venue actually holds instead of its fiction.
                pos = bot.strategy.position
                self.assertIsNotNone(pos)
                self.assertEqual(pos.label, "DOWN")
                self.assertAlmostEqual(pos.shares, 98.92)
        asyncio.run(run())

    def test_exit_deferred_while_order_unresolved(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 98.92, "qty_sold": 0.0,
                         "net": 98.92, "avg_px": 0.74,
                         "cost": 73.2008, "realized": 0.0}
                bot, stub = self._bot_with_local(tmp, venue, 98.92)
                pending = OrderResult(order_id="ord-x", status="open",
                                      confirmed=False)
                bot._open_orders["ord-x"] = _OpenOrderState(
                    pending, buy_signal())
                result = await bot._place_via_gateway(
                    sell_signal(98.92),
                    dict(window=bot.window, label="UP",
                         instrument_id=UP, side="SELL",
                         limit_price=0.47, shares=98.92))
                self.assertIsNone(result)
                self.assertEqual(stub.placed, [])
        asyncio.run(run())


# ------------------------------------------------------------------- RC3
class TestFullyExitedBooking(unittest.TestCase):
    """Window-close booking: a fully-exited window (venue row zero,
    nonzero local exit flow) is NOT booked $0.00; truly flat windows
    still book 0.0; rows carrying realized book normally."""

    def test_fully_exited_window_not_booked_zero(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_live_bot(tmp, IncidentStub(
                    venue=dict(EMPTY_VENUE), finals={}))
                bot._traded_this_window = True
                bot._window_pnl = -93.974  # trade 2's exit-event sum
                await bot._roll_window(final_spot=100_100.0)
                self.assertEqual(bot._booked_windows, {})
                errors = [e for e in read_events(tmp)
                          if e["event"] == "error"
                          and e["source"] == "ledger"]
                self.assertEqual(len(errors), 1)
                self.assertIn("deferred", errors[0]["message"])
        asyncio.run(run())

    def test_flat_window_still_books_zero(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_live_bot(tmp, IncidentStub(
                    venue=dict(EMPTY_VENUE), finals={}))
                await bot._roll_window(final_spot=100_100.0)
                self.assertEqual(len(bot._booked_windows), 1)
                (entry,) = bot._booked_windows.values()
                self.assertAlmostEqual(entry["pnl"], 0.0)
                self.assertEqual(entry["source"], "window_close")
        asyncio.run(run())

    def test_row_with_realized_books_normally(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 100.0, "qty_sold": 100.0,
                         "net": 0.0, "avg_px": 0.0, "cost": 0.0,
                         "realized": -12.5}
                bot = make_live_bot(tmp, IncidentStub(
                    venue=venue, finals={}))
                bot._traded_this_window = True
                bot._window_pnl = -12.5
                await bot._roll_window(final_spot=100_100.0)
                (entry,) = bot._booked_windows.values()
                self.assertAlmostEqual(entry["pnl"], -12.5)
        asyncio.run(run())


# ------------------------------------------------- RC3 reconcile from trades
class _FakePortfolioActivities:
    def __init__(self, pages=None, exc=None):
        self._pages = list(pages or [])
        self._exc = exc

    def activities(self, params):
        if self._exc is not None:
            raise self._exc
        return self._pages.pop(0) if self._pages else {
            "activities": [], "eof": True}


def _trade(slug, order_id, side, qty, avg_px, fee):
    return {"type": "ACTIVITY_TYPE_TRADE",
            "trade": {"aggressorExecution": {"order": {
                "id": order_id, "marketSlug": slug, "side": side,
                "cumQuantity": qty,
                "avgPx": {"value": str(avg_px)},
                "commissionNotionalTotalCollected": {"value": str(fee)}}}}}


def _venue_order(order_id, slug, side, qty, avg_px, fee, *,
                 indicator, intent):
    """One execution leg's order with the venue's owner fingerprints
    (cf. tools/forensics.py): the account's API orders are AUTOMATIC
    with an explicit ORDER_INTENT_*; counterparty orders come back
    UNDEFINED on both fields."""
    return {"id": order_id, "marketSlug": slug, "side": side,
            "cumQuantity": qty,
            "avgPx": {"value": str(avg_px)},
            "commissionNotionalTotalCollected": {"value": str(fee)},
            "manualOrderIndicator": indicator,
            "intent": intent}


def _two_sided_trade(*, aggressor_order, passive_order):
    """A TRADE activity carrying BOTH execution legs, as the venue
    actually emits (the legacy _trade() fixture above has only the
    aggressor leg - the shape that hid the maker-fill bug)."""
    return {"type": "ACTIVITY_TYPE_TRADE",
            "trade": {"aggressorExecution": {"order": aggressor_order},
                      "passiveExecution": {"order": passive_order}}}


def _real_adapter(acts):
    from execution import PolymarketUSAdapter
    cfg = Config()
    cfg.us_api_key_id = "test-key-id"
    cfg.us_secret_key = "test-secret"

    class _Client:
        pass

    client = _Client()
    client.portfolio = _FakePortfolioActivities(
        [{"activities": acts, "eof": True}])
    adapter = PolymarketUSAdapter(cfg, client=client)
    adapter.FINALS_PAGE_PAUSE_SECONDS = 0.0
    return adapter


_BOT_IND = "MANUAL_ORDER_INDICATOR_AUTOMATIC"
_CP_IND = "MANUAL_ORDER_INDICATOR_UNDEFINED"
_CP_INTENT = "ORDER_INTENT_UNDEFINED"


class TestTradeCashflowReconstruction(unittest.TestCase):
    SLUG = "cpc-btc-updown-15m-2026-10-20-2015z"

    def _adapter(self, portfolio):
        from execution import PolymarketUSAdapter
        cfg = Config()
        cfg.us_api_key_id = "test-key-id"
        cfg.us_secret_key = "test-secret"

        class _Client:
            pass

        client = _Client()
        client.portfolio = portfolio
        adapter = PolymarketUSAdapter(cfg, client=client)
        adapter.FINALS_PAGE_PAUSE_SECONDS = 0.0
        return adapter

    def test_reconstructs_2015z_from_final_snapshots(self):
        async def run():
            # The venue's actual 2015z flow (partial snapshots of
            # each order interleaved; only each order's FINAL
            # snapshot counts): buy 98.92 @ .74 (fee 1.32), sell
            # 197.84 @ .47 (fee 3.43), buy-back 98.92 @ .94
            # (fee .39, ORDER_SIDE_BUY with SELL_SHORT intent).
            acts = [
                _trade(self.SLUG, "C", "ORDER_SIDE_BUY", 50.0, 0.94, 0.20),
                _trade(self.SLUG, "B", "ORDER_SIDE_SELL", 171.43, 0.47, 2.97),
                _trade(self.SLUG, "A", "ORDER_SIDE_BUY", 79.0, 0.74, 1.06),
                _trade(self.SLUG, "C", "ORDER_SIDE_BUY", 98.92, 0.94, 0.39),
                _trade(self.SLUG, "B", "ORDER_SIDE_SELL", 197.84, 0.47, 3.43),
                _trade(self.SLUG, "A", "ORDER_SIDE_BUY", 98.92, 0.74, 1.32),
            ]
            adapter = self._adapter(_FakePortfolioActivities(
                [{"activities": acts, "eof": True}]))
            flows = await adapter.get_market_trade_cashflows()
            flow = flows[self.SLUG]
            self.assertAlmostEqual(flow["pnl"], -78.3408, places=3)
            self.assertAlmostEqual(flow["net_qty"], 0.0)
            self.assertEqual(flow["orders"], 3)
        asyncio.run(run())

    def test_passive_maker_fill_reconstructs_flat_0445z_shape(self):
        # Regression (2026-12-08 stuck backlog): the 0445z window -
        # the bot's BUY (28.4 @ 0.89) filled PASSIVELY (a taker
        # crossed its resting limit) and its TP SELL (28.4 @ 0.99)
        # was the aggressor. The old aggressor-only read missed the
        # buy, counted the counterparty's aggressor SELL in its
        # place, and the reconstruction ended at net -56.80
        # (=-2 x 28.4): non-flat, so the window could never book.
        # With both legs attributed it ends flat at the true +2.84,
        # and the counterparty legs are never counted (orders == 2).
        async def run():
            slug = "cpc-btc-updown-15m-2026-12-08-0445z"
            bot_buy = _venue_order(
                "BOTBUY", slug, "ORDER_SIDE_BUY", 28.4, 0.89, 0.0,
                indicator=_BOT_IND, intent="ORDER_INTENT_BUY_LONG")
            cp_sell = _venue_order(
                "CPSELL", slug, "ORDER_SIDE_SELL", 28.4, 0.89, 0.0,
                indicator=_CP_IND, intent=_CP_INTENT)
            bot_sell = _venue_order(
                "BOTSELL", slug, "ORDER_SIDE_SELL", 28.4, 0.99, 0.0,
                indicator=_BOT_IND, intent="ORDER_INTENT_SELL_LONG")
            cp_buy = _venue_order(
                "CPBUY", slug, "ORDER_SIDE_BUY", 28.4, 0.99, 0.0,
                indicator=_CP_IND, intent=_CP_INTENT)
            acts = [
                # The bot's buy is the PASSIVE leg; the
                # counterparty's sell is the aggressor.
                _two_sided_trade(aggressor_order=cp_sell,
                                 passive_order=bot_buy),
                # The bot's TP sell is the AGGRESSOR leg.
                _two_sided_trade(aggressor_order=bot_sell,
                                 passive_order=cp_buy),
            ]
            adapter = self._adapter(_FakePortfolioActivities(
                [{"activities": acts, "eof": True}]))
            flows = await adapter.get_market_trade_cashflows()
            flow = flows[slug]
            self.assertAlmostEqual(flow["net_qty"], 0.0)
            self.assertAlmostEqual(flow["pnl"], 2.84, places=3)
            self.assertEqual(flow["orders"], 2)
        asyncio.run(run())

    def test_undeterminable_account_side_is_skipped(self):
        # Both legs carry the counterparty fingerprint: the
        # account's side cannot be determined, so the activity is
        # skipped rather than guessed (no market entry at all).
        async def run():
            slug = "cpc-btc-updown-15m-2026-12-08-0500z"
            a = _venue_order("X1", slug, "ORDER_SIDE_BUY", 10.0, 0.5,
                             0.0, indicator=_CP_IND, intent=_CP_INTENT)
            b = _venue_order("X2", slug, "ORDER_SIDE_SELL", 10.0, 0.5,
                             0.0, indicator=_CP_IND, intent=_CP_INTENT)
            acts = [_two_sided_trade(aggressor_order=a,
                                     passive_order=b)]
            adapter = self._adapter(_FakePortfolioActivities(
                [{"activities": acts, "eof": True}]))
            flows = await adapter.get_market_trade_cashflows()
            self.assertNotIn(slug, flows)
        asyncio.run(run())

    def test_cashflow_failure_is_none_fail_closed(self):
        async def run():
            adapter = self._adapter(_FakePortfolioActivities(
                exc=RuntimeError("venue down")))
            self.assertIsNone(await adapter.get_market_trade_cashflows())
        asyncio.run(run())


class TestReconcileBooksFullyExitedFromTrades(unittest.TestCase):
    def test_reconcile_books_bot_traded_fully_exited_market(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                probe = make_live_bot(tmp, IncidentStub(finals={}))
                today = probe._day_date
                noon = datetime.now(timezone.utc).replace(
                    hour=12, minute=0, second=0, microsecond=0)
                epoch = int(noon.timestamp())
                venue_slug = f"cpc-btc-updown-15m-{today}-1200z"
                manual_slug = f"cpc-btc-updown-15m-{today}-1215z"
                # The bot's own stream proves IT traded the 1200z
                # market (entry event); the 1215z market has venue
                # flow but no bot events (manual flow — never booked).
                with open(os.path.join(tmp, "events.jsonl"), "a",
                          encoding="utf-8") as fh:
                    fh.write(json.dumps({
                        "event": "entry",
                        "slug": f"btc-updown-15m-{epoch}"}) + "\n")
                flows = {
                    venue_slug: {"pnl": -78.3408, "net_qty": 0.0,
                                 "orders": 3},
                    manual_slug: {"pnl": 500.0, "net_qty": 0.0,
                                  "orders": 1},
                }
                stub = IncidentStub(finals={}, flows=flows)
                bot = make_live_bot(tmp, stub)
                await bot.reconcile_ledger()
                self.assertIn(venue_slug, bot._booked_windows)
                entry = bot._booked_windows[venue_slug]
                self.assertAlmostEqual(entry["pnl"], -78.3408)
                self.assertEqual(entry["source"],
                                 "startup_reconcile_trades")
                self.assertNotIn(manual_slug, bot._booked_windows)
                self.assertAlmostEqual(bot._cum_pnl, -78.3408)
        asyncio.run(run())

    def test_nonflat_reconstruction_not_booked(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                probe = make_live_bot(tmp, IncidentStub(finals={}))
                today = probe._day_date
                noon = datetime.now(timezone.utc).replace(
                    hour=12, minute=0, second=0, microsecond=0)
                epoch = int(noon.timestamp())
                venue_slug = f"cpc-btc-updown-15m-{today}-1200z"
                with open(os.path.join(tmp, "events.jsonl"), "a",
                          encoding="utf-8") as fh:
                    fh.write(json.dumps({
                        "event": "entry",
                        "slug": f"btc-updown-15m-{epoch}"}) + "\n")
                flows = {venue_slug: {"pnl": -10.0, "net_qty": 25.0,
                                      "orders": 1}}
                bot = make_live_bot(
                    tmp, IncidentStub(finals={}, flows=flows))
                await bot.reconcile_ledger()
                self.assertEqual(bot._booked_windows, {})
        asyncio.run(run())


class TestReconcileBooksPassiveFillWindow(unittest.TestCase):
    """End-to-end replay of the 0445z shape through the startup
    reconcile: a bot-traded, fully-exited market whose entry filled
    as maker (passive) books from the venue TRADE activities via
    source=startup_reconcile_trades - the path that was permanently
    stuck before the both-legs attribution fix."""

    def test_0445z_shape_books_via_trades_pass(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                probe = make_live_bot(tmp, IncidentStub(finals={}))
                today = probe._day_date
                noon = datetime.now(timezone.utc).replace(
                    hour=12, minute=0, second=0, microsecond=0)
                epoch = int(noon.timestamp())
                venue_slug = f"cpc-btc-updown-15m-{today}-1200z"
                with open(os.path.join(tmp, "events.jsonl"), "a",
                          encoding="utf-8") as fh:
                    fh.write(json.dumps({
                        "event": "entry",
                        "slug": f"btc-updown-15m-{epoch}"}) + "\n")
                bot_buy = _venue_order(
                    "BOTBUY", venue_slug, "ORDER_SIDE_BUY", 28.4, 0.89,
                    0.0, indicator=_BOT_IND,
                    intent="ORDER_INTENT_BUY_LONG")
                cp_sell = _venue_order(
                    "CPSELL", venue_slug, "ORDER_SIDE_SELL", 28.4,
                    0.89, 0.0, indicator=_CP_IND, intent=_CP_INTENT)
                bot_sell = _venue_order(
                    "BOTSELL", venue_slug, "ORDER_SIDE_SELL", 28.4,
                    0.99, 0.0, indicator=_BOT_IND,
                    intent="ORDER_INTENT_SELL_LONG")
                cp_buy = _venue_order(
                    "CPBUY", venue_slug, "ORDER_SIDE_BUY", 28.4, 0.99,
                    0.0, indicator=_CP_IND, intent=_CP_INTENT)
                acts = [
                    _two_sided_trade(aggressor_order=cp_sell,
                                     passive_order=bot_buy),
                    _two_sided_trade(aggressor_order=bot_sell,
                                     passive_order=cp_buy),
                ]
                real = _real_adapter(acts)

                class _RealFlowStub(IncidentStub):
                    async def get_market_trade_cashflows(self):
                        return await real.get_market_trade_cashflows()

                bot = make_live_bot(tmp, _RealFlowStub(finals={}))
                await bot.reconcile_ledger()
                self.assertIn(venue_slug, bot._booked_windows)
                entry = bot._booked_windows[venue_slug]
                self.assertAlmostEqual(entry["pnl"], 2.84, places=3)
                self.assertEqual(entry["source"],
                                 "startup_reconcile_trades")
                self.assertAlmostEqual(bot._cum_pnl, 2.84, places=3)
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
