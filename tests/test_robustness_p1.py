"""Phase 1 robustness tests (2026-12-08, the operator: "build them all").

Covers the five build items:
  1. CONTINUOUS RECONCILIATION (venue-reconciliation spec Fix 1):
     mid-window venue divergences are adopted on the reconcile
     cadence through the Fix 3 report-only path.
  2. CANCEL VERIFICATION (spec Fix 2): a cancel read is verified by
     bounded read-back retries and/or the venue positions record;
     the 2026-12-07 secret fill (cancels reporting 0.0 against a
     real 28.4 sh position) is corrected from venue truth, and a
     cancel no channel can verify freezes THAT LEG only.
  3. EXIT-PATH REDUNDANCY: an exit is confirmed by order read-back
     OR venue position delta; repeat placements escalate along the
     seconds-to-close ladder; an exit no channel can confirm emits
     exit_unconfirmed and is never booked as exited.
  4. $1,000 TRAINING-BUDGET STOP: venue-final bookings at/after the
     live-flip anchor window accumulate in-process; at -$1,000 the
     bot refuses entries itself (exits continue), persists the
     trigger across restarts, and surfaces anchor + cumulative in
     status.json.
  5. IDEMPOTENT PLACEMENT: a deterministic client-id journal; a
     working intent is adopted from the venue's open orders after a
     restart instead of being placed a second time; an intent whose
     order cannot be proven present or gone blocks placement.

All mocked/offline — no network, no real orders.
"""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

from bot import Bot, _OpenOrderState
from config import Config
from discovery import MarketWindow
from execution import OrderResult
from gateway import GatewayBlocked
from reporting import Reporter
from strategy import Signal


UP = "up-token"
DOWN = "down-token"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}
# The 2026-12-07 secret fill (window ...0445z): order E6KD7XSG55P4
# filled 28.4 sh UP @ 0.89 ($25.28) while every read-back failed and
# three TTL cancels each reported filled_shares = 0.0.
SECRET_FILL_VENUE = {"qty_bought": 28.4, "qty_sold": 0.0,
                     "net": 28.4, "avg_px": 0.89, "cost": 25.276,
                     "realized": 0.0}


def make_window(seconds_remaining: float = 600.0) -> MarketWindow:
    end = datetime.now(timezone.utc) + timedelta(
        seconds=seconds_remaining)
    start = end - timedelta(seconds=900)
    return MarketWindow(
        slug=f"btc-updown-15m-{int(start.timestamp())}",
        title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=end,
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test")


class RobustStub:
    """Scriptable live-adapter double."""

    LIVE_IMPLEMENTED = True

    def __init__(self, venue=None):
        # venue=None means the positions record is UNREADABLE.
        self.venue = venue
        self.placed: list[dict] = []
        self.place_results: list[OrderResult] = []
        self.cancel_results: dict[str, OrderResult] = {}
        self.status_results: dict[str, OrderResult | None] = {}
        self.open_order_match: OrderResult | None = None
        self.find_calls = 0
        self.latency = None

    async def place_limit_order(self, *, window, label, instrument_id,
                                side, limit_price, shares):
        self.placed.append({"side": side, "label": label,
                            "shares": shares,
                            "limit_price": limit_price})
        if self.place_results:
            return self.place_results.pop(0)
        return OrderResult(order_id=f"stub-{len(self.placed)}",
                           status="filled", filled_shares=shares,
                           avg_price=limit_price)

    async def cancel_order(self, order_id):
        return self.cancel_results.get(
            order_id,
            OrderResult(order_id=order_id, status="cancelled"))

    async def get_order_status(self, order_id):
        return self.status_results.get(order_id)

    async def find_open_order(self, *, slug, label, side, limit_price,
                              shares, tick_size, window_start_ts):
        self.find_calls += 1
        return self.open_order_match

    async def get_available_balance(self):
        return 2500.0

    async def get_market_position(self, slug):
        if self.venue is None:
            return None
        return dict(self.venue)

    async def settle_position(self, position, won):
        return None

    async def get_market_finals(self):
        return None

    async def get_market_trade_cashflows(self):
        return None


def make_live_bot(tmp: str, adapter, **cfg_overrides) -> Bot:
    cfg = Config()
    cfg.dry_run = False
    cfg.order_ttl_seconds = 0.01
    cfg.cancel_verify_delay_seconds = 0.0
    for key, value in cfg_overrides.items():
        setattr(cfg, key, value)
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
    with open(path) as fh:
        return [json.loads(line) for line in fh if line.strip()]


def read_status(tmp: str) -> dict:
    with open(os.path.join(tmp, "status.json")) as fh:
        return json.load(fh)


def buy_signal(shares: float = 28.4, price: float = 0.89) -> Signal:
    return Signal(kind="BUY", label="UP", token_id=UP,
                  limit_price=price, shares=shares, usdc=0.0,
                  fair=0.95, edge_cents=5.0, reason="test buy")


def sell_signal(shares: float = 30.0, price: float = 0.55) -> Signal:
    return Signal(kind="SELL", label="UP", token_id=UP,
                  limit_price=price, shares=shares, usdc=0.0,
                  fair=0.35, edge_cents=0.0, reason="test exit",
                  exit_rule="stop_loss", exit_bid_price=price)


def order_state(order_id: str, signal: Signal,
                result_status: str = "open") -> _OpenOrderState:
    return _OpenOrderState(
        OrderResult(order_id=order_id, status=result_status,
                    confirmed=False), signal)


# ------------------------------------------ 1. continuous reconcile
class TestContinuousReconciliation(unittest.TestCase):
    def test_secret_fill_adopted_on_cadence(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(SECRET_FILL_VENUE))
                bot = make_live_bot(tmp, adapter)
                await bot._reconcile_once()
                pos = bot.strategy.position
                self.assertIsNotNone(pos)
                self.assertEqual(pos.label, "UP")
                self.assertAlmostEqual(pos.shares, 28.4)
                self.assertAlmostEqual(pos.entry_price, 0.89)
                self.assertFalse(bot._entries_halted())
                events = read_events(tmp)
                divs = [e for e in events
                        if e["event"] == "divergence_detected"]
                self.assertEqual(len(divs), 1)
                self.assertEqual(divs[0]["source"], "continuous")
                self.assertTrue(divs[0]["reconciled"])
                self.assertEqual(
                    [e for e in events if e["event"] == "fuse_halt"],
                    [])
                self.assertEqual(bot._reconcile_stats["checks"], 1)
                self.assertEqual(bot._reconcile_stats["divergences"], 1)
        asyncio.run(run())

    def test_agreement_is_quiet_and_syncs(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(EMPTY_VENUE))
                bot = make_live_bot(tmp, adapter)
                await bot._reconcile_once()
                await bot._reconcile_once()
                events = read_events(tmp)
                self.assertEqual(
                    [e for e in events
                     if e["event"] == "divergence_detected"], [])
                oks = [e for e in events
                       if e["event"] == "reconcile_ok"]
                self.assertEqual(len(oks), 1)  # once per window
                self.assertEqual(bot._reconcile_stats["checks"], 2)
        asyncio.run(run())

    def test_defers_while_order_unresolved(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(SECRET_FILL_VENUE))
                bot = make_live_bot(tmp, adapter)
                bot._open_orders["o1"] = order_state("o1", buy_signal())
                await bot._reconcile_once()
                # The order's own resolution path owns its fill;
                # adoption must not double-apply it.
                self.assertIsNone(bot.strategy.position)
                self.assertEqual(bot._reconcile_stats["checks"], 0)
        asyncio.run(run())


# ------------------------------------------ 2. cancel verification
class TestCancelVerification(unittest.TestCase):
    def test_dec7_secret_fill_corrected_from_positions(self):
        # Replay of 2026-12-07: the cancel read REPORTS 0.0 filled
        # (confirmed, and wrong); the positions record proves the
        # fill. The order must come back corrected + confirmed, and
        # the TTL flow must apply the fill exactly once.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(SECRET_FILL_VENUE))
                adapter.cancel_results["o1"] = OrderResult(
                    order_id="o1", status="cancelled",
                    filled_shares=0.0, confirmed=True)
                bot = make_live_bot(tmp, adapter)
                state = order_state("o1", buy_signal())
                bot._open_orders["o1"] = state
                final, verified = await bot._cancel_and_verify(
                    "o1", state, context="ttl")
                self.assertTrue(verified)
                self.assertTrue(final.venue_corrected)
                self.assertAlmostEqual(final.filled_shares, 28.4)
                self.assertAlmostEqual(final.avg_price, 0.89)
                # Full TTL flow applies it: position + entry event.
                await bot._ttl_cancel("o1", lambda: 100_000.0)
                pos = bot.strategy.position
                self.assertIsNotNone(pos)
                self.assertAlmostEqual(pos.shares, 28.4)
                events = read_events(tmp)
                self.assertTrue(any(
                    e["event"] == "cancel_venue_corrected"
                    for e in events))
                self.assertTrue(any(e["event"] == "entry"
                                    for e in events))
                self.assertIsNone(
                    bot.gateway.leg_frozen_reason(UP))
        asyncio.run(run())

    def test_unverifiable_cancel_freezes_leg_only(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=None)  # positions unreadable
                adapter.cancel_results["o2"] = OrderResult(
                    order_id="o2", status="cancelled",
                    filled_shares=0.0, confirmed=False,
                    message="post-cancel read failed")
                bot = make_live_bot(tmp, adapter)
                state = order_state("o2", buy_signal())
                bot._open_orders["o2"] = state
                await bot._ttl_cancel("o2", lambda: 100_000.0)
                # The frozen leg refuses entries; the window does
                # NOT lock, and the other leg stays open.
                self.assertIsNotNone(bot.gateway.leg_frozen_reason(UP))
                self.assertIsNone(bot.gateway.leg_frozen_reason(DOWN))
                self.assertFalse(bot.gateway.lock_engaged())
                with self.assertRaises(GatewayBlocked) as ctx:
                    bot.gateway.assert_can_enter(
                        side="BUY", label="UP", current=None,
                        additional_usd=10.0, override_fired=False,
                        token_id=UP)
                self.assertEqual(ctx.exception.kind, "leg_frozen")
                bot.gateway.assert_can_enter(
                    side="BUY", label="DOWN", current=None,
                    additional_usd=10.0, override_fired=False,
                    token_id=DOWN)  # must not raise
                events = read_events(tmp)
                self.assertTrue(any(
                    e["event"] == "leg_entry_frozen" for e in events))
                # Nothing was booked from the unverifiable read.
                self.assertIsNone(bot.strategy.position)
        asyncio.run(run())

    def test_readback_retry_verifies(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(EMPTY_VENUE))
                adapter.cancel_results["o3"] = OrderResult(
                    order_id="o3", status="cancelled",
                    filled_shares=0.0, confirmed=False,
                    message="post-cancel read failed")
                adapter.status_results["o3"] = OrderResult(
                    order_id="o3", status="filled",
                    filled_shares=28.4, avg_price=0.89)
                bot = make_live_bot(tmp, adapter)
                state = order_state("o3", buy_signal())
                final, verified = await bot._cancel_and_verify(
                    "o3", state, context="ttl")
                self.assertTrue(verified)
                self.assertAlmostEqual(final.filled_shares, 28.4)
                self.assertFalse(final.venue_corrected)
        asyncio.run(run())

    def test_cancel_verified_flat_by_positions(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(EMPTY_VENUE))
                adapter.cancel_results["o4"] = OrderResult(
                    order_id="o4", status="cancelled",
                    filled_shares=0.0, confirmed=False,
                    message="post-cancel read failed")
                bot = make_live_bot(tmp, adapter)
                state = order_state("o4", buy_signal())
                final, verified = await bot._cancel_and_verify(
                    "o4", state, context="ttl")
                # Read-back retries found nothing (stub returns
                # None), but the venue positions record agrees the
                # order never landed: verified flat.
                self.assertTrue(verified)
                self.assertTrue(final.confirmed)
                self.assertAlmostEqual(final.filled_shares, 0.0)
        asyncio.run(run())

    def test_freeze_lifts_when_reconciliation_agrees(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(EMPTY_VENUE))
                bot = make_live_bot(tmp, adapter)
                bot.gateway.freeze_leg(UP, "test freeze")
                self.assertIsNotNone(bot.gateway.leg_frozen_reason(UP))
                await bot._reconcile_once()
                self.assertIsNone(bot.gateway.leg_frozen_reason(UP))
                events = read_events(tmp)
                self.assertTrue(any(
                    e["event"] == "leg_entry_unfrozen"
                    for e in events))
        asyncio.run(run())


# ------------------------------------------ 3. exit-path redundancy
class TestExitRedundancy(unittest.TestCase):
    def _bot_with_position(self, tmp, adapter):
        bot = make_live_bot(tmp, adapter)
        bot.strategy.apply_buy_fill(UP, "UP", 30.0, 0.70,
                                    100_000.0, time.time())
        return bot

    def test_exit_confirmed_by_position_delta(self):
        # The exit's cancel read fails unconfirmed and read-back
        # retries find nothing — but the venue position is GONE:
        # the position delta confirms the exit, fills corrected.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(EMPTY_VENUE))
                adapter.cancel_results["x1"] = OrderResult(
                    order_id="x1", status="cancelled",
                    filled_shares=0.0, avg_price=0.0, confirmed=False,
                    message="post-cancel read failed")
                bot = self._bot_with_position(tmp, adapter)
                state = order_state("x1", sell_signal())
                bot._open_orders["x1"] = state
                await bot._ttl_cancel("x1", lambda: 100_000.0)
                self.assertIsNone(bot.strategy.position)
                events = read_events(tmp)
                self.assertTrue(any(
                    e["event"] == "cancel_venue_corrected"
                    for e in events))
                self.assertTrue(any(e["event"] == "exit"
                                    for e in events))
                self.assertEqual(
                    [e for e in events
                     if e["event"] == "exit_unconfirmed"], [])
        asyncio.run(run())

    def test_exit_unconfirmed_is_loud_and_never_booked(self):
        # Trade-1 shape (2026-12-07): the exit cannot be confirmed
        # by either channel. It must surface loudly, the position
        # must stay open (never booked as exited), and the leg —
        # not the window — carries the freeze.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=None)
                adapter.cancel_results["x2"] = OrderResult(
                    order_id="x2", status="cancelled",
                    filled_shares=0.0, confirmed=False,
                    message="post-cancel read failed")
                bot = self._bot_with_position(tmp, adapter)
                state = order_state("x2", sell_signal())
                bot._open_orders["x2"] = state
                await bot._ttl_cancel("x2", lambda: 100_000.0)
                pos = bot.strategy.position
                self.assertIsNotNone(pos)
                self.assertAlmostEqual(pos.shares, 30.0)
                events = read_events(tmp)
                unconf = [e for e in events
                          if e["event"] == "exit_unconfirmed"]
                self.assertEqual(len(unconf), 1)
                self.assertEqual(unconf[0]["order_id"], "x2")
                self.assertAlmostEqual(
                    unconf[0]["shares_remaining"], 30.0)
                self.assertEqual(
                    [e for e in events if e["event"] == "exit"], [])
        asyncio.run(run())

    def test_exit_ladder_escalates_by_tau(self):
        with tempfile.TemporaryDirectory() as tmp:
            adapter = RobustStub(venue=dict(EMPTY_VENUE))
            bot = make_live_bot(tmp, adapter)
            # First attempt: patient — the signal price stands.
            sig = sell_signal(price=0.50)
            bot._apply_exit_ladder(sig)
            self.assertAlmostEqual(sig.limit_price, 0.50)
            bot._exit_attempts[UP] = 1
            # tau ~100 s (marketable horizon): cross 1 tick.
            bot.window = make_window(seconds_remaining=100.0)
            sig = sell_signal(price=0.50)
            bot._apply_exit_ladder(sig)
            self.assertAlmostEqual(sig.limit_price, 0.49)
            # tau ~30 s (sweep horizon): cross 3 ticks.
            bot.window = make_window(seconds_remaining=30.0)
            sig = sell_signal(price=0.50)
            bot._apply_exit_ladder(sig)
            self.assertAlmostEqual(sig.limit_price, 0.47)
            # tau ~5 s (force-close horizon): floor sweep.
            bot.window = make_window(seconds_remaining=5.0)
            sig = sell_signal(price=0.50)
            bot._apply_exit_ladder(sig)
            self.assertAlmostEqual(sig.limit_price, 0.01)
            events = read_events(tmp)
            self.assertEqual(
                len([e for e in events
                     if e["event"] == "exit_escalated"]), 3)


# ------------------------------------------ 4. budget stop
POST_ANCHOR_A = "cpc-btc-updown-15m-2026-12-08-0400z"
POST_ANCHOR_B = "cpc-btc-updown-15m-2026-12-08-0415z"
PRE_ANCHOR = "cpc-btc-updown-15m-2026-12-07-1200z"


class TestBudgetStop(unittest.TestCase):
    def test_counts_only_post_anchor_bookings(self):
        with tempfile.TemporaryDirectory() as tmp:
            adapter = RobustStub(venue=dict(EMPTY_VENUE))
            bot = make_live_bot(tmp, adapter)
            bot._booked_windows = {
                PRE_ANCHOR: {"pnl": -500.0, "date": "2026-12-07",
                             "source": "test"},
                POST_ANCHOR_A: {"pnl": -17.646, "date": "2026-12-08",
                                "source": "test"},
            }
            bot._load_budget_state()
            self.assertAlmostEqual(bot._budget_cumulative(), -17.646)
            self.assertFalse(bot._budget_stopped())
            status = read_status(tmp)
            self.assertAlmostEqual(
                status["live_budget_cumulative_pnl_usdc"], -17.646)
            self.assertEqual(status["live_budget_anchor_ts"],
                             1796699460.0)
            self.assertFalse(status["live_budget_triggered"])

    def test_trigger_refuses_entries_exits_continue_persists(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(EMPTY_VENUE))
                bot = make_live_bot(tmp, adapter)
                bot._book_window(POST_ANCHOR_A, -600.0,
                                  source="window_close")
                self.assertFalse(bot._budget_stopped())
                bot._book_window(POST_ANCHOR_B, -450.0,
                                  source="window_close")
                self.assertTrue(bot._budget_stopped())
                self.assertAlmostEqual(bot._budget_cumulative(),
                                       -1050.0)
                events = read_events(tmp)
                trig = [e for e in events
                        if e["event"] == "budget_stop_triggered"]
                self.assertEqual(len(trig), 1)
                self.assertEqual(trig[0]["crossing_slug"],
                                 POST_ANCHOR_B)
                self.assertAlmostEqual(
                    trig[0]["cumulative_live_pnl_usdc"], -1050.0)
                status = read_status(tmp)
                self.assertTrue(status["live_budget_triggered"])
                self.assertAlmostEqual(
                    status["live_budget_remaining_usdc"], -50.0)
                # Entries refused in-process...
                await bot._execute(buy_signal(), spot=100_000.0)
                self.assertEqual(adapter.placed, [])
                # ...exits still execute.
                bot.strategy.apply_buy_fill(UP, "UP", 10.0, 0.70,
                                            100_000.0, time.time())
                adapter.venue = {"qty_bought": 10.0, "qty_sold": 0.0,
                                 "net": 10.0, "avg_px": 0.70,
                                 "cost": 7.0, "realized": 0.0}
                await bot._execute(sell_signal(shares=10.0),
                                   spot=100_000.0)
                self.assertEqual(len(adapter.placed), 1)
                self.assertEqual(adapter.placed[0]["side"], "SELL")
                # The trigger persists across a restart.
                bot2 = make_live_bot(tmp, RobustStub(
                    venue=dict(EMPTY_VENUE)))
                self.assertTrue(bot2._budget_stopped())
                self.assertAlmostEqual(bot2._budget_cumulative(),
                                       -1050.0)
        asyncio.run(run())


# ------------------------------------------ 5. idempotent placement
class TestIdempotentPlacement(unittest.TestCase):
    def test_restart_adopts_resting_order_no_duplicate(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                # Process A places an order that stays working.
                adapter_a = RobustStub(venue=dict(EMPTY_VENUE))
                adapter_a.place_results = [OrderResult(
                    order_id="ord-1", status="open",
                    filled_shares=0.0, confirmed=True)]
                bot_a = make_live_bot(tmp, adapter_a)
                result_a = await bot_a._place_via_gateway(
                    buy_signal(), dict(
                        window=bot_a.window, label="UP",
                        instrument_id=UP, side="BUY",
                        limit_price=0.89, shares=28.4))
                self.assertIsNotNone(result_a)
                self.assertEqual(len(adapter_a.placed), 1)
                self.assertIn(
                    "cpc-btc-updown-15m-", list(bot_a._order_journal)[0])
                # Process B (restart): fresh gateway, the order is
                # still resting at the venue. The same signal must
                # ADOPT it — never place a second economic order.
                adapter_b = RobustStub(venue=dict(EMPTY_VENUE))
                adapter_b.open_order_match = OrderResult(
                    order_id="ord-1", status="open",
                    filled_shares=0.0, confirmed=True)
                bot_b = make_live_bot(tmp, adapter_b)
                bot_b.window = bot_a.window  # same venue slug
                result_b = await bot_b._place_via_gateway(
                    buy_signal(), dict(
                        window=bot_b.window, label="UP",
                        instrument_id=UP, side="BUY",
                        limit_price=0.89, shares=28.4))
                self.assertIsNotNone(result_b)
                self.assertEqual(result_b.order_id, "ord-1")
                self.assertEqual(adapter_b.placed, [])
                self.assertEqual(adapter_b.find_calls, 1)
                self.assertIn("ord-1", bot_b._gateway_keys)
                events = read_events(tmp)
                self.assertTrue(any(e["event"] == "order_reused"
                                    for e in events))
        asyncio.run(run())

    def test_unprovable_working_intent_blocks_placement(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter_a = RobustStub(venue=dict(EMPTY_VENUE))
                adapter_a.place_results = [OrderResult(
                    order_id="ord-1", status="open",
                    filled_shares=0.0, confirmed=True)]
                bot_a = make_live_bot(tmp, adapter_a)
                await bot_a._place_via_gateway(
                    buy_signal(), dict(
                        window=bot_a.window, label="UP",
                        instrument_id=UP, side="BUY",
                        limit_price=0.89, shares=28.4))
                # Restart; the venue lookup cannot prove the order
                # present or gone -> placement refused, nothing sent.
                adapter_b = RobustStub(venue=dict(EMPTY_VENUE))
                adapter_b.open_order_match = None
                bot_b = make_live_bot(tmp, adapter_b)
                bot_b.window = bot_a.window  # same venue slug
                result_b = await bot_b._place_via_gateway(
                    buy_signal(), dict(
                        window=bot_b.window, label="UP",
                        instrument_id=UP, side="BUY",
                        limit_price=0.89, shares=28.4))
                self.assertIsNone(result_b)
                self.assertEqual(adapter_b.placed, [])
                events = read_events(tmp)
                self.assertTrue(any(
                    e["event"] == "order_reuse_unresolved"
                    for e in events))
        asyncio.run(run())

    def test_terminal_intent_frees_next_seq(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = RobustStub(venue=dict(EMPTY_VENUE))
                adapter.place_results = [OrderResult(
                    order_id="ord-1", status="open",
                    filled_shares=0.0, confirmed=True)]
                bot = make_live_bot(tmp, adapter)
                await bot._place_via_gateway(
                    buy_signal(), dict(
                        window=bot.window, label="UP",
                        instrument_id=UP, side="BUY",
                        limit_price=0.89, shares=28.4))
                # The order resolves (cancel read, confirmed flat):
                # the intent is terminal, so the next placement is a
                # NEW intent (seq 1) and goes to the venue.
                bot._gateway_confirm_cancel(
                    "ord-1", OrderResult(order_id="ord-1",
                                         status="cancelled",
                                         filled_shares=0.0,
                                         confirmed=True))
                result = await bot._place_via_gateway(
                    buy_signal(), dict(
                        window=bot.window, label="UP",
                        instrument_id=UP, side="BUY",
                        limit_price=0.89, shares=28.4))
                self.assertIsNotNone(result)
                self.assertEqual(len(adapter.placed), 2)
                client_ids = list(bot._order_journal)
                self.assertTrue(any(cid.endswith(":1")
                                    for cid in client_ids))
        asyncio.run(run())


# ------------------------------------------ adapter surface
class TestAdapterVerificationSurface(unittest.TestCase):
    def test_us_adapter_status_and_find(self):
        from execution import PolymarketUSAdapter

        class FakeOrders:
            def __init__(self, parent):
                self.parent = parent

            def create(self, params):
                raise AssertionError("no creates in this test")

            def retrieve(self, order_id):
                return {"order": self.parent.order_state}

            def cancel(self, order_id, params):
                return None

            def list(self, params):
                return {"orders": self.parent.open_orders}

        class FakeClient:
            def __init__(self):
                self.order_state = {
                    "id": "ord-9", "state": "ORDER_STATE_FILLED",
                    "cumQuantity": 28.4,
                    "avgPx": {"value": "0.89", "currency": "USD"},
                }
                self.open_orders = [{
                    "id": "ord-9", "marketSlug": "cpc-test",
                    "intent": "ORDER_INTENT_BUY_LONG",
                    "price": {"value": "0.89"},
                    "quantity": 28.4, "state": "ORDER_STATE_NEW",
                    "cumQuantity": 0,
                    "createTime": "2026-12-08T04:00:10Z",
                }]
                self.orders = FakeOrders(self)

        async def run():
            cfg = Config()
            cfg.us_api_key_id = "test-key-id"
            cfg.us_secret_key = "test-secret-key"
            adapter = PolymarketUSAdapter(cfg, client=FakeClient())
            adapter._orders["ord-9"] = {"slug": "cpc-test",
                                        "label": "UP"}
            status = await adapter.get_order_status("ord-9")
            self.assertIsNotNone(status)
            self.assertEqual(status.status, "filled")
            self.assertAlmostEqual(status.filled_shares, 28.4)
            self.assertIsNone(await adapter.get_order_status("nope"))
            found = await adapter.find_open_order(
                slug="cpc-test", label="UP", side="BUY",
                limit_price=0.89, shares=28.4, tick_size=0.01,
                window_start_ts=datetime(
                    2026, 12, 8, 4, 0,
                    tzinfo=timezone.utc).timestamp())
            self.assertIsNotNone(found)
            self.assertEqual(found.order_id, "ord-9")
            missing = await adapter.find_open_order(
                slug="cpc-test", label="UP", side="BUY",
                limit_price=0.50, shares=28.4, tick_size=0.01,
                window_start_ts=datetime(
                    2026, 12, 8, 4, 0,
                    tzinfo=timezone.utc).timestamp())
            self.assertIsNone(missing)
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
