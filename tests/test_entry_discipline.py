"""Tests for the ENTRY DISCIPLINE fixes (gateway invariants vii-ix):

  FIX A — capture re-entry guard: after a full-value capture exit
  (bid >= FULL_VALUE_CAPTURE_BID, Signal.exit_is_capture) on a leg,
  that leg is closed to re-entry for the rest of the window. The
  capture itself is good (one 2026-10-18 window: +$25.00 realized
  vs -$100.35 held); the capture -> re-enter at 0.95-0.978 ->
  capture loop is the defect (repeatedly locked small losses,
  +$15-67/window forgone vs holding in post-mortems 2026-10-17/18).

  FIX B — (1) no NEW entries with < LATE_ENTRY_CUTOFF_SECONDS (90)
  remaining; (2) after a stop_loss / thesis_break exit on a leg, no
  re-entry on that leg for the rest of the window. Evidence: the
  -$147.87 window of 2026-10-18 — 196 sh re-bought at 0.51 with
  ~63 s left after a stop-out -> -$100 straight to settlement.
  Take-profit / capture exits do NOT trigger the post-stop guard.

Coverage: gateway-level checks + assert_can_enter/place wiring,
bot-level dry-run enforcement (fills applied via _apply_fill_delta
register the closures; _execute refuses and reports gateway_block +
entry_discipline_block learning records, deduped per window), the
strategy's exit_is_capture marker, and window-roll reset in both.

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

from bot import Bot, _OpenOrderState
from config import Config
from discovery import MarketWindow
from execution import OrderResult
from gateway import ExecutionGateway, GatewayBlocked
from reporting import Reporter
from strategy import Signal
from tests.test_exit_redesign import run_steps, up_position

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}


def make_gateway() -> ExecutionGateway:
    cfg = Config()
    gw = ExecutionGateway(cfg)
    gw.begin_window("slug-1", dict(EMPTY_VENUE))
    return gw


def try_enter(gw, token=UP, label="UP", side="BUY", tau=600.0, **kw):
    """assert_can_enter with the discipline inputs; returns the
    GatewayBlocked kind, or None when the entry is allowed."""
    try:
        gw.assert_can_enter(side=side, label=label, current=None,
                            additional_usd=5.0, override_fired=False,
                            token_id=token, seconds_remaining=tau, **kw)
    except GatewayBlocked as blocked:
        return blocked.kind
    return None


# ------------------------------------------------------------- gateway: A
class TestCaptureReentryGuard(unittest.TestCase):
    def test_capture_closes_same_leg_only(self):
        gw = make_gateway()
        self.assertIsNone(try_enter(gw, UP, "UP"))
        gw.note_capture_exit("slug-1", UP)
        self.assertEqual(try_enter(gw, UP, "UP"), "capture_reentry")
        # Opposite leg stays open.
        self.assertIsNone(try_enter(gw, DOWN, "DOWN"))
        # The two guards are distinct: a capture note is not a stop.
        self.assertIsNone(gw.check_post_stop_reentry(UP))
        self.assertTrue(gw.capture_closed(UP))
        self.assertFalse(gw.stop_closed(UP))

    def test_exits_are_never_blocked_by_the_guard(self):
        gw = make_gateway()
        gw.note_capture_exit("slug-1", UP)
        gw.note_stop_exit("slug-1", UP)
        self.assertIsNone(try_enter(gw, UP, "UP", side="SELL"))

    def test_capture_guard_resets_at_window_roll(self):
        gw = make_gateway()
        gw.note_capture_exit("slug-1", UP)
        self.assertEqual(try_enter(gw, UP, "UP"), "capture_reentry")
        gw.begin_window("slug-2", dict(EMPTY_VENUE))
        self.assertIsNone(try_enter(gw, UP, "UP"))

    def test_place_refuses_before_reaching_adapter(self):
        async def run():
            gw = make_gateway()
            gw.note_capture_exit("slug-1", UP)
            placed = []

            class _Adapter:
                async def place_limit_order(self, **kwargs):
                    placed.append(kwargs)
                    return OrderResult("x", "filled", 10.0, 0.5)

            with self.assertRaises(GatewayBlocked) as ctx:
                await gw.place(
                    _Adapter(), key=gw.next_key("slug-1"), side="BUY",
                    label="UP", current=None, additional_usd=5.0,
                    override_fired=False,
                    place_kwargs=dict(window=None, label="UP",
                                      instrument_id=UP, side="BUY",
                                      limit_price=0.5, shares=10.0),
                    token_id=UP, seconds_remaining=600.0)
            self.assertEqual(ctx.exception.kind, "capture_reentry")
            self.assertEqual(placed, [])  # never reached the venue

        asyncio.run(run())


# ------------------------------------------------------------- gateway: B
class TestPostStopAndLateWindow(unittest.TestCase):
    def test_stop_exit_closes_leg_thesis_break_too(self):
        gw = make_gateway()
        gw.note_stop_exit("slug-1", UP)
        self.assertEqual(try_enter(gw, UP, "UP"), "post_stop_reentry")
        self.assertIsNone(try_enter(gw, DOWN, "DOWN"))
        # ... and a stop note is not a capture note.
        self.assertIsNone(gw.check_capture_reentry(UP))

    def test_post_stop_guard_resets_at_window_roll(self):
        gw = make_gateway()
        gw.note_stop_exit("slug-1", DOWN)
        self.assertEqual(try_enter(gw, DOWN, "DOWN"), "post_stop_reentry")
        gw.begin_window("slug-2", dict(EMPTY_VENUE))
        self.assertIsNone(try_enter(gw, DOWN, "DOWN"))

    def test_no_notes_no_block(self):
        # The take-profit case at the gateway level: TP exits never
        # call either note_* method, so a plain window admits
        # re-entry (governed only by turnover/cooldown/round trips).
        gw = make_gateway()
        self.assertIsNone(try_enter(gw, UP, "UP"))

    def test_late_window_cutoff(self):
        gw = make_gateway()  # LATE_ENTRY_CUTOFF_SECONDS default 240
        # (raised from 90 on 2026-10-20 — the live trade that day
        # entered with ~111 s left and was stopped out in 30 s).
        self.assertIsNone(try_enter(gw, tau=300.0))
        self.assertEqual(try_enter(gw, tau=120.0), "late_window")
        self.assertEqual(try_enter(gw, tau=60.0), "late_window")
        # Boundary: exactly at the cutoff is still allowed (block is
        # strictly below); unknown remaining time never blocks.
        self.assertIsNone(try_enter(gw, tau=240.0))
        self.assertIsNone(try_enter(gw, tau=None))

    def test_discipline_skipped_without_inputs(self):
        # Back-compat: callers that pass no token/tau (exits paths,
        # older call sites) are not discipline-checked.
        gw = make_gateway()
        gw.note_capture_exit("slug-1", UP)
        gw.note_stop_exit("slug-1", UP)
        try:
            gw.assert_can_enter(side="BUY", label="UP", current=None,
                                additional_usd=5.0, override_fired=False)
        except GatewayBlocked as blocked:  # pragma: no cover
            self.fail(f"unexpected block: {blocked.kind}")


# ------------------------------------------------------- strategy marker
class TestCaptureMarker(unittest.TestCase):
    def test_capture_signal_carries_exit_is_capture(self):
        cfg = Config()
        # fair 0.90 (high-confidence hold state) but bid 0.98 >= the
        # 0.97 capture level -> capture fires, flagged as capture.
        signals = run_steps(cfg, up_position(0.80), [(0, 0.90, 0.98)])
        sig = signals[0]
        self.assertIsNotNone(sig)
        self.assertEqual(sig.exit_rule, "take_profit")
        self.assertTrue(sig.exit_is_capture)

    def test_fair_value_take_profit_is_not_a_capture(self):
        cfg = Config()
        # Take-profits are disabled by default since the 2026-10-20
        # optimal-hold change; this test of the kept legacy path
        # opts back in (calibration pinned off — pinned raw fairs).
        cfg.take_profit_enabled = True
        cfg.fair_calibration_lambda = 1.0
        # fair decayed to 0.60 (< floor): legacy fair-value TP is
        # active; bid 0.65 >= fair + premium, net 0.65 > entry 0.50.
        signals = run_steps(cfg, up_position(0.50), [(0, 0.60, 0.65)])
        sig = signals[0]
        self.assertIsNotNone(sig)
        self.assertEqual(sig.exit_rule, "take_profit")
        self.assertFalse(sig.exit_is_capture)


# ------------------------------------------------------------- bot (dry-run)
class _CountingAdapter:
    LIVE_IMPLEMENTED = False

    def __init__(self):
        self.placed = []

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        self.placed.append((side, label))
        return OrderResult(order_id=f"stub-{len(self.placed)}",
                           status="filled", filled_shares=shares,
                           avg_price=0.40 if side == "BUY" else 0.98)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled",
                           filled_shares=0.0, confirmed=True)

    async def get_available_balance(self):
        return 1000.0


def _make_bot(tmpdir: str, seconds_left: float = 600.0):
    cfg = Config()  # dry_run by default
    adapter = _CountingAdapter()
    bot = Bot(cfg, adapter=adapter, reporter=Reporter(tmpdir))
    now = datetime.now(timezone.utc)
    bot.window = MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=now - timedelta(seconds=900.0 - seconds_left),
        window_end=now + timedelta(seconds=seconds_left),
        tick_size=0.001, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )
    # What _setup_window does in dry-run: open the gateway window so
    # discipline state is scoped to it.
    bot.gateway.begin_window(bot.window.slug, None)
    # Phase 2 gates (prompt 01): entries require fresh US books
    # for both legs — seed them so this file's own subject is
    # exercised, not the gate.
    for _tok in (UP, DOWN):
        bot.us_book_cache.register(_tok).apply_snapshot(
            [{"price": 0.54, "size": 500.0}],
            [{"price": 0.55, "size": 500.0}])
    return bot, adapter


def _buy(label="UP", token=UP):
    return Signal(kind="BUY", label=label, token_id=token,
                  limit_price=0.41, shares=100.0, usdc=40.0, fair=0.85,
                  edge_cents=44.0, reason="test entry")


def _sell(state_bot, *, exit_rule, is_capture, reason, price=0.98):
    sig = Signal(kind="SELL", label="UP", token_id=UP,
                 limit_price=price, shares=100.0, usdc=98.0, fair=0.90,
                 edge_cents=8.0, reason=reason, exit_rule=exit_rule,
                 exit_is_capture=is_capture)
    state = _OpenOrderState(OrderResult("stub-sell", "filled", 0.0, 0.0), sig)
    return state_bot._apply_fill_delta(state, 100.0, price, 100_300.0)


def _read_events(tmpdir):
    path = os.path.join(tmpdir, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path) as fh:
        return [json.loads(line) for line in fh if line.strip()]


def _read_learning(tmpdir):
    path = os.path.join(tmpdir, "learning.jsonl")
    if not os.path.exists(path):
        return []
    with open(path) as fh:
        return [json.loads(line) for line in fh if line.strip()]


def _blocks(tmpdir, kind=None):
    return [e for e in _read_events(tmpdir)
            if e.get("event") == "gateway_block"
            and (kind is None or e.get("kind") == kind)]


class TestBotDryRunDiscipline(unittest.TestCase):
    def test_capture_exit_blocks_same_leg_reentry(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                await bot._execute(_buy(), spot=100_300.0)
                self.assertEqual(len(adapter.placed), 1)
                await _sell(bot, exit_rule="take_profit", is_capture=True,
                            reason="take-profit: full-value capture, "
                                   "bid 0.980 >= capture level 0.97")
                self.assertIsNone(bot.strategy.position)
                self.assertTrue(bot.gateway.capture_closed(UP))
                # Same-leg re-entry refused BEFORE placement...
                await bot._execute(_buy(), spot=100_300.0)
                self.assertEqual(len(adapter.placed), 1)
                # ... reported once (event + learning record) even
                # when the strategy keeps re-signalling every tick.
                await bot._execute(_buy(), spot=100_300.0)
                self.assertEqual(len(_blocks(tmp, "capture_reentry")), 1)
                recs = [r for r in _read_learning(tmp)
                        if r.get("record") == "entry_discipline_block"
                        and r.get("kind") == "capture_reentry"]
                self.assertEqual(len(recs), 1)
                self.assertEqual(recs[0]["leg"], "UP")
                self.assertEqual(recs[0]["mode"], "dry_run")
                # Opposite leg remains tradeable.
                await bot._execute(_buy("DOWN", DOWN), spot=100_300.0)
                self.assertEqual(len(adapter.placed), 2)

        asyncio.run(run())

    def test_stop_and_thesis_break_block_reentry(self):
        async def run():
            for rule in ("stop_loss", "thesis_break"):
                with tempfile.TemporaryDirectory() as tmp:
                    bot, adapter = _make_bot(tmp)
                    await bot._execute(_buy(), spot=100_300.0)
                    await _sell(bot, exit_rule=rule, is_capture=False,
                                reason=rule.replace("_", "-"), price=0.30)
                    self.assertTrue(bot.gateway.stop_closed(UP))
                    await bot._execute(_buy(), spot=100_300.0)
                    self.assertEqual(len(adapter.placed), 1)
                    self.assertEqual(
                        len(_blocks(tmp, "post_stop_reentry")), 1)

        asyncio.run(run())

    def test_plain_take_profit_does_not_block_reentry(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp)
                await bot._execute(_buy(), spot=100_300.0)
                await _sell(bot, exit_rule="take_profit", is_capture=False,
                            reason="take-profit: bid 0.980 >= fair 0.900 "
                                   "+ premium", price=0.98)
                self.assertFalse(bot.gateway.capture_closed(UP))
                self.assertFalse(bot.gateway.stop_closed(UP))
                # Re-entry proceeds (anti-churn cooldown etc. are
                # live-gateway concerns; the discipline guards are
                # the only dry-run blocks and neither fired).
                await bot._execute(_buy(), spot=100_300.0)
                self.assertEqual(len(adapter.placed), 2)
                self.assertEqual(_blocks(tmp), [])

        asyncio.run(run())

    def test_late_window_blocks_new_entries(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp, seconds_left=60.0)
                await bot._execute(_buy(), spot=100_300.0)
                self.assertEqual(adapter.placed, [])
                self.assertEqual(len(_blocks(tmp, "late_window")), 1)
            with tempfile.TemporaryDirectory() as tmp:
                # 120 s left is INSIDE the 240 s cutoff (raised from
                # 90 on 2026-10-20): also blocked.
                bot, adapter = _make_bot(tmp, seconds_left=120.0)
                await bot._execute(_buy(), spot=100_300.0)
                self.assertEqual(adapter.placed, [])
                self.assertEqual(len(_blocks(tmp, "late_window")), 1)
            with tempfile.TemporaryDirectory() as tmp:
                bot, adapter = _make_bot(tmp, seconds_left=300.0)
                await bot._execute(_buy(), spot=100_300.0)
                self.assertEqual(len(adapter.placed), 1)
                self.assertEqual(_blocks(tmp), [])

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
