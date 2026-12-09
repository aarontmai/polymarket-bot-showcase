"""Regression tests for Fix 3 of the venue-reconciliation spec
(divergence handling: report and adopt, do NOT halt).

Policy (the operator, 2026-12-07): "just report but don't halt the bot
next time." A venue-position divergence that reconciles through
adoption is reported loudly (divergence_detected) and the position
is adopted and managed — entries CONTINUE. The day-long entries
halt survives ONLY for a divergence that cannot be reconciled at
all (adoption raises, or the adopted state still disagrees with
the venue snapshot): the bot cannot establish what it holds, so
new risk stops while exits and settlement handling continue.

Incident shapes replayed here:
  * 2026-12-08 08:30 PT window: local UP 18.52 @ 0.71 vs venue
    net +31.46 @ 0.71, detected at pre_exit, adopted, exited —
    under the old fuse this halted entries for the rest of the
    venue day even though reconciliation completed in minutes.
  * An adoption that fails outright (venue snapshot unusable):
    unreconcilable — the halt must still fire.

All mocked/offline — no network, no real orders.
"""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
import time
import unittest

from bot import Bot
from config import Config
from discovery import MarketWindow
from execution import OrderResult
from reporting import Reporter
from strategy import Signal


UP = "up-token"
DOWN = "down-token"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}
# The 2026-12-08 08:30 window's venue row: the bot's book said UP
# 18.52 @ 0.71; the venue actually held UP 31.46 @ 0.71
# (cost 22.3366 == 31.46 x 0.71).
DEC8_VENUE = {"qty_bought": 31.46, "qty_sold": 0.0, "net": 31.46,
              "avg_px": 0.71, "cost": 22.3366, "realized": 0.0}


def make_window() -> MarketWindow:
    from datetime import datetime, timedelta, timezone
    start = datetime.now(timezone.utc) - timedelta(seconds=300)
    return MarketWindow(
        slug=f"btc-updown-15m-{int(start.timestamp())}",
        title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test")


class VenueStub:
    """Adapter double in the style of test_sign_convention_fixes."""

    LIVE_IMPLEMENTED = True

    def __init__(self, venue=None, venue_readable=True):
        self.venue = dict(EMPTY_VENUE) if venue is None else venue
        self._venue_readable = venue_readable
        self.placed: list[dict] = []
        self.latency = None

    async def place_limit_order(self, *, window, label, instrument_id,
                                side, limit_price, shares):
        self.placed.append({"side": side, "label": label,
                            "shares": shares,
                            "limit_price": limit_price})
        return OrderResult(order_id=f"stub-{len(self.placed)}",
                           status="filled", filled_shares=shares,
                           avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return 2500.0

    async def get_market_position(self, slug):
        if not self._venue_readable:
            return None
        return dict(self.venue)

    async def settle_position(self, position, won):
        return None

    async def get_market_finals(self):
        return None

    async def get_market_trade_cashflows(self):
        return None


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
    with open(path) as fh:
        return [json.loads(line) for line in fh if line.strip()]


def read_learning(tmp: str) -> list[dict]:
    path = os.path.join(tmp, "learning.jsonl")
    if not os.path.exists(path):
        return []
    with open(path) as fh:
        return [json.loads(line) for line in fh if line.strip()]


def apply_dec8_local_position(bot: Bot) -> None:
    """The bot's (wrong) local book on 2026-12-08 08:30: UP 18.52
    @ 0.71 — the venue held 31.46."""
    bot.strategy.apply_buy_fill(UP, "UP", 18.52, 0.71,
                                100_000.0, time.time())


# --------------------------------------- reconcilable: report-only
class TestReconcilableDivergenceReportOnly(unittest.TestCase):
    def test_dec8_shape_adopted_reported_entries_continue(self):
        # Replay of the 2026-12-08 08:30 sequence shape: divergence
        # detected at the pre-exit check, venue position adopted,
        # then exited through the normal gateway path.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(venue=dict(DEC8_VENUE))
                bot = make_live_bot(tmp, adapter)
                apply_dec8_local_position(bot)
                adopted = bot._adopt_venue_position(
                    dict(DEC8_VENUE), source="pre_exit")
                # Adoption happened: venue truth is the position.
                self.assertIsNotNone(adopted)
                self.assertEqual(adopted.label, "UP")
                self.assertAlmostEqual(adopted.shares, 31.46)
                self.assertAlmostEqual(adopted.entry_price, 0.71)
                self.assertIs(bot.strategy.position, adopted)
                # Entries NOT halted; no fuse event.
                self.assertFalse(bot._entries_halted())
                events = read_events(tmp)
                self.assertEqual(
                    [e for e in events if e["event"] == "fuse_halt"],
                    [])
                # The loud report event, with full detail.
                divs = [e for e in events
                        if e["event"] == "divergence_detected"]
                self.assertEqual(len(divs), 1)
                div = divs[0]
                self.assertEqual(div["source"], "pre_exit")
                self.assertEqual(div["local"],
                                 {"label": "UP", "shares": 18.52,
                                  "entry_price": 0.71})
                self.assertEqual(div["venue"]["net"], 31.46)
                self.assertEqual(div["venue"]["avg_px"], 0.71)
                self.assertEqual(div["adopted"]["shares"], 31.46)
                self.assertTrue(div["reconciled"])
                self.assertIsNone(div["adopt_error"])
                self.assertFalse(div["entries_halted"])
                # Existing reporting preserved: adoption event and
                # the learning-record note still land.
                self.assertTrue(any(
                    e["event"] == "venue_position_adopted"
                    for e in events))
                notes = [r for r in read_learning(tmp)
                         if r.get("record") == "venue_divergence"]
                self.assertEqual(len(notes), 1)
                self.assertEqual(notes[0]["resolution"],
                                 "venue_adopted")
                # The adopted position exits through the normal
                # path (the Dec 8 position was exited, not held).
                sig = Signal(kind="SELL", label="UP", token_id=UP,
                             limit_price=0.60, shares=31.46, usdc=0.0,
                             fair=0.35, edge_cents=0.0,
                             reason="test: exit adopted position")
                result = await bot._place_via_gateway(
                    sig, dict(window=bot.window, label="UP",
                              instrument_id=UP, side="SELL",
                              limit_price=0.60, shares=31.46))
                self.assertIsNotNone(result)
                self.assertEqual(len(adapter.placed), 1)
                self.assertAlmostEqual(
                    adapter.placed[0]["shares"], 31.46)
                # Still no halt, and the exit's own pre-exit check
                # (now agreeing) produced no second report.
                self.assertFalse(bot._entries_halted())
                divs = [e for e in read_events(tmp)
                        if e["event"] == "divergence_detected"]
                self.assertEqual(len(divs), 1)
        asyncio.run(run())


# ------------------------------------- unreconcilable: halt remains
class TestUnreconcilableDivergenceHalts(unittest.TestCase):
    def test_adoption_failure_halts_and_reports_unreconciled(self):
        # The venue reports a position the bot cannot adopt
        # (adoption raises): ground truth is unobtainable, so the
        # entries halt survives for exactly this case — and the
        # report event says so, distinctly.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(venue=dict(DEC8_VENUE))
                bot = make_live_bot(tmp, adapter)
                apply_dec8_local_position(bot)

                def boom(venue, **kwargs):
                    raise RuntimeError("venue snapshot malformed")
                bot.gateway.adopt = boom
                adopted = bot._adopt_venue_position(
                    dict(DEC8_VENUE), source="pre_entry")
                # Local position kept (nothing better exists).
                self.assertIsNotNone(adopted)
                self.assertAlmostEqual(adopted.shares, 18.52)
                self.assertIs(bot.strategy.position, adopted)
                # The halt fired, once.
                self.assertTrue(bot._entries_halted())
                events = read_events(tmp)
                halts = [e for e in events
                         if e["event"] == "fuse_halt"]
                self.assertEqual(len(halts), 1)
                self.assertIn("UNRECONCILABLE", halts[0]["reason"])
                # The report event distinguishes this case.
                divs = [e for e in events
                        if e["event"] == "divergence_detected"]
                self.assertEqual(len(divs), 1)
                self.assertFalse(divs[0]["reconciled"])
                self.assertTrue(divs[0]["entries_halted"])
                self.assertIn("venue snapshot malformed",
                              divs[0]["adopt_error"])
                notes = [r for r in read_learning(tmp)
                         if r.get("record") == "venue_divergence"]
                self.assertEqual(len(notes), 1)
                self.assertEqual(notes[0]["resolution"],
                                 "unreconciled")
        asyncio.run(run())

    def test_flag_off_means_no_halt_even_when_unreconciled(self):
        # FUSE_ON_POSITION_DIVERGENCE now scopes ONLY the
        # unreconcilable halt: with the flag off, even a failed
        # adoption is report-only.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(venue=dict(DEC8_VENUE))
                bot = make_live_bot(tmp, adapter)
                bot.cfg.fuse_on_position_divergence = False
                apply_dec8_local_position(bot)

                def boom(venue, **kwargs):
                    raise RuntimeError("venue snapshot malformed")
                bot.gateway.adopt = boom
                bot._adopt_venue_position(
                    dict(DEC8_VENUE), source="pre_entry")
                self.assertFalse(bot._entries_halted())
                events = read_events(tmp)
                self.assertEqual(
                    [e for e in events if e["event"] == "fuse_halt"],
                    [])
                divs = [e for e in events
                        if e["event"] == "divergence_detected"]
                self.assertEqual(len(divs), 1)
                self.assertFalse(divs[0]["reconciled"])
                self.assertFalse(divs[0]["entries_halted"])
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
