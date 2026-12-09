"""Regression tests for the 2026-10-21 live incident (incidents.md
Class 6): the venue reports position QUANTITIES in YES-signed terms
(net < 0 = long DOWN) but avgPx/cost in the HELD LEG's own price
terms. The adoption code mirrored avgPx for DOWN (1 - avgPx),
fabricating entry price 0.26 for a position entered at 0.74. That
single wrong number:

  * tripped the divergence comparison at the pre-exit check
    (|0.74 - 0.26| > tolerance) and fired the divergence fuse —
    entries halted for all of 2026-10-21 on a false positive;
  * OVERWROTE the working position's entry price, which disarmed
    the stop-loss (its threshold keys off entry price) for the rest
    of the window — the stop's one placed order 0-filled at TTL and
    was never re-attempted; the position rode to settlement for the
    full -$23.8576 (the stop signal's counterfactual was +$2.547);
  * made the settlement exit record / post-mortem report
    -$8.3824 (= 32.24 x (0 - 0.26)) while window_close booked the
    venue-exact -$23.8576.

And the companion self-audit defect: its cumulative compared a
PARTIAL venue sum (markets whose activities fit the scan depth)
against the FULL ledger, manufacturing a -$17.56 "divergence" out
of one old, correctly-booked market (+$17.56, 2026-10-17) whose
activities had scrolled beyond scan depth.

These tests pin: the canonical (leg, |shares|, leg-price) form for
every local<->venue comparison; exits never blocked by the
divergence machinery or an unreadable venue; settlement records
agreeing with the booked final by construction; and the audit
comparing like-for-like (checked scope) with unverifiable markets
reported as coverage, not divergence.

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
from gateway import ExecutionGateway
from reporting import Reporter
from strategy import Signal


UP = "up-token"
DOWN = "down-token"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}
# The incident window's venue row (2026-10-21 0000z): DOWN 32.24
# held as YES-signed net -32.24; avgPx 0.74 is the DOWN leg's price
# (cost 23.8576 == 32.24 x 0.74 — the cash actually paid).
INCIDENT_VENUE = {"qty_bought": 0.0, "qty_sold": 32.24,
                  "net": -32.24, "avg_px": 0.74, "cost": 23.8576,
                  "realized": 0.0}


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
    """Adapter double in the style of test_live_execution_fixes:
    programmable venue row / finals / cash flows; records orders."""

    LIVE_IMPLEMENTED = True

    def __init__(self, venue=None, finals=None, flows=None,
                 venue_readable=True):
        self.venue = dict(EMPTY_VENUE) if venue is None else venue
        self.finals = finals
        self.flows = flows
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
    with open(path) as fh:
        return [json.loads(line) for line in fh if line.strip()]


def read_learning(tmp: str) -> list[dict]:
    path = os.path.join(tmp, "learning.jsonl")
    if not os.path.exists(path):
        return []
    with open(path) as fh:
        return [json.loads(line) for line in fh if line.strip()]


def sell_signal(shares: float = 32.24, label: str = "DOWN") -> Signal:
    return Signal(kind="SELL", label=label,
                  token_id=DOWN if label == "DOWN" else UP,
                  limit_price=0.64, shares=shares, usdc=0.0,
                  fair=0.35, edge_cents=0.0, reason="stop-loss: test")



async def place_sell(bot: Bot, shares: float = 32.24,
                     label: str = "DOWN"):
    """Drive the gateway exit path exactly as _execute does."""
    sig = sell_signal(shares, label)
    kwargs = dict(window=bot.window, label=label,
                  instrument_id=DOWN if label == "DOWN" else UP,
                  side="SELL", limit_price=sig.limit_price,
                  shares=shares)
    result = await bot._place_via_gateway(sig, kwargs)
    return result, sig

def apply_incident_position(bot: Bot) -> None:
    bot.strategy.apply_buy_fill(DOWN, "DOWN", 32.24, 0.74,
                                100_000.0, time.time())


# ------------------------------------------------------- canonical form
class TestCanonicalForm(unittest.TestCase):
    def test_adopt_down_uses_leg_price_not_mirror(self):
        gw = ExecutionGateway(Config())
        adopted = gw.adopt(dict(INCIDENT_VENUE), up_token_id=UP,
                           down_token_id=DOWN, entry_spot=100_000.0,
                           now=time.time())
        self.assertIsNotNone(adopted)
        self.assertEqual(adopted.label, "DOWN")
        self.assertAlmostEqual(adopted.shares, 32.24)
        # The defect produced 0.26 here (1 - 0.74).
        self.assertAlmostEqual(adopted.entry_price, 0.74)

    def test_canonical_position(self):
        canon = ExecutionGateway.canonical_position
        self.assertEqual(canon(dict(INCIDENT_VENUE), 0.05),
                         ("DOWN", 32.24))
        self.assertEqual(canon({"net": 10.0}, 0.05), ("UP", 10.0))
        self.assertIsNone(canon(dict(EMPTY_VENUE), 0.05))
        self.assertIsNone(canon(None, 0.05))

    def test_positions_diverged_matrix(self):
        from strategy import Position
        div = ExecutionGateway.positions_diverged
        local = Position(DOWN, "DOWN", 32.24, 0.74, 100_000.0,
                         time.time())
        # Same position, venue's signed representation: NOT diverged.
        self.assertFalse(div(local, dict(INCIDENT_VENUE),
                             eps_shares=0.05, price_tol=0.02))
        # Different absolute size: genuinely diverged.
        bigger = dict(INCIDENT_VENUE, net=-50.0, cost=37.0)
        self.assertTrue(div(local, bigger, eps_shares=0.05,
                            price_tol=0.02))
        # Opposite leg beyond representation: genuinely diverged.
        flipped = dict(INCIDENT_VENUE, net=32.24)
        self.assertTrue(div(local, flipped, eps_shares=0.05,
                            price_tol=0.02))
        # Leg-price disagreement beyond tolerance: diverged.
        repriced = dict(INCIDENT_VENUE, avg_px=0.50, cost=16.12)
        self.assertTrue(div(local, repriced, eps_shares=0.05,
                            price_tol=0.02))
        # Flat vs flat: not diverged.
        self.assertFalse(div(None, dict(EMPTY_VENUE),
                             eps_shares=0.05, price_tol=0.02))


# --------------------------------------------- the incident, replayed
class TestIncidentReplay(unittest.TestCase):
    def test_down_adoption_no_divergence_no_halt(self):
        # (a) The 0000z window: local DOWN 32.24 @ 0.74 vs venue
        # net=-32.24 @ avgPx 0.74 must be recognized as the SAME
        # position — no divergence error, no fuse, entry price kept.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_live_bot(
                    tmp, VenueStub(venue=dict(INCIDENT_VENUE)))
                apply_incident_position(bot)
                adopted = bot._adopt_venue_position(
                    dict(INCIDENT_VENUE), source="pre_exit")
                self.assertIsNotNone(adopted)
                self.assertAlmostEqual(
                    bot.strategy.position.entry_price, 0.74)
                self.assertFalse(bot._entries_halted())
                events = read_events(tmp)
                self.assertEqual(
                    [e for e in events if e["event"] == "fuse_halt"],
                    [])
                self.assertEqual(
                    [e for e in events
                     if e["event"] == "error"
                     and e.get("source") == "venue_adoption"], [])
        asyncio.run(run())

    def test_exit_proceeds_for_matching_down_position(self):
        # (a) The stop-loss exit that was blocked on 2026-10-21 now
        # places, at the venue quantity.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(venue=dict(INCIDENT_VENUE))
                bot = make_live_bot(tmp, adapter)
                apply_incident_position(bot)
                result, _sig = await place_sell(bot)
                self.assertIsNotNone(result)
                self.assertEqual(len(adapter.placed), 1)
                self.assertAlmostEqual(
                    adapter.placed[0]["shares"], 32.24)
        asyncio.run(run())

    def test_genuine_divergence_reports_adopts_no_halt_exit_proceeds(self):
        # (b)+(c) UPDATED for Fix 3 (venue-reconciliation spec;
        # The operator's 2026-12-07 report-only policy): a REAL divergence
        # (venue holds 50, local believes 32.24) that reconciles
        # through adoption is REPORTED via divergence_detected and
        # adopted — entries do NOT halt — and the exit still
        # proceeds in the same breath, clamped to venue truth. (The
        # pre-Fix-3 contract asserted the day-long entries fuse
        # here; that latch cost two live trading days, 2026-12-07
        # and 2026-12-08.)
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 0.0, "qty_sold": 50.0,
                         "net": -50.0, "avg_px": 0.74, "cost": 37.0,
                         "realized": 0.0}
                adapter = VenueStub(venue=venue)
                bot = make_live_bot(tmp, adapter)
                apply_incident_position(bot)
                result, _sig = await place_sell(bot)
                self.assertFalse(bot._entries_halted())
                events = read_events(tmp)
                self.assertEqual(
                    [e for e in events if e["event"] == "fuse_halt"],
                    [])
                divs = [e for e in events
                        if e["event"] == "divergence_detected"]
                self.assertEqual(len(divs), 1)
                self.assertTrue(divs[0]["reconciled"])
                self.assertFalse(divs[0]["entries_halted"])
                self.assertEqual(divs[0]["local"]["shares"], 32.24)
                self.assertEqual(divs[0]["venue"]["net"], -50.0)
                self.assertIsNotNone(result)
                self.assertEqual(len(adapter.placed), 1)
                self.assertAlmostEqual(
                    adapter.placed[0]["shares"], 32.24)
        asyncio.run(run())

    def test_exit_proceeds_while_entries_halted(self):
        # (c) With the fuse already tripped (entries halted), a
        # SELL still places — the halt gates BUYs only.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(venue=dict(INCIDENT_VENUE))
                bot = make_live_bot(tmp, adapter)
                apply_incident_position(bot)
                bot._entries_halt_date = bot._day_date
                bot._entries_halt_reason = "test: pre-tripped fuse"
                self.assertTrue(bot._entries_halted())
                result, _sig = await place_sell(bot)
                self.assertIsNotNone(result)
                self.assertEqual(len(adapter.placed), 1)
        asyncio.run(run())

    def test_exit_proceeds_when_venue_unreadable(self):
        # Exits are sacred: an unreadable venue fails TOWARD exiting
        # with the local quantity, loudly logged — never holding.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(venue_readable=False)
                bot = make_live_bot(tmp, adapter)
                apply_incident_position(bot)
                result, _sig = await place_sell(bot)
                self.assertIsNotNone(result)
                self.assertEqual(len(adapter.placed), 1)
                self.assertAlmostEqual(
                    adapter.placed[0]["shares"], 32.24)
                errors = [e for e in read_events(tmp)
                          if e["event"] == "error"
                          and e.get("source") == "venue_adoption"]
                self.assertEqual(len(errors), 1)
                self.assertIn("proceeding on local quantity",
                              errors[0]["message"])
        asyncio.run(run())


# -------------------------------------------- settlement figures agree
class TestSettlementAgreement(unittest.TestCase):
    def test_settlement_exit_matches_window_close(self):
        # (d) The incident window settled UP with the DOWN position
        # open. PR #6 contract (H-20261123-2): at close the window is
        # PROVISIONAL and unbooked - the venue final is not published
        # yet - with the spot-based estimate at the venue-exact
        # -23.8576; the settlement exit, the post-mortem realized
        # figure and the window_close all carry that figure flagged
        # provisional. When the venue final lands,
        # _correct_provisional_finals books it
        # (source=venue_final_correction) and the
        # settlement_corrected event ties the booking to the same
        # -23.8576 — never the -8.3824 the corrupted entry
        # price once produced.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                stub = VenueStub(venue=dict(INCIDENT_VENUE))
                bot = make_live_bot(tmp, stub)
                apply_incident_position(bot)
                bot._traded_this_window = True
                bot._open_trade = {
                    "window_slug": bot.window.slug, "leg": "DOWN",
                    "entry": {"shares": 32.24, "price": 0.74,
                              "fair_value": 0.81},
                    "exit": None, "first_exit_signal": None}
                # final spot above the strike -> UP wins, DOWN pays 0.
                await bot._roll_window(final_spot=100_100.0)
                # Provisional at close: nothing booked yet.
                self.assertEqual(bot._booked_windows, {})
                self.assertEqual(len(bot._provisional_windows), 1)
                (venue_slug, prov), = bot._provisional_windows.items()
                self.assertAlmostEqual(prov["estimate"], -23.8576,
                                       places=4)
                events = read_events(tmp)
                closes = [e for e in events
                          if e["event"] == "window_close"]
                self.assertEqual(len(closes), 1)
                self.assertAlmostEqual(
                    closes[0]["window_pnl_usdc"], -23.8576, places=4)
                self.assertTrue(closes[0]["provisional"])
                exits = [e for e in events if e["event"] == "exit"
                         and e.get("reason") == "settlement"]
                self.assertEqual(len(exits), 1)
                self.assertAlmostEqual(exits[0]["pnl_usdc"], -23.8576,
                                       places=4)
                # Fixpack adjustment (Fix 3, venue-truth labels):
                # the post-mortem does NOT exist at the close —
                # with LEARNING_VENUE_OUTCOME_ONLY on, it stays
                # pending until the venue's published outcome
                # lands; the spot reading never labels a live
                # record. The venue resolves UP (as the spot
                # signaled); the deferred record then finalizes
                # with the venue label and the same realized figure.
                self.assertEqual(read_learning(tmp), [])
                bot.discovery.fetch_outcome = (
                    lambda epoch: asyncio.sleep(0, result="UP"))
                await bot._resolve_pending_learning()
                records = read_learning(tmp)
                self.assertEqual(len(records), 1)
                self.assertEqual(
                    records[0]["counterfactuals"]["window_outcome"],
                    "UP")
                self.assertEqual(records[0]["outcome_source"],
                                 "venue")
                self.assertAlmostEqual(
                    records[0]["exit"]["realized_pnl_usdc"], -23.8576,
                    places=4)
                # The venue final lands and books the same figure.
                stub.finals = {venue_slug: -23.8576}
                await bot._correct_provisional_finals()
                self.assertEqual(bot._provisional_windows, {})
                (entry,) = bot._booked_windows.values()
                self.assertAlmostEqual(entry["pnl"], -23.8576,
                                       places=4)
                self.assertEqual(entry["source"],
                                 "venue_final_correction")
                corrected = [e for e in read_events(tmp)
                             if e["event"] == "settlement_corrected"]
                self.assertEqual(len(corrected), 1)
                self.assertAlmostEqual(
                    corrected[0]["final_pnl_usdc"], -23.8576, places=4)
                self.assertAlmostEqual(
                    corrected[0]["provisional_estimate"], -23.8576,
                    places=4)
        asyncio.run(run())


# ------------------------------------------------------- audit scope
class TestAuditScope(unittest.TestCase):
    OLD = "cpc-btc-updown-15m-2026-10-17-2030z"
    RECENT = "cpc-btc-updown-15m-2026-10-20-2330z"

    def _bot(self, tmp, adapter, booked):
        bot = make_live_bot(tmp, adapter)
        bot._booked_windows = {
            slug: {"pnl": pnl, "source": "window_close"}
            for slug, pnl in booked.items()}
        bot._cum_pnl = sum(booked.values())
        return bot

    def test_unverifiable_market_is_coverage_not_divergence(self):
        # The -$17.56 flag replayed: every CHECKED market agrees to
        # the cent; the +17.56 market is beyond the venue's scan
        # depth (no figure). Verdict must be ok with divergence 0
        # over the checked scope and the market listed as coverage.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(finals={self.RECENT: -10.0},
                                    flows={})
                bot = self._bot(tmp, adapter,
                                {self.OLD: 17.56, self.RECENT: -10.0})
                await bot._run_self_audit()
                audits = [e for e in read_events(tmp)
                          if e["event"] == "self_audit"]
                self.assertEqual(len(audits), 1)
                self.assertTrue(audits[0]["ok"])
                self.assertAlmostEqual(audits[0]["divergence_usdc"],
                                       0.0)
                self.assertEqual(audits[0]["problems"], [])
                self.assertEqual(len(audits[0]["coverage"]), 1)
                self.assertIn(self.OLD, audits[0]["coverage"][0])
        asyncio.run(run())

    def test_checked_mismatch_still_fails(self):
        # A genuine disagreement INSIDE the checked scope still
        # fails the audit — the scope fix must not mute real gaps.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(finals={self.RECENT: -11.0},
                                    flows={})
                bot = self._bot(tmp, adapter,
                                {self.OLD: 17.56, self.RECENT: -10.0})
                await bot._run_self_audit()
                audits = [e for e in read_events(tmp)
                          if e["event"] == "self_audit"]
                self.assertEqual(len(audits), 1)
                self.assertFalse(audits[0]["ok"])
                self.assertTrue(any(self.RECENT in p
                                    for p in audits[0]["problems"]))
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
