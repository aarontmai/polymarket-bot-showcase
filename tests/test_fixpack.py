"""Tests for the 2026-12-08 correctness fixpack (Task A):

  1. ORDER-ID ATTRIBUTION — reconstruction and the budget counter
     book only flow tied to the bot's own orders; unattributed
     venue activity (the operator's manual flow on the shared account)
     is quarantined, never booked. Regression: the 2026-12-08
     2200z market, whose +$70.00 manual-trade final was booked
     into the bot's ledger/counter by the account-level finals
     scan even though the bot's only order there never filled.
  2. BUDGET DRIFT ALARM — counter-implied balance vs venue
     balance, explained-by-quarantine vs unexplained branches;
     informational only, never a halt.
  3. VENUE-TRUTH LEARNING LABELS — a live post-mortem is
     finalized only with the venue's published resolution; when
     spot and venue disagree, the VENUE outcome is recorded.
  4. TYPED CONFIG VALIDATION — unknown/misspelled .env keys fail
     loud at startup; documented legacy keys warn and continue.

All mocked/offline — no network, no real orders.
"""

import asyncio
import json
import os
import re
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot import Bot
from config import Config, KNOWN_ENV_KEYS
from discovery import MarketWindow
from execution import OrderResult
from reporting import Reporter
from state import BotState

UP = "up-token"
DOWN = "down-token"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}

TODAY = time.strftime("%Y-%m-%d", time.gmtime())
ANCHOR_TS = datetime.now(timezone.utc).replace(
    hour=0, minute=0, second=0, microsecond=0).timestamp()


def venue_slug(hhmm: str) -> str:
    return f"cpc-btc-updown-15m-{TODAY}-{hhmm}z"


def make_window() -> MarketWindow:
    start = datetime.now(timezone.utc) - timedelta(seconds=300)
    return MarketWindow(
        slug=f"btc-updown-15m-{int(start.timestamp())}",
        title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test")


class FixpackStub:
    """Live adapter double: programmable finals, per-order detail,
    and balance. Deliberately offers get_market_order_detail, so
    the strict attribution paths engage."""

    LIVE_IMPLEMENTED = True

    def __init__(self, venue=None, finals=None, detail=None,
                 balance=2500.0):
        self.venue = dict(EMPTY_VENUE) if venue is None else venue
        self.finals = finals
        self.detail = detail
        self.balance = balance
        self.placed = []
        self.latency = None

    async def place_limit_order(self, *, window, label, instrument_id,
                                side, limit_price, shares):
        self.placed.append({"side": side, "label": label})
        return OrderResult(order_id="stub", status="filled",
                           filled_shares=shares, avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return self.balance

    async def get_market_position(self, slug):
        return dict(self.venue)

    async def settle_position(self, position, won):
        return None

    async def get_market_finals(self):
        return self.finals

    async def get_market_order_detail(self):
        return self.detail


def make_bot(tmp: str, adapter, state: BotState = None) -> Bot:
    if state is not None:
        state.save(os.path.join(tmp, "state.json"))
    cfg = Config()
    cfg.dry_run = False
    cfg.live_budget_anchor_ts = ANCHOR_TS
    cfg.live_budget_anchor_balance_usdc = 1000.0
    return Bot(cfg, adapter=adapter, reporter=Reporter(tmp),
               state_path=os.path.join(tmp, "state.json"))


def read_events(tmp: str) -> list[dict]:
    path = os.path.join(tmp, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


def read_quarantine(tmp: str) -> list[dict]:
    path = os.path.join(tmp, "quarantined_activity.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


def read_learning(tmp: str) -> list[dict]:
    path = os.path.join(tmp, "learning.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


def journal_order(bot: Bot, slug: str, order_id: str,
                  status: str = "filled") -> None:
    bot._journal_append({
        "client_id": f"{slug}:UP:BUY:0", "seq": 0, "venue_slug": slug,
        "gamma_slug": None, "leg": "UP", "side": "BUY",
        "token_id": UP, "limit_price": 0.5, "shares": 10.0,
        "order_id": order_id, "status": status, "confirmed": True,
        "ts": time.time()})


def detail_of(orders: dict) -> dict:
    """orders: {order_id: (pnl, net_qty, qty, kind)}"""
    return {"orders": {
        oid: {"pnl": pnl, "net_qty": net, "qty": qty, "kind": kind}
        for oid, (pnl, net, qty, kind) in orders.items()}}


# ------------------------------------------------------- 1. attribution
class TestOrderIdAttribution(unittest.TestCase):
    def test_2200z_regression_manual_final_quarantined(self):
        # The 2026-12-08 incident, reproduced: the venue final for
        # the market is +71.97, produced ENTIRELY by a manual order;
        # the bot's own journaled order in that market never filled
        # (it does not appear in the venue's per-order detail).
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                slug = venue_slug("2200")
                stub = FixpackStub(
                    finals={slug: 71.967},
                    detail={slug: detail_of(
                        {"MANUAL-1": (71.967, 25.0, 25.0, "manual")})})
                bot = make_bot(tmp, stub)
                journal_order(bot, slug, "BOT-UNFILLED",
                              status="placed")
                await bot.reconcile_ledger()
                # Never booked: ledger, counters, budget tally.
                self.assertNotIn(slug, bot._booked_windows)
                self.assertAlmostEqual(bot._cum_pnl, 0.0)
                self.assertAlmostEqual(bot._budget_cumulative(), 0.0)
                # Quarantined with the venue figure and the reason.
                q = read_quarantine(tmp)
                self.assertEqual(len(q), 1)
                self.assertEqual(q[0]["slug"], slug)
                self.assertAlmostEqual(q[0]["amount"], 71.967)
                self.assertEqual(q[0]["reason"],
                                 "unattributed_final_no_bot_fills")
                events = [e for e in read_events(tmp)
                          if e["event"] == "activity_quarantined"]
                self.assertEqual(len(events), 1)
        asyncio.run(run())

    def test_bot_only_market_books_full_final(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                slug = venue_slug("2100")
                stub = FixpackStub(
                    finals={slug: -10.0},
                    detail={slug: detail_of(
                        {"BOT-1": (-30.0, 20.0, 20.0, "apibot")})})
                bot = make_bot(tmp, stub)
                journal_order(bot, slug, "BOT-1")
                await bot.reconcile_ledger()
                # Every filled order is the bot's (its trade flow is
                # -30 with a +20-share residual; the venue final
                # -10 includes the settlement) -> the final books.
                self.assertAlmostEqual(
                    bot._booked_windows[slug]["pnl"], -10.0)
                self.assertAlmostEqual(bot._cum_pnl, -10.0)
                self.assertAlmostEqual(bot._budget_cumulative(), -10.0)
                self.assertEqual(read_quarantine(tmp), [])
        asyncio.run(run())

    def test_mixed_flat_market_books_bot_flow_only(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                slug = venue_slug("2030")
                stub = FixpackStub(
                    finals={slug: 50.0},
                    detail={slug: detail_of({
                        "BOT-2": (-5.0, 0.0, 10.0, "apibot"),
                        "MANUAL-2": (20.0, 0.0, 8.0, "manual")})})
                bot = make_bot(tmp, stub)
                journal_order(bot, slug, "BOT-2")
                await bot.reconcile_ledger()
                # The bot fully exited: its final is its own trade
                # P/L (-5), NOT the account final (+50). The
                # remainder (+55) is quarantined.
                self.assertAlmostEqual(
                    bot._booked_windows[slug]["pnl"], -5.0)
                self.assertAlmostEqual(bot._budget_cumulative(), -5.0)
                q = read_quarantine(tmp)
                self.assertEqual(len(q), 1)
                self.assertAlmostEqual(q[0]["amount"], 55.0)
                self.assertEqual(q[0]["reason"],
                                 "unattributed_remainder_mixed_market")
        asyncio.run(run())

    def test_mixed_residual_market_stays_unbooked(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                slug = venue_slug("2015")
                stub = FixpackStub(
                    finals={slug: 30.0},
                    detail={slug: detail_of({
                        "BOT-3": (-12.0, 12.0, 12.0, "apibot"),
                        "MANUAL-3": (5.0, 4.0, 4.0, "manual")})})
                bot = make_bot(tmp, stub)
                journal_order(bot, slug, "BOT-3")
                await bot.reconcile_ledger()
                # Bot residual + manual flow: the settlement split
                # cannot be derived — fail closed, never guess.
                self.assertNotIn(slug, bot._booked_windows)
                self.assertAlmostEqual(bot._budget_cumulative(), 0.0)
                q = read_quarantine(tmp)
                self.assertEqual(len(q), 1)
                self.assertEqual(q[0]["reason"],
                                 "mixed_market_residual_unseparable")
        asyncio.run(run())

    def test_trades_pass_books_bot_orders_only(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                slug = venue_slug("2000")
                stub = FixpackStub(
                    finals={},
                    detail={slug: detail_of({
                        "BOT-4": (12.5, 0.0, 10.0, "apibot"),
                        "MANUAL-4": (-3.0, 0.0, 6.0, "manual")})})
                bot = make_bot(tmp, stub)
                journal_order(bot, slug, "BOT-4")
                # The bot's own event stream marks the market as
                # traded (entry event, Gamma-style slug).
                epoch = int(datetime.strptime(
                    f"{TODAY} 20:00", "%Y-%m-%d %H:%M").replace(
                        tzinfo=timezone.utc).timestamp())
                with open(os.path.join(tmp, "events.jsonl"), "a",
                          encoding="utf-8") as fh:
                    fh.write(json.dumps(
                        {"event": "entry",
                         "slug": f"btc-updown-15m-{epoch}"}) + "\n")
                await bot.reconcile_ledger()
                entry = bot._booked_windows[slug]
                self.assertAlmostEqual(entry["pnl"], 12.5)
                self.assertEqual(entry["source"],
                                 "startup_reconcile_trades")
                q = read_quarantine(tmp)
                self.assertEqual(len(q), 1)
                self.assertAlmostEqual(q[0]["amount"], -3.0)
                self.assertEqual(q[0]["reason"],
                                 "unattributed_fills_in_bot_market")
        asyncio.run(run())

    def test_load_filter_drops_unattributed_counted_entry(self):
        # A restart must never re-absorb manual activity: the
        # budget file counts a finals-origin booking (+71.97) with
        # no bot-order evidence; a corroborated booking (the bot's
        # own entry event exists) survives.
        with tempfile.TemporaryDirectory() as tmp:
            phantom = venue_slug("2200")
            good = venue_slug("2100")
            state = BotState(
                day_date=TODAY,
                booked_windows={
                    phantom: {"pnl": 71.967, "date": TODAY,
                              "source": "reanchor"},
                    good: {"pnl": -10.0, "date": TODAY,
                           "source": "reanchor"}},
                ledger_anchor={"version": 1, "ts": time.time(),
                               "date": TODAY, "markets": []})
            with open(os.path.join(tmp, "live_budget_state.json"),
                      "w", encoding="utf-8") as fh:
                json.dump({"anchor_ts": ANCHOR_TS,
                           "anchor_balance_usdc": 1000.0,
                           "budget_usdc": 1000.0,
                           "counted": {phantom: 71.967, good: -10.0},
                           "triggered": False,
                           "triggered_ts": None}, fh)
            epoch = int(datetime.strptime(
                f"{TODAY} 21:00", "%Y-%m-%d %H:%M").replace(
                    tzinfo=timezone.utc).timestamp())
            with open(os.path.join(tmp, "events.jsonl"), "w",
                      encoding="utf-8") as fh:
                fh.write(json.dumps(
                    {"event": "entry",
                     "slug": f"btc-updown-15m-{epoch}"}) + "\n")
            bot = make_bot(tmp, FixpackStub(), state=state)
            self.assertNotIn(phantom, bot._booked_windows)
            self.assertIn(good, bot._booked_windows)
            self.assertAlmostEqual(bot._budget_cumulative(), -10.0)
            dropped = [e for e in read_events(tmp)
                       if e["event"] == "unattributed_booking_dropped"]
            self.assertEqual(len(dropped), 1)
            self.assertEqual(dropped[0]["slug"], phantom)
            q = read_quarantine(tmp)
            self.assertEqual(len(q), 1)
            self.assertEqual(q[0]["slug"], phantom)
            self.assertAlmostEqual(q[0]["amount"], 71.967)


# --------------------------------------------------------- 2. drift alarm
class TestBudgetDriftAlarm(unittest.TestCase):
    def _seeded_bot(self, tmp, balance):
        stub = FixpackStub(balance=balance)
        bot = make_bot(tmp, stub)
        bot._book_window(venue_slug("2100"), -17.646,
                         source="window_close")
        return bot  # implied balance: 1000 - 17.646 = 982.354

    def test_drift_explained_by_quarantine(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._seeded_bot(tmp, balance=1082.354)
                bot._quarantine_activity(
                    venue_slug("2200"), 100.0,
                    reason="unattributed_final_no_bot_fills")
                await bot._check_budget_drift()
                alerts = [e for e in read_events(tmp)
                          if e["event"] == "budget_drift_alert"]
                self.assertEqual(len(alerts), 1)
                self.assertAlmostEqual(alerts[0]["drift_usdc"], 100.0)
                self.assertAlmostEqual(
                    alerts[0]["quarantined_since_anchor_usdc"], 100.0)
                self.assertAlmostEqual(alerts[0]["unexplained_usdc"],
                                       0.0)
                self.assertTrue(alerts[0]["explained_by_quarantine"])
                # Informational only: entries are NOT halted.
                self.assertFalse(bot._budget_stopped())
        asyncio.run(run())

    def test_drift_unexplained(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._seeded_bot(tmp, balance=902.354)
                await bot._check_budget_drift()
                alerts = [e for e in read_events(tmp)
                          if e["event"] == "budget_drift_alert"]
                self.assertEqual(len(alerts), 1)
                self.assertAlmostEqual(alerts[0]["drift_usdc"], -80.0)
                self.assertAlmostEqual(alerts[0]["unexplained_usdc"],
                                       -80.0)
                self.assertFalse(alerts[0]["explained_by_quarantine"])
        asyncio.run(run())

    def test_small_drift_no_alert_but_status_published(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._seeded_bot(tmp, balance=992.354)
                await bot._check_budget_drift()
                alerts = [e for e in read_events(tmp)
                          if e["event"] == "budget_drift_alert"]
                self.assertEqual(alerts, [])
                with open(os.path.join(tmp, "status.json"),
                          encoding="utf-8") as fh:
                    status = json.load(fh)
                self.assertAlmostEqual(status["budget_drift_usdc"],
                                       10.0)
        asyncio.run(run())


# ------------------------------------------------- 3. venue-truth labels
class TestVenueTruthLearning(unittest.TestCase):
    def test_venue_outcome_wins_over_spot(self):
        # Spot at the close says UP; the venue's published
        # resolution says DOWN. The post-mortem must record DOWN
        # (venue) — and must not exist at all until the venue
        # outcome is available.
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 0.0, "qty_sold": 32.24,
                         "net": -32.24, "avg_px": 0.74,
                         "cost": 23.8576, "realized": 0.0}
                stub = FixpackStub(venue=venue)
                bot = make_bot(tmp, stub)
                bot.window = make_window()
                bot.gateway.begin_window(bot._current_venue_slug(),
                                         dict(EMPTY_VENUE))
                bot.strategy.apply_buy_fill(DOWN, "DOWN", 32.24, 0.74,
                                            100_000.0, time.time())
                bot._traded_this_window = True
                bot._open_trade = {
                    "window_slug": bot.window.slug, "leg": "DOWN",
                    "entry": {"shares": 32.24, "price": 0.74,
                              "fair_value": 0.81},
                    "exit": None, "first_exit_signal": None}
                # Venue has not published yet.
                bot.discovery.fetch_outcome = (
                    lambda epoch: asyncio.sleep(0, result=None))
                await bot._roll_window(final_spot=100_100.0)  # spot: UP
                self.assertEqual(read_learning(tmp), [])
                self.assertEqual(len(bot._pending_learning), 1)
                # The venue publishes DOWN — disagreeing with spot.
                bot.discovery.fetch_outcome = (
                    lambda epoch: asyncio.sleep(0, result="DOWN"))
                await bot._resolve_pending_learning()
                records = read_learning(tmp)
                self.assertEqual(len(records), 1)
                cf = records[0]["counterfactuals"]
                self.assertEqual(cf["window_outcome"], "DOWN")
                self.assertEqual(records[0]["outcome_source"],
                                 "venue")
                # Held-to-settlement on the VENUE outcome: the DOWN
                # leg won -> 32.24 x (1 - 0.74) = +8.3824 (the spot
                # reading would have said -23.8576).
                self.assertAlmostEqual(
                    cf["pnl_if_held_to_settlement_usdc"], 8.3824)
                self.assertEqual(bot._pending_learning, [])
        asyncio.run(run())


# --------------------------------------------------- 4. config validation
class TestConfigValidation(unittest.TestCase):
    def _write_env(self, tmp, body: str) -> str:
        path = os.path.join(tmp, ".env")
        with open(path, "w", encoding="utf-8") as fh:
            fh.write(body)
        return path

    def test_valid_env_loads(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_env(
                tmp, "DRY_RUN=false\nMAX_POSITION_SIZE_USDC=25\n")
            cfg = Config.from_env(path)  # must not raise
            self.assertIsInstance(cfg, Config)

    def test_typo_key_raises_with_suggestion(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_env(tmp, "MAX_POSITON_SIZE_USDC=5\n")
            with self.assertRaises(ValueError) as ctx:
                Config.from_env(path)
            self.assertIn("MAX_POSITON_SIZE_USDC",
                          str(ctx.exception))
            self.assertIn("MAX_POSITION_SIZE_USDC",
                          str(ctx.exception))

    def test_unknown_key_raises(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_env(tmp, "TOTALLY_UNKNOWN_KEY=1\n")
            with self.assertRaises(ValueError):
                Config.from_env(path)

    def test_legacy_key_warns_and_continues(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = self._write_env(tmp, "SSL_CERT_FILE=/tmp/ca.pem\n")
            cfg = Config.from_env(path)  # must not raise
            self.assertIsInstance(cfg, Config)

    def test_known_keys_cover_every_from_env_read(self):
        # Drift guard: every env name from_env actually reads must
        # be in KNOWN_ENV_KEYS, or a legitimate setting would raise.
        root = os.path.dirname(os.path.dirname(
            os.path.abspath(__file__)))
        with open(os.path.join(root, "config.py"),
                  encoding="utf-8") as fh:
            src = fh.read()
        body = src[src.index("def from_env"):]
        read_keys = set(re.findall(
            r'_get(?:_float|_int|_bool)?\(\s*"([A-Z][A-Z0-9_]*)"',
            body))
        self.assertTrue(read_keys)
        self.assertEqual(read_keys - KNOWN_ENV_KEYS, set())


if __name__ == "__main__":
    unittest.main()
