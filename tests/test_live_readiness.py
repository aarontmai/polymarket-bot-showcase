"""Live-readiness tests (2026-10-17): hard $500 live bankroll cap,
restart persistence, learning post-mortems, and the (disabled) RR
override. All offline with stub adapters — no network, no real orders.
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
from state import BotState
from strategy import Signal

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


class StubAdapter:
    LIVE_IMPLEMENTED = False

    def __init__(self, balance: float = 2500.0):
        self._balance = balance
        self.placed: list[dict] = []
        # Simulated venue position (YES terms) for the gateway's
        # venue-truth adoption: tests seed this to mirror any position
        # they load into the strategy, exactly as the real venue would
        # report it via portfolio.positions().
        self.venue_position = {"qty_bought": 0.0, "qty_sold": 0.0,
                               "net": 0.0, "avg_px": 0.0, "cost": 0.0,
                               "realized": 0.0}

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        self.placed.append({"side": side, "label": label, "shares": shares,
                            "limit_price": limit_price})
        return OrderResult(order_id=f"stub-{len(self.placed)}", status="filled",
                           filled_shares=shares, avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return self._balance

    async def get_market_position(self, slug):
        return dict(self.venue_position)


def make_window(slug: str = "btc-updown-15m-1792261800",
                start: datetime | None = None) -> MarketWindow:
    start = start or (datetime.now(timezone.utc) - timedelta(seconds=300))
    return MarketWindow(
        slug=slug, title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )


def make_bot(tmp: str, *, dry_run: bool, balance: float = 2500.0,
             state_name: str = "state.json") -> Bot:
    cfg = Config()
    cfg.dry_run = dry_run
    cfg.live_capital_cap_usdc = 500.0
    bot = Bot(cfg, adapter=StubAdapter(balance),
              reporter=Reporter(tmp), state_path=os.path.join(tmp, state_name))
    # Phase 2 gates (prompt 01): entries require fresh US books
    # for both legs — seed them so this file's own subject is
    # exercised, not the gate.
    for _tok in (UP, DOWN):
        bot.us_book_cache.register(_tok).apply_snapshot(
            [{"price": 0.54, "size": 500.0}],
            [{"price": 0.55, "size": 500.0}])
    return bot


class TestLiveCap(unittest.TestCase):
    def test_cap_binds_sizing_balance(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_bot(tmp, dry_run=False, balance=2500.0)
                # Real balance $2,500 -> effective bankroll is the $500 cap.
                self.assertAlmostEqual(await bot._balance(), 500.0)
                # A $120 open position reduces headroom to $380.
                bot.strategy.apply_buy_fill(UP, "UP", 250.0, 0.48, 100_000.0,
                                            time.time())
                self.assertAlmostEqual(bot._committed_capital(), 120.0)
                self.assertAlmostEqual(await bot._balance(), 380.0)

        asyncio.run(run())

    def test_dry_run_uncapped(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_bot(tmp, dry_run=True, balance=2500.0)
                self.assertAlmostEqual(await bot._balance(), 2500.0)

        asyncio.run(run())

    def test_execute_guard_refuses_over_cap_buy(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_bot(tmp, dry_run=False)
                bot.window = make_window()
                # $450 already committed (the venue reports the same
                # position — adoption at entry must agree with it)...
                bot.strategy.apply_buy_fill(UP, "UP", 900.0, 0.50, 100_000.0,
                                            time.time())
                bot.adapter.venue_position = {
                    "qty_bought": 900.0, "qty_sold": 0.0, "net": 900.0,
                    "avg_px": 0.50, "cost": 450.0, "realized": 0.0}
                # ...a further $100 buy would breach the $500 cap: refused.
                # (Same-label ADD: under the gateway's single-position
                # invariant a DOWN buy here would be a flip and is
                # refused on those grounds instead — see gateway tests.)
                sig = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.50, shares=200.0, usdc=100.0,
                             fair=0.60, edge_cents=10.0, reason="test")
                await bot._execute(sig, spot=100_000.0)
                self.assertEqual(bot.adapter.placed, [])
                # A $40 buy fits the remaining $50 envelope headroom,
                # but since the 2026-12-07 double-fill fix it is
                # STILL refused — by the gateway, not this guard: the
                # $450 position is a reconciled (adopted) fill, so
                # the leg is closed to further entries and the
                # aggregate position cost is already far over
                # MAX_POSITION_SIZE_USDC. Stacking onto an open
                # position is exactly what the fix prohibits.
                sig2 = Signal(kind="BUY", label="UP", token_id=UP,
                              limit_price=0.50, shares=80.0, usdc=40.0,
                              fair=0.60, edge_cents=10.0, reason="test")
                await bot._execute(sig2, spot=100_000.0)
                self.assertEqual(len(bot.adapter.placed), 0)

        asyncio.run(run())


class TestRROverride(unittest.TestCase):
    """Confirmed definition (the operator): ER = (fair - ask) / ask > 0.80
    raises the entry's bankroll cap from $500 to min(balance, $1000).
    The per-position $100 cap is NOT lifted."""

    def _live_bot(self, tmp: str) -> Bot:
        bot = make_bot(tmp, dry_run=False, balance=2500.0)
        bot.cfg.rr_override_enabled = True
        return bot

    def test_high_expected_return_fires_and_raises_cap(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._live_bot(tmp)
                await bot._balance()  # populates the real-balance cache
                sig = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.41, shares=100.0, usdc=41.0,
                             fair=0.75, edge_cents=35.0, reason="test",
                             ask_price=0.40)
                check = bot._rr_override_check(sig)
                # (0.75 - 0.40)/0.40 = 87.5% > 80% -> fires.
                self.assertAlmostEqual(check["expected_return"], 0.875)
                self.assertTrue(check["fired"])
                self.assertTrue(check["applied"])
                sig.rr_override = check
                # Cap for this entry: min($2,500 balance, $1,000) = $1,000.
                self.assertAlmostEqual(bot._entry_cap_usdc(sig), 1000.0)

        asyncio.run(run())

    def test_moderate_expected_return_does_not_fire(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._live_bot(tmp)
                await bot._balance()
                sig = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.41, shares=100.0, usdc=41.0,
                             fair=0.60, edge_cents=20.0, reason="test",
                             ask_price=0.40)
                check = bot._rr_override_check(sig)
                # (0.60 - 0.40)/0.40 = 50% -> does not fire; cap stays $500.
                self.assertAlmostEqual(check["expected_return"], 0.50)
                self.assertFalse(check["fired"])
                self.assertFalse(check["applied"])
                sig.rr_override = check
                self.assertAlmostEqual(bot._entry_cap_usdc(sig), 500.0)

        asyncio.run(run())

    def test_fired_override_resizes_but_position_cap_still_binds(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._live_bot(tmp)
                await bot._balance()
                # Cheap leg: fair 0.19 vs ask 0.10 -> ER 90% fires.
                # Sized at the $500 effective balance first (Kelly 0.11
                # adjusted -> ~$55), the override re-sizes against
                # $1,000 — but MAX_POSITION_SIZE_USDC=$100 still binds.
                from strategy import compute_order_size
                size500 = compute_order_size(
                    p=0.19, price=0.10, balance_usdc=500.0,
                    kelly_multiplier=1.1, cfg=bot.cfg)
                sig = Signal(kind="BUY", label="DOWN", token_id=DOWN,
                             limit_price=0.11, shares=size500.shares,
                             usdc=size500.usdc, fair=0.19, edge_cents=9.0,
                             reason="test", ask_price=0.10, size=size500)
                bot._apply_rr_override(sig, balance_used=500.0)
                self.assertTrue(sig.rr_override["applied"])
                self.assertGreater(sig.usdc, size500.usdc)
                self.assertLessEqual(sig.usdc,
                                     bot.cfg.max_position_size_usdc + 1e-9)

        asyncio.run(run())

    def test_override_never_applies_in_dry_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            bot = make_bot(tmp, dry_run=True)
            bot.cfg.rr_override_enabled = True
            sig = Signal(kind="BUY", label="UP", token_id=UP,
                         limit_price=0.41, shares=100.0, usdc=41.0,
                         fair=0.75, edge_cents=35.0, reason="test",
                         ask_price=0.40)
            check = bot._rr_override_check(sig)
            self.assertTrue(check["fired"])
            self.assertFalse(check["applied"])  # live-mode concept only


class TestPersistence(unittest.TestCase):
    def test_accounting_and_day_pnl_survive_restart(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = os.path.join(tmp, "state.json")
            cfg = Config()  # dry-run defaults (real DryRunAdapter)
            bot_a = Bot(cfg, reporter=Reporter(tmp), state_path=state_path)
            bot_a._cum_pnl = 12.50
            bot_a._day_pnl = 12.50
            bot_a._windows_traded = 3
            bot_a._wins = 2
            bot_a._day_windows = 3
            bot_a._day_wins = 2
            bot_a.adapter.cash = 777.0
            bot_a._save_state()

            bot_b = Bot(cfg, reporter=Reporter(tmp), state_path=state_path)
            self.assertAlmostEqual(bot_b._cum_pnl, 12.50)
            self.assertAlmostEqual(bot_b._day_pnl, 12.50)  # same-day restore
            self.assertEqual(bot_b._windows_traded, 3)
            self.assertEqual(bot_b._wins, 2)
            self.assertAlmostEqual(bot_b.adapter.cash, 777.0)

    def test_orphaned_position_marked_settled_unknown(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = os.path.join(tmp, "state.json")
            BotState(
                day_date="2026-10-17",
                open_position={
                    "token_id": UP, "label": "UP", "shares": 50.0,
                    "entry_price": 0.40, "entry_spot": 99_000.0,
                    "opened_ts": time.time() - 3600,
                    "window_slug": "btc-updown-15m-old",
                    "strike": 99_000.0, "window_end_ts": time.time() - 1800,
                    "entry_context": {"window_slug": "btc-updown-15m-old",
                                      "leg": "UP", "entry": {"price": 0.40}},
                },
            ).save(state_path)
            bot = make_bot(tmp, dry_run=True)
            bot._state_path = state_path
            bot._restore_state()
            bot.window = make_window()  # a different, current window
            bot.reconcile_persisted_position()
            self.assertIsNone(bot.strategy.position)
            with open(os.path.join(tmp, "learning.jsonl"),
                      encoding="utf-8") as fh:
                records = [json.loads(x) for x in fh if x.strip()]
            self.assertEqual(records[0]["exit"]["reason"],
                             "settlement_unknown_bot_down")
            with open(os.path.join(tmp, "events.jsonl"),
                      encoding="utf-8") as fh:
                events = [json.loads(x) for x in fh if x.strip()]
            self.assertTrue(any(e["event"] == "error"
                                and e["source"] == "state_reconcile"
                                for e in events))

    def test_live_position_restored_into_current_window(self):
        with tempfile.TemporaryDirectory() as tmp:
            state_path = os.path.join(tmp, "state.json")
            window = make_window()
            BotState(
                day_date="2026-10-17",
                open_position={
                    "token_id": UP, "label": "UP", "shares": 50.0,
                    "entry_price": 0.40, "entry_spot": 100_100.0,
                    "opened_ts": time.time() - 60,
                    "window_slug": window.slug, "strike": 100_000.0,
                    "window_end_ts": window.window_end_ts,
                    "entry_context": None,
                },
            ).save(state_path)
            bot = make_bot(tmp, dry_run=True)
            bot._state_path = state_path
            bot._restore_state()
            bot.window = window
            bot.reconcile_persisted_position()
            self.assertIsNotNone(bot.strategy.position)
            self.assertAlmostEqual(bot.strategy.position.shares, 50.0)


class TestLearningRecords(unittest.TestCase):
    def test_finalize_counterfactuals(self):
        with tempfile.TemporaryDirectory() as tmp:
            bot = make_bot(tmp, dry_run=True)
            trade = {
                "window_slug": "w1", "leg": "UP",
                "entry": {"price": 0.40, "shares": 100.0, "fair_value": 0.73,
                          "slippage_vs_ask": 0.0},
                "exit": {"reason": "take_profit", "price": 0.74,
                         "realized_pnl_usdc": 34.0},
                "first_exit_signal": {"ts": 1.0, "reason": "take_profit",
                                      "price": 0.70},
            }
            rec = bot._finalize_learning(trade, outcome="UP")
            cf = rec["counterfactuals"]
            self.assertAlmostEqual(cf["pnl_if_held_to_settlement_usdc"], 60.0)
            self.assertAlmostEqual(cf["pnl_if_first_exit_signal_usdc"], 30.0)
            self.assertTrue(cf["fair_on_right_side"])
            rec2 = bot._finalize_learning(trade, outcome="DOWN")
            self.assertAlmostEqual(
                rec2["counterfactuals"]["pnl_if_held_to_settlement_usdc"], -40.0)
            self.assertFalse(rec2["counterfactuals"]["fair_on_right_side"])

    def test_round_trip_writes_learning_at_window_close(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_bot(tmp, dry_run=True)
                bot.window = make_window()
                buy = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.40, shares=100.0, usdc=40.0,
                             fair=0.73, edge_cents=33.0, reason="entry",
                             ask_price=0.40)
                await bot._execute(buy, spot=100_300.0)
                self.assertIsNotNone(bot._open_trade)
                bot._first_exit_signal = {"ts": time.time(),
                                          "reason": "take_profit",
                                          "price": 0.70}
                sell = Signal(kind="SELL", label="UP", token_id=UP,
                              limit_price=0.74, shares=100.0, usdc=74.0,
                              fair=0.60, edge_cents=14.0,
                              reason="take-profit: bid 0.740 >= fair 0.600")
                await bot._execute(sell, spot=100_300.0)
                self.assertEqual(len(bot._pending_learning), 1)
                await bot._roll_window(final_spot=100_500.0)  # UP wins
                with open(os.path.join(tmp, "learning.jsonl"),
                          encoding="utf-8") as fh:
                    records = [json.loads(x) for x in fh if x.strip()]
                self.assertEqual(len(records), 1)
                rec = records[0]
                self.assertEqual(rec["exit"]["reason"], "take_profit")
                self.assertAlmostEqual(rec["exit"]["realized_pnl_usdc"], 34.0)
                self.assertAlmostEqual(
                    rec["counterfactuals"]["pnl_if_held_to_settlement_usdc"],
                    60.0)
                self.assertAlmostEqual(
                    rec["counterfactuals"]["pnl_if_first_exit_signal_usdc"],
                    30.0)
                # State persisted: no open position, pending drained.
                state = BotState.load(os.path.join(tmp, "state.json"))
                self.assertIsNotNone(state)
                self.assertIsNone(state.open_position)
                self.assertEqual(state.pending_learning, [])

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
