"""Settlement-recovery tests (dry-run, mocked Gamma outcome, no
network): the startup pass that books windows whose close the bot
missed while it was down (VM replacements kill it every 1–2 h).

Motivating backlog (2026-10-17 → 2026-10-19, paper era): 10 positions
dropped as settled-unknown by reconcile_persisted_position and 10
exited trades stranded in pending_learning across 15 windows — none
of their P/L was ever booked. The pass resolves each window's
outcome from the Gamma event's published resolution
(MarketDiscovery.fetch_outcome) and books it through the normal
accounting path, flagged recovered=True.

Pinned behavior:
  * resolved win / resolved loss book exactly like a live close
    (cash settlement, exit event, post-mortem, window_close,
    counters), with the recovered flag on every record;
  * a persisted position in an ended window is recovered BEFORE
    reconcile_persisted_position can mark it settled-unknown;
  * an unresolvable outcome — or a position whose cost basis was
    never persisted — stays settled-unknown, untouched;
  * running the pass twice (or again after a fresh restart) never
    double-books;
  * remnants of the CURRENT (still-live) window are never touched;
  * live mode is a no-op (venue reconcile owns recovery there).
"""

import asyncio
import json
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot import Bot
from config import Config
from reporting import Reporter
from state import BotState

# Past windows (Oct 18–19, 2026) — always ended at test time.
EPOCH_A = 1792372500                      # 2026-10-19 01:15 UTC
SLUG_A = f"btc-updown-15m-{EPOCH_A}"
EPOCH_B = 1792395000                      # 2026-10-19 07:30 UTC
SLUG_B = f"btc-updown-15m-{EPOCH_B}"
EPOCH_C = 1792287900                      # 2026-10-18 01:45 UTC
SLUG_C = f"btc-updown-15m-{EPOCH_C}"


def read_events(tmp: str) -> list:
    path = os.path.join(tmp, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def read_learning(tmp: str) -> list:
    path = os.path.join(tmp, "learning.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def write_learning(tmp: str, records: list) -> None:
    with open(os.path.join(tmp, "learning.jsonl"), "w",
              encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec) + "\n")


def unknown_record(slug: str, leg: str, shares, price) -> dict:
    """The record reconcile_persisted_position writes when a
    position's window ended while the bot was down."""
    entry = None
    if shares is not None:
        entry = {"price": price, "shares": shares, "fair_value": 0.80,
                 "slippage_vs_ask": 0.0}
    return {"record": "trade_postmortem", "window_slug": slug,
            "leg": leg, "entry": entry,
            "exit": {"reason": "settlement_unknown_bot_down",
                     "price": None, "realized_pnl_usdc": None},
            "counterfactuals": {"window_outcome": None,
                                "pnl_if_held_to_settlement_usdc": None,
                                "pnl_if_first_exit_signal_usdc": None,
                                "fair_on_right_side": None}}


def pending_trade(slug: str, leg: str, shares: float, price: float,
                  realized: float) -> dict:
    """An _open_trade dict for a trade that exited in-window (the
    shape _pending_learning holds while awaiting the outcome)."""
    return {"window_slug": slug, "leg": leg,
            "entry": {"price": price, "shares": shares,
                      "fair_value": 0.80, "slippage_vs_ask": 0.0},
            "exit": {"reason": "take_profit", "exit_rule": "take_profit",
                     "price": price + 0.05,
                     "realized_pnl_usdc": realized},
            "first_exit_signal": None}


def make_bot(tmp: str, *, outcomes: dict, balance: float = 1000.0,
             state: BotState | None = None) -> Bot:
    cfg = Config()
    cfg.dry_run = True
    cfg.dry_run_starting_balance_usdc = balance
    state_path = os.path.join(tmp, "state.json")
    if state is not None:
        state.save(state_path)
    bot = Bot(cfg, reporter=Reporter(tmp), state_path=state_path)

    async def fake_outcome(epoch: int):
        return outcomes.get(epoch)

    bot.discovery.fetch_outcome = fake_outcome
    return bot


def closes(tmp: str, slug: str) -> list:
    return [e for e in read_events(tmp)
            if e["event"] == "window_close" and e["slug"] == slug]


class TestRecoveredWin(unittest.TestCase):
    def test_resolved_win_books_like_a_live_close(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                # DOWN 100 @ 0.60 dropped as unknown; entry cost ($60)
                # already out of the $1,000 starting cash.
                write_learning(tmp, [unknown_record(SLUG_A, "DOWN",
                                                    100.0, 0.60)])
                bot = make_bot(tmp, outcomes={EPOCH_A: "DOWN"},
                               balance=940.0)
                await bot.recover_settlements()
                # Settlement: +100 x (1 - 0.60) = +40; cash credited
                # the $100 payout.
                self.assertAlmostEqual(bot._cum_pnl, 40.0)
                self.assertEqual(bot._windows_traded, 1)
                self.assertEqual(bot._wins, 1)
                self.assertAlmostEqual(bot.adapter.cash, 1040.0)
                ev = closes(tmp, SLUG_A)
                self.assertEqual(len(ev), 1)
                self.assertEqual(ev[0]["result"], "settlement_win")
                self.assertEqual(ev[0]["outcome"], "DOWN")
                self.assertTrue(ev[0]["recovered"])
                exits = [e for e in read_events(tmp)
                         if e["event"] == "exit"]
                self.assertEqual(len(exits), 1)
                self.assertEqual(exits[0]["reason"], "settlement")
                self.assertTrue(exits[0]["recovered"])
                post = [r for r in read_learning(tmp)
                        if r.get("recovered")]
                self.assertEqual(len(post), 1)
                self.assertEqual(
                    post[0]["counterfactuals"]["window_outcome"], "DOWN")
                self.assertAlmostEqual(
                    post[0]["counterfactuals"]
                    ["pnl_if_held_to_settlement_usdc"], 40.0)
                self.assertIn(SLUG_A, bot._recovered_windows)
        asyncio.run(run())


class TestRecoveredPersistedPosition(unittest.TestCase):
    def test_ended_position_recovered_before_unknown_marking(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                entry_ctx = {
                    "window_slug": SLUG_A, "leg": "UP",
                    "entry": {"price": 0.80, "shares": 50.0,
                              "fair_value": 0.85,
                              "slippage_vs_ask": 0.0},
                    "first_exit_signal": None}
                state = BotState(
                    cash=960.0,  # $40 entry cost already deducted
                    open_position={
                        "token_id": "tok", "label": "UP",
                        "shares": 50.0, "entry_price": 0.80,
                        "entry_spot": 100_000.0, "opened_ts": EPOCH_A,
                        "window_slug": SLUG_A, "strike": 100_000.0,
                        "window_end_ts": EPOCH_A + 900,
                        "entry_context": entry_ctx})
                bot = make_bot(tmp, outcomes={EPOCH_A: "DOWN"},
                               state=state)
                self.assertIsNotNone(bot._persisted_position)
                await bot.recover_settlements()
                # UP lost: 50 x (0 - 0.80) = -40; payout 0, cash same.
                self.assertAlmostEqual(bot._cum_pnl, -40.0)
                self.assertEqual(bot._wins, 0)
                self.assertAlmostEqual(bot.adapter.cash, 960.0)
                self.assertIsNone(bot._persisted_position)
                ev = closes(tmp, SLUG_A)
                self.assertEqual(len(ev), 1)
                self.assertEqual(ev[0]["result"], "settlement_loss")
                # The old reconcile path must now have nothing to
                # mark unknown.
                bot.reconcile_persisted_position()
                unknowns = [r for r in read_learning(tmp)
                            if (r.get("exit") or {}).get("reason")
                            == "settlement_unknown_bot_down"]
                self.assertEqual(unknowns, [])
                # Persisted state carries no open position anymore.
                saved = BotState.load(os.path.join(tmp, "state.json"))
                self.assertIsNone(saved.open_position)
                self.assertIn(SLUG_A, saved.recovered_windows)
        asyncio.run(run())


class TestUnresolvable(unittest.TestCase):
    def test_unknown_outcome_leaves_everything_untouched(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                write_learning(tmp, [unknown_record(SLUG_A, "DOWN",
                                                    100.0, 0.60)])
                bot = make_bot(tmp, outcomes={}, balance=940.0)
                bot._pending_learning.append(
                    pending_trade(SLUG_A, "DOWN", 10.0, 0.70, 1.25))
                await bot.recover_settlements()
                self.assertAlmostEqual(bot._cum_pnl, 0.0)
                self.assertEqual(bot._windows_traded, 0)
                self.assertAlmostEqual(bot.adapter.cash, 940.0)
                self.assertEqual(closes(tmp, SLUG_A), [])
                self.assertEqual(len(bot._pending_learning), 1)
                self.assertEqual(bot._recovered_windows, {})
        asyncio.run(run())

    def test_missing_cost_basis_stays_unknown(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                # The corrupt Oct-17 class: entry context never
                # persisted (shares/price None) — outcome resolvable
                # but no honest P/L exists.
                write_learning(tmp, [unknown_record(SLUG_C, "UP",
                                                    None, None)])
                bot = make_bot(tmp, outcomes={EPOCH_C: "UP"})
                await bot.recover_settlements()
                self.assertAlmostEqual(bot._cum_pnl, 0.0)
                self.assertEqual(bot._windows_traded, 0)
                self.assertEqual(closes(tmp, SLUG_C), [])
                self.assertEqual(bot._recovered_windows, {})
        asyncio.run(run())


class TestPendingOnlyAndMixed(unittest.TestCase):
    def test_pending_trades_book_without_touching_cash(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_bot(tmp, outcomes={EPOCH_C: "UP"},
                               balance=1234.0)
                bot._pending_learning.extend([
                    pending_trade(SLUG_C, "UP", 100.0, 0.70, 10.5),
                    pending_trade(SLUG_C, "UP", 40.0, 0.75, -3.0)])
                # Invariant: an exit record persisted pre-death means its
                # P/L was already credited to _cum_pnl at exit time (the
                # two are saved atomically). Model that here.
                bot._cum_pnl = 7.5
                await bot.recover_settlements()
                # Recovery must NOT credit them again (2026-10-22:
                # +$42.6635 double-count on 1792632600).
                self.assertAlmostEqual(bot._cum_pnl, 7.5)
                self.assertEqual(bot._windows_traded, 1)
                self.assertEqual(bot._wins, 1)
                # Exits already moved cash at fill time; recovery
                # must NOT settle anything for them.
                self.assertAlmostEqual(bot.adapter.cash, 1234.0)
                self.assertEqual(bot._pending_learning, [])
                ev = closes(tmp, SLUG_C)
                self.assertEqual(len(ev), 1)
                self.assertEqual(ev[0]["result"], "win")
                # The window's reported P/L still reflects the trades.
                self.assertAlmostEqual(ev[0]["window_pnl_usdc"], 7.5)
                post = [r for r in read_learning(tmp)
                        if r.get("recovered")]
                self.assertEqual(len(post), 2)
                self.assertAlmostEqual(
                    post[0]["counterfactuals"]
                    ["pnl_if_held_to_settlement_usdc"], 30.0)
        asyncio.run(run())

    def test_exited_remnant_never_recredits_cum(self):
        """Regression test for the 2026-10-22 incident: window
        1792632600's take_profit exit (+$42.6635) credited _cum_pnl at
        exit time; the startup recovery then booked the remnant's exit
        record a second time. Recovery of a fully-exited remnant must
        leave _cum_pnl exactly where the exit left it."""
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = make_bot(tmp, outcomes={EPOCH_C: "UP"},
                               balance=1000.0)
                bot._pending_learning.append(
                    pending_trade(SLUG_C, "DOWN", 147.05, 0.6899,
                                  42.6635))
                bot._cum_pnl = 436.5503  # as restored at the 01:45 UTC
                # startup: prior cum + the exit-time credit
                await bot.recover_settlements()
                self.assertAlmostEqual(bot._cum_pnl, 436.5503)
                ev = closes(tmp, SLUG_C)
                self.assertEqual(len(ev), 1)
                self.assertTrue(ev[0].get("recovered"))
                self.assertAlmostEqual(ev[0]["window_pnl_usdc"],
                                       42.6635)
                # And a second pass / restart still cannot re-book it.
                await bot.recover_settlements()
                self.assertAlmostEqual(bot._cum_pnl, 436.5503)
                self.assertEqual(len(closes(tmp, SLUG_C)), 1)
        asyncio.run(run())

    def test_mixed_window_books_once_with_combined_pnl(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                # Same window: an exited UP trade (+2.0) AND a DOWN
                # 26 @ 0.6269 position dropped as unknown.
                write_learning(tmp, [unknown_record(
                    SLUG_B, "DOWN", 26.0, 0.6269230769230769)])
                bot = make_bot(tmp, outcomes={EPOCH_B: "DOWN"},
                               balance=500.0)
                bot._pending_learning.append(
                    pending_trade(SLUG_B, "UP", 20.0, 0.60, 2.0))
                # The exited trade's +2.0 was already credited at exit
                # time (persisted exit record); only the settlement of
                # the dropped DOWN position adds new ledger value.
                bot._cum_pnl = 2.0
                await bot.recover_settlements()
                settle = 26.0 * (1.0 - 0.6269230769230769)
                self.assertAlmostEqual(bot._cum_pnl, 2.0 + settle)
                self.assertEqual(bot._windows_traded, 1)
                ev = closes(tmp, SLUG_B)
                self.assertEqual(len(ev), 1)
                self.assertAlmostEqual(ev[0]["window_pnl_usdc"],
                                       settle + 2.0)
                post = [r for r in read_learning(tmp)
                        if r.get("recovered")]
                self.assertEqual(len(post), 2)  # position + exited trade
        asyncio.run(run())


class TestIdempotency(unittest.TestCase):
    def test_second_pass_and_fresh_restart_never_double_book(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                write_learning(tmp, [unknown_record(SLUG_A, "DOWN",
                                                    100.0, 0.60)])
                bot = make_bot(tmp, outcomes={EPOCH_A: "DOWN"},
                               balance=940.0)
                await bot.recover_settlements()
                await bot.recover_settlements()  # same process, again
                self.assertAlmostEqual(bot._cum_pnl, 40.0)
                self.assertEqual(len(closes(tmp, SLUG_A)), 1)
                # Fresh Bot over the same reports/state (a restart):
                bot2 = make_bot(tmp, outcomes={EPOCH_A: "DOWN"})
                self.assertAlmostEqual(bot2._cum_pnl, 40.0)
                await bot2.recover_settlements()
                self.assertAlmostEqual(bot2._cum_pnl, 40.0)
                self.assertEqual(bot2._windows_traded, 1)
                self.assertAlmostEqual(bot2.adapter.cash, 1040.0)
                self.assertEqual(len(closes(tmp, SLUG_A)), 1)
                post = [r for r in read_learning(tmp)
                        if r.get("recovered")]
                self.assertEqual(len(post), 1)
        asyncio.run(run())


class TestGuards(unittest.TestCase):
    def test_live_window_remnants_untouched(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                now_epoch = (int(time.time()) // 900) * 900
                live_slug = f"btc-updown-15m-{now_epoch}"
                bot = make_bot(tmp, outcomes={now_epoch: "UP"})
                bot._pending_learning.append(
                    pending_trade(live_slug, "UP", 10.0, 0.70, 1.0))
                await bot.recover_settlements()
                self.assertEqual(bot._windows_traded, 0)
                self.assertEqual(len(bot._pending_learning), 1)
                self.assertEqual(closes(tmp, live_slug), [])
        asyncio.run(run())

    def test_live_mode_is_noop(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                write_learning(tmp, [unknown_record(SLUG_A, "DOWN",
                                                    100.0, 0.60)])
                cfg = Config()
                cfg.dry_run = False
                bot = Bot(cfg, reporter=Reporter(tmp),
                          state_path=os.path.join(tmp, "state.json"))
                bot.discovery.fetch_outcome = (
                    lambda epoch: asyncio.sleep(0, result="DOWN"))
                await bot.recover_settlements()
                self.assertEqual(closes(tmp, SLUG_A), [])
                self.assertEqual(bot._recovered_windows, {})
        asyncio.run(run())

    def test_day_attribution_follows_window_date(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                write_learning(tmp, [unknown_record(SLUG_A, "DOWN",
                                                    100.0, 0.60)])
                bot = make_bot(tmp, outcomes={EPOCH_A: "DOWN"},
                               balance=940.0)
                # EPOCH_A's UTC date is 2026-10-19: call that "today".
                bot._day_date = "2026-10-19"
                await bot.recover_settlements()
                self.assertAlmostEqual(bot._day_pnl, 40.0)
                self.assertEqual(bot._day_windows, 1)
                self.assertEqual(bot._day_wins, 1)
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
