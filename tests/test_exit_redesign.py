"""Exit redesign — hold-unless-thesis-breaks (the operator-approved,
2026-10-17).

Evidence (learning post-mortems): at >= 0.75-confidence entries the
legacy exits systematically underperformed holding to settlement —
take-profits banked winners that settled at 1.0, some "take-profits"
realized losses on noise dips, stop-losses whipsawed on one-tick
dips. The redesign:

  * fair >= MIN_ENTRY_FAIR_VALUE -> fair-value TP and early TP are
    DISABLED (the position rides toward settlement);
  * thesis_break: fair < THESIS_BREAK_FAIR (0.50; 0.35 in the final
    LATE_WINDOW_SECONDS) sustained EXIT_PERSISTENCE_SECONDS (12);
  * stop_loss: legacy condition, same persistence filter;
  * profit exits never realize a loss (net of the formula fee, the
    proceeds per share must exceed the entry price);
  * bid >= FULL_VALUE_CAPTURE_BID (0.97) captures regardless.

All offline and deterministic: exits are evaluated against the
PINNED window construction (tau is an exact function of the step
offset), and spots are derived by inverting the fair-value model at
each step's tau, so the fair value the strategy computes is the
target fair at every step.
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

from bot import Bot, _classify_exit_reason
from config import Config
from discovery import MarketWindow
from execution import OrderResult
from greed import GreedScaler
from reporting import Reporter
from strategy import Position, Signal, Strategy, norm_cdf
from tests.test_confidence_floor import (
    PINNED_NOW, _Book, make_pinned_window,
)


def legacy_cfg():
    """Config with the pre-2026-10-20 exit rules re-enabled:
    thesis_break and both take-profits are DISABLED by default since
    the optimal-hold change (QUANT_NOTES Entry #4), so these tests
    of the kept code paths opt back in explicitly. Calibration is
    pinned OFF (lambda=1.0) because the scenarios pin exact raw
    model fair values via model inversion."""
    cfg = Config()
    cfg.thesis_break_enabled = True
    cfg.take_profit_enabled = True
    cfg.fair_calibration_lambda = 1.0
    return cfg


UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
STRIKE = 100_000.0
SIGMA = 0.0002
TAU0 = 600.0  # tau at PINNED_NOW for the pinned window


def spot_for_fair(p: float, tau: float) -> float:
    """Invert the model at an arbitrary tau: spot making
    fair_prob_up == p with `tau` seconds remaining."""
    lo, hi = -6.0, 6.0
    for _ in range(80):
        mid = (lo + hi) / 2
        if norm_cdf(mid) < p:
            lo = mid
        else:
            hi = mid
    z = (lo + hi) / 2
    return STRIKE * math.exp(z * SIGMA * math.sqrt(tau))


def up_position(entry: float) -> Position:
    return Position(token_id=UP, label="UP", shares=100.0,
                    entry_price=entry, entry_spot=STRIKE,
                    opened_ts=PINNED_NOW)


def run_steps(cfg, position, steps):
    """Evaluate exits over (offset_seconds, fair_up, up_bid) steps
    against ONE strategy (so persistence accumulates across steps).
    Returns the list of signals (None where no exit fired)."""
    strategy = Strategy(cfg, GreedScaler(cfg))
    strategy.position = position
    window = make_pinned_window()
    out = []
    for offset, fair_up, up_bid in steps:
        tau = TAU0 - offset
        out.append(strategy.evaluate(
            now_ts=PINNED_NOW + offset, window=window,
            up_book=_Book(bid=up_bid), down_book=_Book(bid=0.01),
            spot=spot_for_fair(fair_up, tau), sigma_per_sec=SIGMA,
            momentum_z=0.0, balance_usdc=1000.0))
    return out


def first_signal(signals):
    for i, sig in enumerate(signals):
        if sig is not None:
            return i, sig
    return None, None


class TestHighConfidenceHold(unittest.TestCase):
    def test_a_fair_085_at_price_equals_fair_does_not_take_profit(self):
        # Legacy behavior fired take-profit here (bid 0.85 >= fair
        # 0.85 + 0 premium). fair 0.85 >= floor 0.75 -> TPs disabled.
        cfg = legacy_cfg()
        signals = run_steps(cfg, up_position(0.80),
                            [(0, 0.85, 0.85), (1, 0.85, 0.85),
                             (2, 0.85, 0.85)])
        self.assertEqual(signals, [None, None, None])

    def test_a2_bid_above_fair_still_holds_below_capture(self):
        # Even with the bid ABOVE fair (0.90 vs 0.85), a
        # high-confidence position rides — 0.90 < 0.97 capture level.
        cfg = legacy_cfg()
        signals = run_steps(cfg, up_position(0.80),
                            [(0, 0.85, 0.90), (1, 0.85, 0.90)])
        self.assertEqual(signals, [None, None])


class TestThesisBreak(unittest.TestCase):
    def test_b_dip_below_050_needs_persistence(self):
        # Entry 0.40 (stop level 0.30, inactive). fair 0.45 < 0.50:
        # thesis condition holds from offset 0. 3s is not enough;
        # the exit fires once 12s have accumulated (offset 12).
        cfg = legacy_cfg()
        steps = [(k, 0.45, 0.44) for k in range(15)]
        signals = run_steps(cfg, up_position(0.40), steps)
        self.assertTrue(all(s is None for s in signals[:4]),
                        "3s dip must not exit")
        idx, sig = first_signal(signals)
        self.assertEqual(idx, 12)
        self.assertEqual(sig.exit_rule, "thesis_break")
        self.assertAlmostEqual(sig.exit_threshold, 0.50)
        self.assertGreaterEqual(sig.exit_persistence_seconds, 12.0)
        self.assertAlmostEqual(sig.exit_bid_price, 0.44)

    def test_classifier_maps_thesis_break(self):
        self.assertEqual(
            _classify_exit_reason(
                "thesis-break: fair 0.450 < thesis threshold 0.50"),
            "thesis_break")


class TestStopLossPersistence(unittest.TestCase):
    def test_c_stop_condition_needs_persistence(self):
        # Entry 0.80 -> stop level 0.70. fair 0.65: stop condition
        # holds; thesis (0.50) does not. No exit at 3s; stop_loss
        # fires at 12s accumulated.
        cfg = legacy_cfg()
        steps = [(k, 0.65, 0.60) for k in range(15)]
        signals = run_steps(cfg, up_position(0.80), steps)
        self.assertTrue(all(s is None for s in signals[:4]),
                        "3s stop condition must not fire")
        idx, sig = first_signal(signals)
        self.assertEqual(idx, 12)
        self.assertEqual(sig.exit_rule, "stop_loss")
        self.assertAlmostEqual(sig.exit_threshold, 0.70)
        self.assertGreaterEqual(sig.exit_persistence_seconds, 12.0)


class TestProfitExitFeeGuard(unittest.TestCase):
    def _cfg_with_fees(self):
        cfg = legacy_cfg()
        cfg.fee_taker_coeff = 0.0695  # reported US taker Theta
        return cfg

    def test_d_tp_blocked_when_net_below_entry(self):
        # Entry 0.585, fair 0.60, bid 0.60: the TP price condition
        # holds (bid >= fair) and the GROSS price beats entry — but
        # net of the fee (0.60 - 0.0695*0.6*0.4 = 0.5833) the exit
        # would realize a loss. Blocked, persistently.
        cfg = self._cfg_with_fees()
        signals = run_steps(cfg, up_position(0.585),
                            [(k, 0.60, 0.60) for k in range(4)])
        self.assertEqual(signals, [None] * 4)

    def test_d_tp_allowed_when_net_above_entry(self):
        # Same market, entry 0.50: net 0.5833 > 0.50 -> fair-value
        # take-profit fires immediately (no persistence on TPs).
        cfg = self._cfg_with_fees()
        idx, sig = first_signal(
            run_steps(cfg, up_position(0.50), [(0, 0.60, 0.60)]))
        self.assertEqual(idx, 0)
        self.assertEqual(sig.exit_rule, "take_profit")
        self.assertAlmostEqual(sig.exit_bid_price, 0.60)

    def test_d_same_blocked_case_fires_without_fees(self):
        # Control: with the fee coefficient at 0 the 0.585-entry case
        # fires — proving the blocker above is exactly the fee buffer.
        cfg = legacy_cfg()
        idx, sig = first_signal(
            run_steps(cfg, up_position(0.585), [(0, 0.60, 0.60)]))
        self.assertEqual(idx, 0)
        self.assertEqual(sig.exit_rule, "take_profit")


class TestFullValueCapture(unittest.TestCase):
    def test_e_bid_098_captures_even_at_fair_090(self):
        # fair 0.90 is deep in the high-confidence hold state, but a
        # 0.98 bid leaves <= 2c of upside: capture fires at once.
        cfg = legacy_cfg()
        idx, sig = first_signal(
            run_steps(cfg, up_position(0.80), [(0, 0.90, 0.98)]))
        self.assertEqual(idx, 0)
        self.assertEqual(sig.exit_rule, "take_profit")
        self.assertIn("full-value capture", sig.reason)
        self.assertAlmostEqual(sig.exit_threshold, 0.97)


class TestLateWindowThesis(unittest.TestCase):
    # Steps start at offset 520: tau = 80s < LATE_WINDOW_SECONDS (90),
    # so the LATE thesis threshold (0.35) applies throughout.
    def test_f_fair_042_does_not_exit_late(self):
        # fair 0.42 breaks the NORMAL 0.50 thesis but not the late
        # 0.35 one — even sustained 13s, no exit. (Bid 0.30 keeps the
        # legacy TPs out of the way: below fair, fat remaining edge.)
        cfg = legacy_cfg()
        steps = [(520 + k, 0.42, 0.30) for k in range(14)]
        signals = run_steps(cfg, up_position(0.20), steps)
        self.assertEqual(signals, [None] * 14)

    def test_f_fair_030_persisted_exits_late(self):
        # fair 0.30 < late threshold 0.35 (stop level for entry 0.20
        # is 0.10 — inactive), sustained -> thesis_break at 12s with
        # the LATE threshold recorded. Bid 0.15 keeps the legacy
        # profit exits out of the way (below entry, fat remaining
        # edge), isolating the thesis rule.
        cfg = legacy_cfg()
        steps = [(520 + k, 0.30, 0.15) for k in range(15)]
        signals = run_steps(cfg, up_position(0.20), steps)
        idx, sig = first_signal(signals)
        self.assertEqual(idx, 12)
        self.assertEqual(sig.exit_rule, "thesis_break")
        self.assertAlmostEqual(sig.exit_threshold, 0.35)


class TestLegacyTakeProfitBelowFloor(unittest.TestCase):
    def test_g_sub_floor_position_keeps_legacy_tp(self):
        # fair 0.60 < 0.75: the fair-value take-profit behaves as
        # before (bid >= fair + premium, no persistence).
        cfg = legacy_cfg()
        idx, sig = first_signal(
            run_steps(cfg, up_position(0.50), [(0, 0.60, 0.60)]))
        self.assertEqual(idx, 0)
        self.assertEqual(sig.exit_rule, "take_profit")
        self.assertIn("take-profit:", sig.reason)
        self.assertNotIn("full-value", sig.reason)


class TestPersistenceReset(unittest.TestCase):
    def test_h_condition_break_resets_the_clock(self):
        # Stop scenario (entry 0.80, fair 0.65): 8s of condition,
        # then 2s of fair 0.85 (condition broken), then the dip
        # resumes. The second dip needs a FRESH 12s: no exit through
        # 11s of it, stop_loss at 12s of it (offset 23).
        cfg = legacy_cfg()
        steps = ([(k, 0.65, 0.60) for k in range(0, 9)]
                 + [(k, 0.85, 0.60) for k in range(9, 11)]
                 + [(k, 0.65, 0.60) for k in range(11, 26)])
        signals = run_steps(cfg, up_position(0.80), steps)
        self.assertTrue(all(s is None for s in signals[:23]),
                        "reset clock: second dip must re-sustain")
        idx, sig = first_signal(signals)
        self.assertEqual(idx, 23)
        self.assertEqual(sig.exit_rule, "stop_loss")


class _ImmediateAdapter:
    LIVE_IMPLEMENTED = False

    async def place_limit_order(self, *, window, label, instrument_id,
                                side, limit_price, shares):
        return OrderResult(order_id=f"imm-{side}", status="filled",
                           filled_shares=shares, avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return 1000.0

    async def settle_position(self, position, won):
        pass


class TestExitAuditReporting(unittest.TestCase):
    def test_exit_event_and_postmortem_carry_rule_and_inputs(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                cfg = legacy_cfg()
                cfg.dry_run = True
                bot = Bot(cfg, adapter=_ImmediateAdapter(),
                          reporter=Reporter(tmp),
                          state_path=os.path.join(tmp, "state.json"))
                start = datetime.now(timezone.utc) - timedelta(seconds=300)
                bot.window = MarketWindow(
                    slug="btc-updown-15m-test", title="test",
                    condition_id="0xtest", up_token_id=UP,
                    down_token_id=DOWN, window_start=start,
                    window_end=start + timedelta(seconds=900),
                    tick_size=0.01, min_order_size=5.0, neg_risk=False,
                    strike=100_000.0, strike_source="test")
                # Phase 2 gates (prompt 01): seed fresh US books.
                for _tok in (UP, DOWN):
                    bot.us_book_cache.register(_tok).apply_snapshot(
                        [{"price": 0.54, "size": 500.0}],
                        [{"price": 0.55, "size": 500.0}])
                buy = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.40, shares=100.0, usdc=40.0,
                             fair=0.80, edge_cents=40.0, reason="entry",
                             ask_price=0.40)
                await bot._execute(buy, spot=100_300.0)
                sell = Signal(
                    kind="SELL", label="UP", token_id=UP,
                    limit_price=0.44, shares=100.0, usdc=44.0, fair=0.45,
                    edge_cents=-1.0,
                    reason=("thesis-break: fair 0.450 < thesis "
                            "threshold 0.50 (tau 300s), sustained "
                            "12.5s >= 12s persistence"),
                    exit_rule="thesis_break",
                    exit_persistence_seconds=12.5,
                    exit_threshold=0.50, exit_bid_price=0.44)
                await bot._execute(sell, spot=99_500.0)
                await bot._roll_window(final_spot=99_000.0)
                with open(os.path.join(tmp, "events.jsonl"),
                          encoding="utf-8") as fh:
                    events = [json.loads(x) for x in fh if x.strip()]
                exits = [e for e in events if e["event"] == "exit"]
                self.assertTrue(exits)
                ev = exits[-1]
                self.assertEqual(ev["reason"], "thesis_break")
                self.assertEqual(ev["exit_rule"], "thesis_break")
                self.assertAlmostEqual(ev["fair_at_exit"], 0.45)
                self.assertAlmostEqual(ev["persistence_seconds"], 12.5)
                self.assertAlmostEqual(ev["threshold_used"], 0.50)
                self.assertAlmostEqual(ev["bid_at_exit"], 0.44)
                self.assertAlmostEqual(ev["entry_price"], 0.40)
                with open(os.path.join(tmp, "learning.jsonl"),
                          encoding="utf-8") as fh:
                    records = [json.loads(x) for x in fh if x.strip()]
                pm = [r for r in records
                      if r.get("record") == "trade_postmortem"]
                self.assertEqual(len(pm), 1)
                ex = pm[0]["exit"]
                self.assertEqual(ex["reason"], "thesis_break")
                self.assertEqual(ex["exit_rule"], "thesis_break")
                self.assertAlmostEqual(ex["fair_at_exit"], 0.45)
                self.assertAlmostEqual(ex["persistence_seconds"], 12.5)
                self.assertAlmostEqual(ex["threshold_used"], 0.50)
                self.assertAlmostEqual(ex["bid_at_exit"], 0.44)
                # Counterfactuals still computed (held-to-settlement
                # on a DOWN outcome for an UP entry at 0.40).
                cf = pm[0]["counterfactuals"]
                self.assertEqual(cf["window_outcome"], "DOWN")
                self.assertAlmostEqual(
                    cf["pnl_if_held_to_settlement_usdc"], -40.0)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
