"""Confidence floor (the operator's tuning, 2026-10-17): entries require the
model's fair value for the leg to be >= MIN_ENTRY_FAIR_VALUE (default
0.75). The floor lives in Strategy.evaluate BEFORE the greed scaler,
margin check, and sizing — so no edge magnitude, greed state, or the
bot-level RR override can admit a sub-floor entry, and the greed scaler
cannot lower it. Skips are recorded on the strategy
(last_confidence_skip) and surfaced by the bot as countable
entry_skip_confidence events.

All offline. Fair values are produced by choosing spot from the
model's own z-score: spot = strike * exp(z * sigma * sqrt(tau)) with
tau = 600s, sigma = 0.0002, strike = 100_000.

BOUNDARY TESTS use a PINNED construction (make_pinned_window /
evaluate_pinned): the window and now_ts are derived from a fixed
epoch, so tau inside Strategy.evaluate is exactly 600.0 and the fair
value it computes is a known double — no wall clock anywhere in the
fair-value path. This matters because dFair/dTau at fair ~0.75 is
about -1.8e-4 per second: the old wall-clock scenario captured
time.time() BEFORE building the window, so the strategy's tau came
out a few microseconds ABOVE 600, its fair a few 1e-10 BELOW the
test's, and an exact-equality floor comparison flipped with
scheduling jitter (observed deltas: -1.7e-10 and -7.4e-10). A
zero-margin equality leg cannot survive that; a pinned one is
bit-stable.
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

from bot import Bot
from config import Config
from discovery import MarketWindow
from execution import OrderResult
from greed import GreedScaler
from reporting import Reporter
from strategy import Strategy, fair_prob_up, norm_cdf


def make_cfg():
    """Config for floor-mechanics tests: fair-value calibration
    pinned OFF (lambda=1.0, identity) — these tests pin exact RAW
    model fair values against the floor. Calibration itself is
    covered by tests/test_optimal_hold.py."""
    cfg = Config()
    cfg.fair_calibration_lambda = 1.0
    return cfg


UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"

STRIKE = 100_000.0
SIGMA = 0.0002
TAU = 600.0


def spot_for_fair_up(p: float) -> float:
    """Invert the model: spot that makes fair_prob_up == p at TAU."""
    # N(z) = p  ->  z = sqrt(2) * erfinv(2p-1); use a rational approx
    # via statistics-free approach: bisection on norm_cdf is exact
    # enough and dependency-free.
    lo, hi = -6.0, 6.0
    for _ in range(80):
        mid = (lo + hi) / 2
        if norm_cdf(mid) < p:
            lo = mid
        else:
            hi = mid
    z = (lo + hi) / 2
    return STRIKE * math.exp(z * SIGMA * math.sqrt(TAU))


def make_window() -> MarketWindow:
    start = datetime.now(timezone.utc) - timedelta(seconds=300)
    return MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.001, min_order_size=5.0, neg_risk=False,
        strike=STRIKE, strike_source="test",
    )


class _Book:
    """Minimal book stub: strategy only reads best_bid/best_ask [0]."""

    def __init__(self, bid=None, ask=None):
        self._bid, self._ask = bid, ask

    def best_bid(self):
        return (self._bid, 500.0) if self._bid is not None else None

    def best_ask(self):
        return (self._ask, 500.0) if self._ask is not None else None


def evaluate(cfg, *, fair_up, up_ask, down_ask):
    """Run one entry evaluation at the given fair_up with both books."""
    strategy = Strategy(cfg, GreedScaler(cfg))
    now = time.time()
    signal = strategy.evaluate(
        now_ts=now, window=make_window(),
        up_book=_Book(ask=up_ask), down_book=_Book(ask=down_ask),
        spot=spot_for_fair_up(fair_up), sigma_per_sec=SIGMA,
        momentum_z=0.0, balance_usdc=1000.0,
    )
    return strategy, signal


# Fixed epoch for the pinned boundary construction. A whole-second
# double, so datetime round-trips are exact and the window's
# seconds_remaining(PINNED_NOW) is exactly TAU on every run.
PINNED_NOW = 1_800_000_000.0


def make_pinned_window() -> MarketWindow:
    start = datetime.fromtimestamp(PINNED_NOW - 300.0, timezone.utc)
    return MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.001, min_order_size=5.0, neg_risk=False,
        strike=STRIKE, strike_source="test",
    )


def evaluate_pinned(cfg, *, fair_up, up_ask, down_ask):
    """Entry evaluation with tau pinned to exactly TAU seconds: the
    fair value Strategy computes is the identical double to
    fair_prob_up(spot_for_fair_up(fair_up), STRIKE, SIGMA, TAU)."""
    strategy = Strategy(cfg, GreedScaler(cfg))
    signal = strategy.evaluate(
        now_ts=PINNED_NOW, window=make_pinned_window(),
        up_book=_Book(ask=up_ask), down_book=_Book(ask=down_ask),
        spot=spot_for_fair_up(fair_up), sigma_per_sec=SIGMA,
        momentum_z=0.0, balance_usdc=1000.0,
    )
    return strategy, signal


class TestConfidenceFloor(unittest.TestCase):
    def test_blocked_at_074_despite_huge_edge(self):
        cfg = make_cfg()  # floor defaults to 0.75
        # fair_up 0.74, ask 0.10 -> 64c edge; complement fair 0.26.
        strategy, signal = evaluate(cfg, fair_up=0.74, up_ask=0.10,
                                    down_ask=0.20)
        self.assertIsNone(signal)
        self.assertIn("confidence floor", strategy.last_skip_reason)
        skip = strategy.last_confidence_skip
        self.assertIsNotNone(skip)
        self.assertEqual(skip["leg"], "UP")
        self.assertAlmostEqual(skip["fair_value"], 0.74, places=2)
        self.assertAlmostEqual(skip["floor"], 0.75)
        self.assertAlmostEqual(skip["ask_price"], 0.10)
        self.assertAlmostEqual(skip["edge_cents"], 64.0, places=0)

    def test_allowed_at_076(self):
        cfg = make_cfg()
        strategy, signal = evaluate(cfg, fair_up=0.76, up_ask=0.40,
                                    down_ask=0.55)
        self.assertIsNotNone(signal)
        self.assertEqual(signal.kind, "BUY")
        self.assertEqual(signal.label, "UP")
        self.assertGreaterEqual(signal.fair, 0.75)
        self.assertIsNone(strategy.last_confidence_skip)

    def test_boundary_exact_floor_passes_just_above_blocks(self):
        # Analytic, pinned construction: spot is derived by inverting
        # the model at tau = TAU exactly, so the fair value the
        # strategy computes is a known double (verified below) and no
        # wall clock enters the fair-value path.
        self.assertEqual(make_pinned_window().seconds_remaining(PINNED_NOW),
                         TAU)
        spot = spot_for_fair_up(0.75)
        fair = fair_prob_up(spot, STRIKE, SIGMA, TAU)
        # The inversion lands on the 0.75 target to ~1e-12.
        self.assertAlmostEqual(fair, 0.75, places=9)

        # p* = floor - 0.01 (default floor 0.75) -> blocked.
        cfg = make_cfg()
        strategy, signal = evaluate_pinned(cfg, fair_up=0.74, up_ask=0.40,
                                           down_ask=0.55)
        self.assertIsNone(signal)
        self.assertIsNotNone(strategy.last_confidence_skip)

        # p* = floor exactly -> passes: >= semantics on the computed
        # double. The floor IS the double the strategy will compute,
        # so this is bit-exact equality, not approximate equality.
        cfg_exact = make_cfg()
        cfg_exact.min_entry_fair_value = fair
        _, signal = evaluate_pinned(cfg_exact, fair_up=0.75, up_ask=0.40,
                                    down_ask=0.55)
        self.assertIsNotNone(signal)
        self.assertEqual(signal.fair, fair)

        # p* = floor + 0.01 -> passes with margin to spare.
        cfg2 = make_cfg()
        _, signal2 = evaluate_pinned(cfg2, fair_up=0.76, up_ask=0.40,
                                     down_ask=0.55)
        self.assertIsNotNone(signal2)
        self.assertGreaterEqual(signal2.fair - cfg2.min_entry_fair_value,
                                0.009)

    def test_boundary_one_ulp_above_floor_blocks(self):
        # Epsilon policy, proven: the floor comparison is strict on
        # the computed double (fair >= floor passes, fair < floor
        # blocks) with NO tolerance band — a floor one float ulp above
        # the computed fair must block. A hidden epsilon would quietly
        # admit sub-floor entries (e.g. 0.7499...); float noise in the
        # fair computation is ~1e-12 here, while sigma-estimation
        # error moves fair by ~1e-2, so tolerance would be an economic
        # change disguised as a numeric one. See README.
        spot = spot_for_fair_up(0.75)
        fair = fair_prob_up(spot, STRIKE, SIGMA, TAU)
        cfg = make_cfg()
        cfg.min_entry_fair_value = math.nextafter(fair, math.inf)
        strategy, signal = evaluate_pinned(cfg, fair_up=0.75, up_ask=0.40,
                                           down_ask=0.55)
        self.assertIsNone(signal)
        self.assertIsNotNone(strategy.last_confidence_skip)

    def test_greed_cannot_lower_the_floor(self):
        cfg = make_cfg()
        # Extreme greed: margin can collapse toward ~0 and Kelly maxes —
        # none of it may admit a sub-floor entry.
        cfg.greed_margin_min_factor = 0.01
        cfg.greed_kelly_max = 1.3
        cfg.min_profit_margin_cents = 2.0
        strategy, signal = evaluate(cfg, fair_up=0.74, up_ask=0.10,
                                    down_ask=0.20)
        self.assertIsNone(signal)
        self.assertIsNotNone(strategy.last_confidence_skip)

    def test_rr_override_cannot_bypass(self):
        cfg = make_cfg()
        cfg.rr_override_enabled = True
        cfg.rr_override_threshold = 0.80
        # fair 0.74 vs ask 0.30 -> expected return 147%: the override
        # WOULD fire on a returned signal. evaluate must return none —
        # the override only ever consumes signals that passed the floor.
        strategy, signal = evaluate(cfg, fair_up=0.74, up_ask=0.30,
                                    down_ask=0.20)
        self.assertIsNone(signal)
        self.assertIsNotNone(strategy.last_confidence_skip)

    def test_floor_knob_is_config_not_hardcoded(self):
        cfg = make_cfg()
        cfg.min_entry_fair_value = 0.70
        _, signal = evaluate(cfg, fair_up=0.72, up_ask=0.40, down_ask=0.50)
        self.assertIsNotNone(signal)
        self.assertEqual(signal.label, "UP")

    def test_down_leg_symmetry(self):
        cfg = make_cfg()
        # fair_down 0.80 (fair_up 0.20), DOWN ask 0.50 -> allowed.
        _, signal = evaluate(cfg, fair_up=0.20, up_ask=0.75, down_ask=0.50)
        self.assertIsNotNone(signal)
        self.assertEqual(signal.label, "DOWN")
        # fair_down 0.74 with a huge DOWN edge -> blocked on DOWN.
        strategy, signal = evaluate(cfg, fair_up=0.26, up_ask=0.70,
                                    down_ask=0.10)
        self.assertIsNone(signal)
        self.assertEqual(strategy.last_confidence_skip["leg"], "DOWN")

    def test_subfloor_leg_does_not_shadow_passing_leg(self):
        cfg = make_cfg()
        # UP fair 0.80 (passes) with a thin 3c edge; DOWN fair 0.20 with
        # a fat 15c edge. Only UP is a candidate; the DOWN edge must
        # NOT produce an entry, and UP's own margin check decides.
        _, signal = evaluate(cfg, fair_up=0.80, up_ask=0.77, down_ask=0.05)
        # UP edge 3c vs effective margin (~2c base scaled) -> BUY UP or
        # a margin skip; either way never a DOWN entry.
        if signal is not None:
            self.assertEqual(signal.label, "UP")


class _StubAdapter:
    LIVE_IMPLEMENTED = False

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        return OrderResult(order_id="stub-1", status="filled",
                           filled_shares=shares, avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return 1000.0


class TestConfidenceSkipEvent(unittest.TestCase):
    def test_skip_event_emitted_once_per_bucket_and_countable(self):
        with tempfile.TemporaryDirectory() as tmp:
            cfg = make_cfg()
            bot = Bot(cfg, adapter=_StubAdapter(), reporter=Reporter(tmp),
                      state_path=os.path.join(tmp, "state.json"))
            bot.window = make_window()
            # Produce a genuine skip record through the strategy.
            strategy, signal = evaluate(cfg, fair_up=0.74, up_ask=0.10,
                                        down_ask=0.20)
            self.assertIsNone(signal)
            bot.strategy = strategy
            bot._emit_confidence_skip()
            bot._emit_confidence_skip()  # same bucket -> deduped
            with open(os.path.join(tmp, "events.jsonl"),
                      encoding="utf-8") as fh:
                events = [json.loads(x) for x in fh if x.strip()]
            skips = [e for e in events
                     if e["event"] == "entry_skip_confidence"]
            self.assertEqual(len(skips), 1)
            ev = skips[0]
            self.assertEqual(ev["slug"], "btc-updown-15m-test")
            self.assertEqual(ev["leg"], "UP")
            self.assertAlmostEqual(ev["fair_value"], 0.74, places=2)
            self.assertAlmostEqual(ev["floor"], 0.75)
            self.assertAlmostEqual(ev["ask_price"], 0.10)
            self.assertAlmostEqual(ev["edge_cents"], 64.0, places=0)
            # A different leg in the same bucket is a different key.
            strategy.last_confidence_skip = {
                "slug": "btc-updown-15m-test", "leg": "DOWN",
                "fair_value": 0.74, "floor": 0.75, "ask_price": 0.10,
                "edge_cents": 64.0}
            bot._emit_confidence_skip()
            with open(os.path.join(tmp, "events.jsonl"),
                      encoding="utf-8") as fh:
                events = [json.loads(x) for x in fh if x.strip()]
            skips = [e for e in events
                     if e["event"] == "entry_skip_confidence"]
            self.assertEqual(len(skips), 2)


if __name__ == "__main__":
    unittest.main()
