"""
strategy.py — Fair-value model, Kelly sizing, and the scalping logic.

FAIR-VALUE MODEL
----------------
The market pays 1.0 on "Up" if BTC ends the 15-minute window at or above
the strike K (the "price to beat": Chainlink BTC/USD at window start).
Model spot S as a driftless geometric Brownian motion over the remaining
tau seconds:

    ln S_T ~ Normal( ln S - 0.5 * sigma^2 * tau ,  sigma^2 * tau )

    P(S_T >= K) = N( z ),   z = ln(S / K) / (sigma * sqrt(tau))

where sigma is the per-sqrt-second volatility from the spot feed's
rolling realized-vol estimator, and N() is the standard normal CDF.

Notes on the math:
  * The -0.5*sigma^2*tau drift-adjustment term is dropped from the
    numerator: over tau <= 900 s with sigma ~ 1e-4, sigma^2*tau ~ 1e-5,
    i.e. ~0.001% of price — three orders of magnitude below the edges we
    trade (see README). The spec formula z = ln(S/K)/(sigma*sqrt(tau))
    is used verbatim.
  * As tau -> 0, P collapses to a step function at S = K — correct: with
    no time left, spot IS the outcome (modulo the venue's TWAP smoothing).
  * Settlement on the real venues uses a Chainlink TWAP around the window
    endpoints rather than a single spot print; TWAP smoothing slightly
    narrows the effective distribution near the strike. We ignore that
    refinement and demand a minimum edge partly to compensate.

POSITION SIZING — MODIFIED KELLY (aggressive, per the operator)
--------------------------------------------------------
For a binary token bought at price a that pays 1.0 with model probability
p (q = 1 - p), the net odds are b = (1 - a) / a and the Kelly fraction of
bankroll is

    f* = (p*b - q) / b  =  (p - a) / (1 - a)

The operator explicitly wants it aggressive: the bot multiplies f* by
KELLY_MULTIPLIER (default 1.1 — "10% more than the math says"), and the
greed scaler (greed.py) can move that multiplier within [1.0, 1.3].
Hard caps always win: the order never exceeds MAX_POSITION_SIZE_USDC and
never exceeds the available balance; if f* <= 0 there is no edge and no
trade. Kelly > 1 (possible when a is small) is clamped to 1.0 of balance
before caps — the bot never levers up beyond its cash.

Worked example: p = 0.60, a = 0.50 -> f* = 0.10/0.50 = 0.20; x1.1 -> 0.22
of balance, then capped by MAX_POSITION_SIZE_USDC.

CONFIDENCE FLOOR (the operator, 2026-10-17)
------------------------------------
Entries are gated on model confidence, not just edge: a leg is only an
entry candidate when its fair value is at least MIN_ENTRY_FAIR_VALUE
(default 0.75). The filter runs BEFORE the best-candidate pick, the
greed scaler, and sizing — so no edge magnitude, Kelly fraction, greed
state, or the bot-level risk-reward override (which only ever sees
signals this module returns) can admit a sub-floor entry, and the greed
scaler has no path to lower the floor. When every candidate leg is
below the floor, evaluate() returns None, sets last_skip_reason, and
records the blocked best-edge candidate in last_confidence_skip so the
bot can emit a countable entry_skip_confidence event. Exits (stop-loss,
take-profit, force-close) are evaluated before, and are unaffected by,
the floor.

EARLY TAKE-PROFIT (the operator, 2026-10-17)
-------------------------------------
An additional exit path alongside the fair-value take-profit: once a
position's return over its entry basis (bid / entry_price - 1, where
entry_price is the venue-adopted basis for live positions) reaches
TAKE_PROFIT_MIN_RETURN (default 0.25), the position is ELIGIBLE to bank
early — and the exit (reason take_profit_early) fires only when the
remaining edge (fair value - bid) has also fallen below the greed
scaler's current effective margin, i.e. the model no longer sees a
strong reason to hold. Fat remaining edge -> keep holding. The exit
signal carries the return and remaining edge for the exit event and
the post-mortem record.

EXIT REDESIGN — HOLD-UNLESS-THESIS-BREAKS (the operator-approved, 2026-10-17)
----------------------------------------------------------------------
Post-mortem evidence: at >= 0.75-confidence entries the exits above
systematically UNDERPERFORMED holding to settlement — take-profits
banked winners that went on to pay 1.0 (one window: +$240.00 held vs
+$10.00 realized), some "take-profits" even realized losses on noise
dips, and stop-losses whipsawed out on one-tick fair dips that
reversed within seconds. The redesign, evaluated in this order:

  1. stop_loss (PERSISTED): the legacy condition (fair <= entry -
     STOP_LOSS_CENTS) must hold CONTINUOUSLY for
     EXIT_PERSISTENCE_SECONDS before it fires.
  2. thesis_break (PERSISTED, new): fair < THESIS_BREAK_FAIR (0.50)
     sustained for EXIT_PERSISTENCE_SECONDS — the held side is now
     more likely wrong than right, the thesis is broken. In the final
     LATE_WINDOW_SECONDS (90) the threshold tightens to
     THESIS_BREAK_FAIR_LATE (0.35): the exit bar rises as settlement
     nears (the settlement TWAP is mostly printed by then).
  3. Full-value capture: bid >= FULL_VALUE_CAPTURE_BID (0.97) sells
     regardless of confidence state (reason take_profit) — the
     remaining <= 3c of upside is convergence, not impatience.
  4. Fair-value take-profit and 5. early take-profit: DISABLED while
     the held leg's fair >= MIN_ENTRY_FAIR_VALUE (the position rides
     toward settlement — convergence is the trade). When fair has
     decayed below the floor they behave as before, with one guard:
     a profit exit may only fire when the exit's NET proceeds per
     share (bid minus the formula fee) exceed the entry price — a
     profit exit never realizes a loss.
  6. force-close in the final FORCE_CLOSE_SECONDS — unchanged.

Persistence is tracked per open position (keyed by token + opened
timestamp): a condition's clock starts when it first holds at an
evaluation and resets the moment it stops holding, the position
changes, or the position closes (a new position is a new key, so a
window roll resets it too). Pass/fail metric for the redesign: the
post-mortem held-vs-realized delta should center at >= 0 (see README).

OPTIMAL HOLD + FAIR-VALUE RECALIBRATION (2026-10-20, QUANT_NOTES
Entry #4 — supersedes the exit redesign's ACTIVE rule set)
----------------------------------------------------------------------
Two changes on post-mortem evidence:

  * Exits: hold-to-settlement is now the default. thesis_break is
    DISABLED (THESIS_BREAK_ENABLED=false): its cumulative
    held-vs-realized delta reached ~ -$759, including -$300 and
    -$350 whipsaws within 24h on positions that settled in-the-money.
    Both take-profits (fair-value and early) are DISABLED
    (TAKE_PROFIT_ENABLED=false): they consistently leaked vs holding.
    The full-value capture (bid >= 0.97, ~$3-6/window cost) and the
    persisted stop-loss (the only protective rule with net-positive
    all-time saves) REMAIN. Remaining evaluation order:
    stop_loss (persisted) -> capture -> force-close. The disabled
    code paths stay in _evaluate_exit behind their switches for
    possible re-enable; while disabled they cannot fire.
  * Calibration: the raw model is systematically overconfident
    (pooled post-mortems n=187: predicted 0.830 vs realized 0.791;
    0.75-0.80 band 0.766 vs 0.700). fair_prob_up's output is shrunk
    toward 0.5 — fair = 0.5 + LAMBDA * (fair_raw - 0.5),
    LAMBDA = FAIR_CALIBRATION_LAMBDA (fitted 0.88) — at the single
    point where evaluate() produces fair values, so the entry edge,
    confidence floor, Kelly sizing, greed scaler and exit logic all
    consume the calibrated value. MIN_ENTRY_FAIR_VALUE (0.75) now
    applies to the calibrated fair. Entry signals carry fair_raw
    alongside fair so calibration can be tracked pre/post change.

ENTRY DISCIPLINE (2026-10-18; enforced at the gateway/bot layer,
not here — see gateway.py invariants vii-ix and README "Entry
discipline")
----------------------------------------------------------------------
Entries produced here are additionally refused downstream when:
(a) the leg was exited by the full-value capture earlier in the
window (capture signals carry exit_is_capture=True, the marker the
fill path uses to close the leg), (b) the leg was exited by a
stop-loss / thesis-break earlier in the window, or (c) fewer than
LATE_ENTRY_CUTOFF_SECONDS (90) remain — widening this module's
NO_TRADE_FINAL_SECONDS (60) guard at the choke point, where the
refusals are countable in reports.
"""

from __future__ import annotations

import logging
import math
from dataclasses import dataclass
from typing import Optional

from book import OrderBook
from calibration import (CalibrationArtifact, Debouncer, HammingSmoother,
                         load_artifact)
from config import Config
from discovery import MarketWindow
from greed import GreedScaler, GreedState

log = logging.getLogger("strategy")

WINDOW_SECONDS = 900.0


# ---------------------------------------------------------------------------
# Fair value
# ---------------------------------------------------------------------------

def norm_cdf(x: float) -> float:
    return 0.5 * (1.0 + math.erf(x / math.sqrt(2.0)))


def fair_prob_up(spot: float, strike: float, sigma_per_sec: float, tau_seconds: float) -> float:
    """P(Up) under the lognormal diffusion described in the module docstring."""
    if spot <= 0 or strike <= 0:
        return 0.5
    if tau_seconds <= 0:
        # No time left: the outcome is decided by where spot sits vs strike.
        return 1.0 if spot >= strike else 0.0
    if sigma_per_sec <= 0:
        return 1.0 if spot >= strike else 0.0
    z = math.log(spot / strike) / (sigma_per_sec * math.sqrt(tau_seconds))
    return norm_cdf(z)


def calibrate_fair(p: float, lam: float) -> float:
    """Shrink a raw model probability toward 0.5: 0.5 + lam*(p - 0.5).

    The recalibration fitted 2026-10-20 (QUANT_NOTES Entry #4) for the
    model's systematic overconfidence. Properties: identity at
    p = 0.5 for any lam; identity everywhere at lam = 1; monotone
    non-decreasing in p (strictly for lam > 0); maps (0, 1) into
    (0, 1) for lam in [0, 1]; symmetric — calibrate(1 - p) ==
    1 - calibrate(p), so the DOWN leg's fair (1 - fair_up) stays the
    exact complement of the UP leg's. Inputs are clamped defensively
    so a stray p outside [0, 1] or lam outside [0, 1] cannot produce
    an out-of-range probability."""
    p = min(1.0, max(0.0, p))
    lam = min(1.0, max(0.0, lam))
    return 0.5 + lam * (p - 0.5)


# ---------------------------------------------------------------------------
# Kelly sizing
# ---------------------------------------------------------------------------

def fee_per_share(price: float, cfg: Config) -> float:
    """Formula fee per share at `price` (the venue/execution model:
    coeff * p * (1 - p)). Zero unless FEE_TAKER_COEFF is configured.
    Used by the exit redesign's profit-exit guard: net proceeds per
    share = bid - fee_per_share(bid)."""
    if price <= 0.0 or price >= 1.0:
        return 0.0
    return cfg.fee_taker_coeff * price * (1.0 - price)


def kelly_fraction(p: float, price: float) -> float:
    """Standard Kelly fraction for a binary bought at `price`, model prob `p`.
    f* = (p - price) / (1 - price).  <= 0 means no edge."""
    if price <= 0.0 or price >= 1.0:
        return 0.0
    f = (p - price) / (1.0 - price)
    return max(0.0, min(1.0, f))


@dataclass
class SizeDecision:
    trade: bool
    usdc: float = 0.0
    shares: float = 0.0
    raw_kelly: float = 0.0
    adjusted_kelly: float = 0.0
    kelly_multiplier: float = 1.0
    reason: str = ""


def compute_order_size(
    *,
    p: float,
    price: float,
    balance_usdc: float,
    kelly_multiplier: float,
    cfg: Config,
    bankroll_cap_pct: float | None = None,
) -> SizeDecision:
    """Modified-Kelly position size with hard caps. Pure function.

    `p` is whatever probability the caller has decided is decision-grade
    (the lambda fair on the legacy path; p_final on the calibration
    pipeline path — callers must never pass the raw model probability).
    bankroll_cap_pct, when given, adds a hard per-trade cap as a
    fraction of bankroll ON TOP of MAX_POSITION_SIZE_USDC."""
    raw = kelly_fraction(p, price)
    if raw <= 0:
        return SizeDecision(False, raw_kelly=raw, kelly_multiplier=kelly_multiplier,
                            reason="no edge: Kelly fraction <= 0")
    adjusted = min(raw * kelly_multiplier, 1.0)
    caps = [adjusted * balance_usdc, cfg.max_position_size_usdc, balance_usdc]
    if bankroll_cap_pct is not None:
        caps.append(max(0.0, bankroll_cap_pct) * balance_usdc)
    usdc = min(caps)
    shares = math.floor((usdc / price) * 100) / 100.0  # 2dp share precision
    if shares < cfg.min_order_shares:
        return SizeDecision(
            False, raw_kelly=raw, adjusted_kelly=adjusted,
            kelly_multiplier=kelly_multiplier,
            reason=f"size {shares:.2f} sh < venue minimum {cfg.min_order_shares:.0f} sh",
        )
    return SizeDecision(
        True, usdc=shares * price, shares=shares, raw_kelly=raw,
        adjusted_kelly=adjusted, kelly_multiplier=kelly_multiplier,
        reason="ok",
    )


# ---------------------------------------------------------------------------
# Strategy
# ---------------------------------------------------------------------------

@dataclass
class Position:
    token_id: str
    label: str            # "UP" | "DOWN"
    shares: float
    entry_price: float    # VWAP of fills
    entry_spot: float
    opened_ts: float


@dataclass
class Signal:
    kind: str             # "BUY" | "SELL"
    label: str
    token_id: str
    limit_price: float
    shares: float
    usdc: float
    fair: float
    edge_cents: float
    reason: str
    # Entry signals only: the model's RAW (pre-calibration) fair
    # value for the leg; `fair` above is the calibrated value every
    # consumer (floor, edge, Kelly, greed, exits) actually used.
    # Recorded on the entry event and the post-mortem entry context
    # so calibration can be tracked pre/post the 2026-10-20 fix.
    fair_raw: Optional[float] = None
    # Entry signals only, calibration pipeline (2026-11-17): the
    # isotonic/Platt-calibrated probability for the leg, the final
    # shrunk probability p_final that edge/Kelly actually consumed,
    # the shrinkage weight used, and the probability band gate record
    # {lo, hi, n, realized_edge, enabled}. All None when the pipeline
    # is off. Logged on every entry post-mortem (bot._note_entry_fill)
    # so raw vs calibrated vs final can be tracked per signal.
    fair_calibrated: Optional[float] = None
    fair_final: Optional[float] = None
    shrinkage_w: Optional[float] = None
    prob_band: Optional[dict] = None
    greed: Optional[GreedState] = None
    size: Optional[SizeDecision] = None
    # Entry signals only: the best ask at signal time, so execution can
    # measure entry slippage (fill VWAP vs this ask) for post-mortems.
    ask_price: Optional[float] = None
    # Entry signals only: the risk-reward override evaluation for this
    # entry (see bot._rr_override_check), attached by the bot and
    # recorded on the entry event.
    rr_override: Optional[dict] = None
    # Entry signals only: the latency assessment for this entry (see
    # bot._latency_assessment): expected execution delay from rolling
    # RTT p95, adverse token-price drift over that delay, and the
    # latency-adjusted expected return the entry gate and the RR
    # override key off. None when no assessment was made.
    latency: Optional[dict] = None
    # Exit signals only (take_profit_early): the position's return at
    # exit (bid / entry_price - 1) and the remaining edge in cents
    # (fair - bid) that justified banking early. Carried onto the exit
    # event and the post-mortem record for meta-cognition.
    exit_return: Optional[float] = None
    exit_remaining_edge_cents: Optional[float] = None
    # Exit signals only (exit redesign): WHICH rule fired and the
    # inputs it fired on — canonical rule name (same vocabulary as
    # bot._classify_exit_reason), the fair value at exit, the
    # persistence seconds accumulated (persisted rules only), the
    # threshold the rule compared against, and the bid / entry prices.
    # All carried onto the exit event and the post-mortem exit context.
    exit_rule: Optional[str] = None
    exit_persistence_seconds: Optional[float] = None
    exit_threshold: Optional[float] = None
    exit_bid_price: Optional[float] = None
    # Exit signals only: True when the exit is the FULL-VALUE CAPTURE
    # (rule 3 below — bid >= FULL_VALUE_CAPTURE_BID). The capture
    # shares exit_rule "take_profit" with the fair-value take-profit,
    # so this flag is the unambiguous marker bot.py uses to close the
    # leg to re-entry for the rest of the window (entry discipline,
    # gateway invariant vii).
    exit_is_capture: bool = False
    # Entry signals only (Phase 2, 2026-10-20): the fee-aware cost
    # breakdown that gated this entry {entry_fee_cents,
    # exit_fee_cents, slippage_buffer_cents, cost_floor_cents,
    # required_margin_cents} — recorded on the entry event and the
    # post-mortem so sub-cost filtering is auditable.
    cost_breakdown: Optional[dict] = None
    # Entry signals only: how the entry is being executed —
    # "maker" (resting at the bid), "taker", or "taker_after_maker"
    # (the maker attempt rested unfilled; this fresh signal crosses).
    # Set by bot.py's execution layer, not the strategy.
    execution_style: Optional[str] = None
    # Entry signals only: depth-cap record when DEPTH-AWARE SIZING
    # resized the order {depth_shares, band_cents, capped}.
    depth_cap: Optional[dict] = None
    # C1 stale-quote module (c1.py, Study 20261208-c1-shadow):
    # marks a signal as C1-originated so bot.py's execution layer
    # treats it as a plain taker lift (no maker-first repricing,
    # no RR-override re-sizing). time_in_force, when set, is
    # threaded through place_kwargs to the adapter ("IOC" on the
    # US venue = TIME_IN_FORCE_IMMEDIATE_OR_CANCEL).
    c1: bool = False
    time_in_force: Optional[str] = None


def _round_to_tick(price: float, tick: float, mode: str) -> float:
    if tick <= 0:
        return round(price, 3)
    units = price / tick
    units = math.ceil(units) if mode == "up" else math.floor(units)
    return round(units * tick, 6)


class Strategy:
    """Single-position scalper: at most one open position at a time."""

    def __init__(self, cfg: Config, scaler: GreedScaler):
        self.cfg = cfg
        self.scaler = scaler
        self.position: Optional[Position] = None
        self.last_skip_reason: str = ""
        # Set by evaluate() when an entry was blocked SOLELY by the
        # confidence floor: {slug, leg, fair_value, floor, ask_price,
        # edge_cents} for the best-edge blocked candidate. Cleared at
        # the start of every evaluate() call; bot.py turns it into an
        # entry_skip_confidence event (deduped per window/leg/30s).
        self.last_confidence_skip: Optional[dict] = None
        # Phase 2 (2026-10-20): set by evaluate() when an entry was
        # blocked SOLELY by the fee-aware cost floor (its edge
        # cleared the greed margin but not the modeled round-trip
        # cost): {slug, leg, edge_cents, greed_margin_cents,
        # cost_floor_cents, entry_fee_cents, exit_fee_cents,
        # slippage_buffer_cents}. bot.py turns it into a countable
        # entry_skip_cost event (same dedupe as confidence skips).
        self.last_cost_skip: Optional[dict] = None
        # Calibration pipeline (2026-11-17): the fitted artifact is
        # loaded ONCE at construction when the pipeline is enabled.
        # A missing/unparseable artifact disables the pipeline (legacy
        # path) rather than crashing the signal loop — the load
        # failure is visible via `calibration_artifact is None` while
        # cfg.calibration_pipeline_enabled is True.
        self.calibration_artifact: Optional[CalibrationArtifact] = None
        if cfg.calibration_pipeline_enabled:
            self.calibration_artifact = load_artifact(
                cfg.calibration_artifact_path)
        # Set by evaluate() when an entry was blocked SOLELY by a
        # disabled probability band or by the pipeline's minimum
        # final-edge threshold: countable skip records, same pattern
        # as last_confidence_skip / last_cost_skip.
        self.last_band_skip: Optional[dict] = None
        self.last_calibration_skip: Optional[dict] = None
        # Hamming smoothing state (per (slug, leg)) for p_final, only
        # advanced when CALIBRATION_SMOOTHING_ENABLED.
        self._smoothers: dict[tuple, HammingSmoother] = {}
        self._debouncers: dict[tuple, Debouncer] = {}
        # The slippage buffer (cents) currently feeding the cost
        # floor — the bot refreshes it every tick from its rolling
        # adverse-slippage telemetry; defaults to the config value.
        self.slippage_buffer_cents: float = cfg.slippage_buffer_cents
        # Exit-redesign persistence trackers (see _update_persistence):
        # per-condition "condition has held since" timestamps, keyed to
        # the open position's identity (token_id, opened_ts). A new
        # position (including after a window roll) is a new key, which
        # resets both clocks; apply_*_fill also resets explicitly.
        self._persist_key: Optional[tuple] = None
        self._persist_since: dict[str, Optional[float]] = {
            "stop_loss": None, "thesis_break": None,
        }

    # -- position bookkeeping (called by bot.py as fills arrive) --------------
    def _reset_exit_persistence(self) -> None:
        self._persist_key = None
        self._persist_since = {"stop_loss": None, "thesis_break": None}

    def _update_persistence(self, key: tuple, now_ts: float,
                            conditions: dict) -> dict:
        """Advance the exit-persistence clocks for the current position.

        For each named condition: if it holds at this evaluation and
        its clock is not running, start it at now_ts; if it does not
        hold, clear it. Returns {name: continuous seconds the
        condition has held} (0.0 when not holding). A position-key
        change resets every clock first. Note the clocks measure the
        span between the first and current HOLDING evaluations —
        evaluations skipped entirely (no book/bid) neither advance
        nor break a condition."""
        if self._persist_key != key:
            self._persist_key = key
            self._persist_since = {name: None for name in conditions}
        out: dict[str, float] = {}
        for name, active in conditions.items():
            if active:
                if self._persist_since.get(name) is None:
                    self._persist_since[name] = now_ts
                out[name] = max(0.0, now_ts - self._persist_since[name])
            else:
                self._persist_since[name] = None
                out[name] = 0.0
        return out

    def apply_buy_fill(self, token_id: str, label: str, shares: float,
                       avg_price: float, spot: float, ts: float) -> None:
        if self.position is None:
            self._reset_exit_persistence()
            self.position = Position(token_id, label, shares, avg_price, spot, ts)
        else:
            total = self.position.shares + shares
            self.position.entry_price = (
                self.position.entry_price * self.position.shares + avg_price * shares
            ) / total
            self.position.shares = total

    def apply_sell_fill(self, shares: float) -> bool:
        """Returns True when the position is fully closed."""
        if self.position is None:
            return True
        self.position.shares -= shares
        if self.position.shares <= 1e-9:
            self.position = None
            self._reset_exit_persistence()
            return True
        return False

    # -- main evaluation ---------------------------------------------------------
    @staticmethod
    def _aligned_momentum(momentum_z: float, label: str) -> float:
        """Squash the raw momentum z-score to [-1, 1] and align it to a side:
        UP wants positive drift, DOWN wants negative drift."""
        base = max(-1.0, min(1.0, momentum_z / 2.0))
        return base if label == "UP" else -base

    def evaluate(
        self,
        *,
        now_ts: float,
        window: MarketWindow,
        up_book: Optional[OrderBook],
        down_book: Optional[OrderBook],
        spot: float,
        sigma_per_sec: float,
        momentum_z: float,
        balance_usdc: float,
    ) -> Optional[Signal]:
        self.last_confidence_skip = None
        self.last_cost_skip = None
        self.last_band_skip = None
        self.last_calibration_skip = None
        if window.strike is None:
            self.last_skip_reason = "no strike yet"
            return None
        tau = max(0.0, window.seconds_remaining(now_ts))
        tau_fraction = tau / WINDOW_SECONDS
        # THE calibration point (2026-10-20): the raw model fair is
        # shrunk toward 0.5 exactly here, where fair values are
        # produced, so entries AND exits (which receive `fairs`) all
        # consume the calibrated value. calibrate_fair is symmetric,
        # so the DOWN leg remains the exact complement.
        fair_up_raw = fair_prob_up(spot, window.strike, sigma_per_sec, tau)
        fair_up = calibrate_fair(fair_up_raw, self.cfg.fair_calibration_lambda)
        fairs_raw = {"UP": fair_up_raw, "DOWN": 1.0 - fair_up_raw}
        fairs = {"UP": fair_up, "DOWN": 1.0 - fair_up}
        books = {"UP": up_book, "DOWN": down_book}

        # ---------------- exits (evaluated before entries) ----------------
        if self.position is not None:
            return self._evaluate_exit(
                now_ts=now_ts, tau=tau, fairs=fairs, books=books,
                momentum_z=momentum_z, sigma_per_sec=sigma_per_sec,
                tick_size=window.tick_size,
            )

        # ---------------- entries ----------------
        # HARD GUARD: never open in the final NO_TRADE_FINAL_SECONDS.
        if tau <= self.cfg.no_trade_final_seconds:
            self.last_skip_reason = f"inside final {self.cfg.no_trade_final_seconds:.0f}s guard"
            return None

        # Gather candidates across BOTH legs (Up and its complement).
        # CALIBRATION PIPELINE (2026-11-17): when an artifact is loaded,
        # the candidate's probability is p_final — the RAW model prob
        # mapped through the fitted calibrator, then shrunk toward the
        # ask — and the confidence floor applies to the CALIBRATED
        # probability. Edge, greed, and Kelly downstream consume ONLY
        # p_final / p_calibrated; the raw probability never sizes a
        # trade on this path. With the pipeline off, tuples carry the
        # legacy lambda fair exactly as before.
        art = self.calibration_artifact
        w_used: Optional[float] = None
        if art is not None:
            w_used = (self.cfg.market_shrinkage_w
                      if self.cfg.market_shrinkage_w >= 0.0
                      else art.shrinkage_w)
        candidates: list[tuple] = []
        # (edge, label, ask_price, floor_prob, fair_raw, p_cal, p_final)
        for label in ("UP", "DOWN"):
            book = books[label]
            if book is None:
                continue
            ask = book.best_ask()
            if ask is None:
                continue
            if art is not None:
                p_cal = art.calibrate(fairs_raw[label])
                p_final = art.final(fairs_raw[label], ask[0], w_used)
                candidates.append(
                    (p_final - ask[0], label, ask[0], p_cal,
                     fairs_raw[label], p_cal, p_final))
            else:
                candidates.append(
                    (fairs[label] - ask[0], label, ask[0], fairs[label],
                     fairs_raw[label], None, None))
        if not candidates:
            self.last_skip_reason = "no asks on either leg"
            return None

        # CONFIDENCE FLOOR (hard, pre-greed — see module docstring):
        # only legs whose fair value clears MIN_ENTRY_FAIR_VALUE are
        # entry candidates at all. If none clear it, the entry is
        # blocked regardless of edge; record the best-edge blocked
        # candidate so the bot can log a countable skip event.
        #
        # EPSILON POLICY: the comparison is deliberately strict on the
        # computed double — fair < floor blocks, fair >= floor passes,
        # NO tolerance band. Float noise in the fair computation is
        # ~1e-12, while sigma-estimation error moves fair by ~1e-2
        # (see README "Confidence floor"), so an epsilon would be an
        # economic change (quietly admitting 0.749x entries) disguised
        # as a numeric one. Behavior at bit-exact equality, and one
        # ulp above, is proven in tests/test_confidence_floor.py.
        floor = self.cfg.min_entry_fair_value
        passing = [c for c in candidates if c[3] >= floor]
        if not passing:
            edge, label, ask_price, fair, fair_raw, _pc, _pf = max(candidates)
            self.last_confidence_skip = {
                "slug": window.slug, "leg": label,
                "fair_value": round(fairs[label], 4),
                "fair_value_raw": round(fair_raw, 4), "floor": floor,
                "ask_price": ask_price, "edge_cents": round(edge * 100.0, 2),
            }
            self.last_skip_reason = (
                f"confidence floor: fair {fairs[label]:.3f} < floor "
                f"{floor:.2f} ({label})"
            )
            return None

        # Best candidate among the legs that clear the floor.
        edge, label, ask_price, _floor_p, fair_raw, p_cal, p_final = max(passing)
        edge_cents = edge * 100.0

        # CALIBRATION PIPELINE GATES (2026-11-17; pipeline path only):
        # band gate, minimum final edge, then optional Hamming
        # smoothing + debounce over p_final. The greed scaler and the
        # fee-aware margin below then run on the FINAL edge, so every
        # confidence-scaled quantity derives from calibrated edge,
        # never raw model confidence.
        if art is not None:
            band = art.band_for(p_cal)
            if band is not None and not band.enabled:
                self.last_band_skip = {
                    "slug": window.slug, "leg": label,
                    "p_calibrated": round(p_cal, 4),
                    "band": [band.lo, band.hi], "band_n": band.n,
                    "band_realized_edge": band.realized_edge,
                }
                self.last_skip_reason = (
                    f"band gate: calibrated prob {p_cal:.3f} in disabled "
                    f"band {band.lo:.2f}-{band.hi:.2f} "
                    f"(OOS edge {band.realized_edge}, n={band.n})"
                )
                return None
            if edge_cents < self.cfg.calibration_min_edge_cents:
                self.last_calibration_skip = {
                    "slug": window.slug, "leg": label,
                    "p_calibrated": round(p_cal, 4),
                    "p_final": round(p_final, 4),
                    "edge_cents": round(edge_cents, 2),
                    "min_edge_cents": self.cfg.calibration_min_edge_cents,
                }
                self.last_skip_reason = (
                    f"calibration min edge: final edge {edge_cents:.2f}c "
                    f"< {self.cfg.calibration_min_edge_cents:.2f}c"
                )
                return None
            if self.cfg.calibration_smoothing_enabled:
                key = (window.slug, label)
                sm = self._smoothers.setdefault(
                    key, HammingSmoother(self.cfg.smoothing_window_evals))
                db = self._debouncers.setdefault(
                    key, Debouncer(self.cfg.smoothing_debounce_evals))
                p_final = sm.push(p_final)
                edge_cents = (p_final - ask_price) * 100.0
                if not db.push(
                        edge_cents >= self.cfg.calibration_min_edge_cents):
                    self.last_skip_reason = (
                        "smoothing debounce: final edge has not held "
                        f"for {self.cfg.smoothing_debounce_evals} evals"
                    )
                    return None

        greed = self.scaler.compute(
            edge_cents=edge_cents,
            tau_fraction=tau_fraction,
            momentum=self._aligned_momentum(momentum_z, label),
            sigma_per_sec=sigma_per_sec,
            base_margin_cents=self.cfg.min_profit_margin_cents,
        )

        # FEE-AWARE MARGIN (Phase 2, 2026-10-20): the edge must also
        # clear the modeled ROUND-TRIP COST of the trade — taker fee
        # at entry (on the ask), taker fee at the expected exit (on
        # fair), both fee/share = US_FEE_COEFFICIENT * p * (1 - p) —
        # plus the slippage buffer from the bot's rolling adverse-
        # slippage telemetry. The greed scaler keeps operating ABOVE
        # this floor: required = max(greed margin, cost floor). The
        # flat 2.0c base margin alone was under the true cost at
        # mid-range prices (at p=0.50 the two fees alone are ~3.5c).
        cost_breakdown: Optional[dict] = None
        required_margin_cents = greed.effective_margin_cents
        if self.cfg.fee_aware_margin_enabled:
            coeff = self.cfg.us_fee_coefficient
            entry_fee_cents = coeff * ask_price * (1.0 - ask_price) * 100.0
            exit_fee_cents = (coeff * fairs[label]
                              * (1.0 - fairs[label]) * 100.0)
            cost_floor_cents = (entry_fee_cents + exit_fee_cents
                                + self.slippage_buffer_cents)
            cost_breakdown = {
                "entry_fee_cents": round(entry_fee_cents, 3),
                "exit_fee_cents": round(exit_fee_cents, 3),
                "slippage_buffer_cents": round(
                    self.slippage_buffer_cents, 3),
                "cost_floor_cents": round(cost_floor_cents, 3),
                "greed_margin_cents": round(
                    greed.effective_margin_cents, 3),
                "required_margin_cents": round(
                    max(greed.effective_margin_cents, cost_floor_cents), 3),
            }
            required_margin_cents = max(required_margin_cents,
                                        cost_floor_cents)

        if edge_cents < required_margin_cents:
            if (cost_breakdown is not None
                    and edge_cents >= greed.effective_margin_cents):
                # Blocked SOLELY by the cost floor — countable.
                self.last_cost_skip = {
                    "slug": window.slug, "leg": label,
                    "edge_cents": round(edge_cents, 2),
                    **cost_breakdown,
                }
                self.last_skip_reason = (
                    f"edge {edge_cents:.2f}c < fee-aware cost floor "
                    f"{cost_breakdown['cost_floor_cents']:.2f}c "
                    f"(fees {cost_breakdown['entry_fee_cents']:.2f}c + "
                    f"{cost_breakdown['exit_fee_cents']:.2f}c + buffer "
                    f"{cost_breakdown['slippage_buffer_cents']:.2f}c)"
                )
            else:
                self.last_skip_reason = (
                    f"edge {edge_cents:.2f}c < effective margin "
                    f"{greed.effective_margin_cents:.2f}c"
                )
            return None

        if art is not None:
            # Pipeline sizing: fractional Kelly on p_final ONLY, plus
            # the per-trade bankroll-% cap. MAX_POSITION_SIZE_USDC and
            # the balance cap still bind inside compute_order_size.
            size = compute_order_size(
                p=p_final, price=ask_price, balance_usdc=balance_usdc,
                kelly_multiplier=self.cfg.kelly_fraction_final, cfg=self.cfg,
                bankroll_cap_pct=self.cfg.per_trade_bankroll_cap_pct,
            )
        else:
            size = compute_order_size(
                p=fairs[label], price=ask_price, balance_usdc=balance_usdc,
                kelly_multiplier=greed.kelly_multiplier, cfg=self.cfg,
            )
        if not size.trade:
            self.last_skip_reason = size.reason
            return None

        # DEPTH-AWARE SIZING (Phase 2, 2026-10-20): never signal
        # more shares than the visible ask depth can fill within
        # DEPTH_BAND_CENTS of the best ask — walking a thin book
        # further than the band is slippage the model didn't price.
        shares = size.shares
        usdc = size.usdc
        depth_cap: Optional[dict] = None
        book_asks = getattr(books[label], "asks", None)
        if self.cfg.depth_cap_enabled and book_asks is not None:
            band = self.cfg.depth_band_cents / 100.0
            # Books that don't expose levels (test stubs) have no
            # measurable depth — the cap simply doesn't bind there.
            depth = sum(s for p, s in book_asks.items()
                        if p <= ask_price + band + 1e-9)
            depth_cap = {"depth_shares": round(depth, 2),
                         "band_cents": self.cfg.depth_band_cents,
                         "capped": False}
            if depth < shares:
                if depth < self.cfg.min_order_shares:
                    self.last_skip_reason = (
                        f"ask depth {depth:.2f} sh within "
                        f"{self.cfg.depth_band_cents:.0f}c of ask < "
                        f"minimum order {self.cfg.min_order_shares:.0f} sh"
                    )
                    return None
                shares = math.floor(depth * 100.0) / 100.0
                usdc = shares * ask_price
                depth_cap["capped"] = True

        # Limit price: best ask + MAX_SLIPPAGE (hard cap), rounded up to tick.
        limit_price = _round_to_tick(
            ask_price + self.cfg.max_slippage, window.tick_size, "up"
        )
        limit_price = min(limit_price, 0.999)
        return Signal(
            kind="BUY", label=label, token_id=window.token_for(label),
            limit_price=limit_price, shares=shares, usdc=usdc,
            fair=fairs[label], fair_raw=fair_raw, edge_cents=edge_cents,
            reason=(f"ask {ask_price:.3f} < fair {fairs[label]:.3f} "
                    f"(raw {fair_raw:.3f}) by {edge_cents:.1f}c"),
            greed=greed, size=size, ask_price=ask_price,
            cost_breakdown=cost_breakdown, depth_cap=depth_cap,
            fair_calibrated=p_cal, fair_final=p_final,
            shrinkage_w=w_used,
            prob_band=(None if art is None or art.band_for(p_cal) is None
                       else art.band_for(p_cal).to_dict()),
        )

    def _evaluate_exit(self, *, now_ts, tau, fairs, books, momentum_z,
                       sigma_per_sec, tick_size: float = 0.001) -> Optional[Signal]:
        pos = self.position
        assert pos is not None
        book = books[pos.label]
        if book is None:
            return None
        bid = book.best_bid()
        if bid is None:
            return None
        bid_price = bid[0]
        fair_t = fairs[pos.label]
        mom_aligned = self._aligned_momentum(momentum_z, pos.label)
        premium = self.scaler.premium_cents(mom_aligned) / 100.0
        cfg = self.cfg

        # ---- exit-redesign state (see module docstring) ----------------
        # High-confidence hold: while fair is at/above the entry floor,
        # the take-profits are disabled — convergence is the trade.
        high_confidence = fair_t >= cfg.min_entry_fair_value
        # Thesis threshold tightens in the final LATE_WINDOW_SECONDS.
        thesis_threshold = (cfg.thesis_break_fair_late
                            if tau < cfg.late_window_seconds
                            else cfg.thesis_break_fair)
        stop_level = pos.entry_price - cfg.stop_loss
        # Persistence clocks for the two persisted rules. Both are
        # updated on EVERY exit evaluation, firing or not, so a
        # condition's continuity is tracked honestly.
        persist = self._update_persistence(
            (pos.token_id, pos.opened_ts), now_ts,
            {"stop_loss": fair_t <= stop_level,
             "thesis_break": fair_t < thesis_threshold})
        need = cfg.exit_persistence_seconds
        # Profit-exit guard: net proceeds per share (bid minus the
        # formula fee) must exceed the entry price — a take-profit
        # never realizes a loss.
        net_per_share = bid_price - fee_per_share(bid_price, cfg)
        profit_ok = net_per_share > pos.entry_price

        reason: Optional[str] = None
        rule: Optional[str] = None
        is_capture = False
        exit_return: Optional[float] = None
        exit_remaining_edge_cents: Optional[float] = None
        persistence_used: Optional[float] = None
        threshold_used: Optional[float] = None

        # 1. Stop-loss (PERSISTED): the model's fair value for our
        # token has collapsed STOP_LOSS_CENTS below what we paid —
        # and stayed there for EXIT_PERSISTENCE_SECONDS. One-tick
        # dips no longer whipsaw us out.
        if persist["stop_loss"] >= need and fair_t <= stop_level:
            rule = "stop_loss"
            persistence_used = persist["stop_loss"]
            threshold_used = stop_level
            reason = (f"stop-loss: fair {fair_t:.3f} <= entry {pos.entry_price:.3f} "
                      f"- {cfg.stop_loss_cents:.0f}c, sustained "
                      f"{persistence_used:.1f}s >= {need:.0f}s persistence")
        # 2. Thesis-break (PERSISTED): fair has fallen below the
        # thesis threshold (0.50, or 0.35 in the final 90s) and stayed
        # there — the held side is more likely wrong than right.
        # DISABLED by default since 2026-10-20 (optimal hold,
        # THESIS_BREAK_ENABLED=false): the rule's cumulative
        # held-vs-realized delta reached ~ -$759 on whipsaws. The
        # persistence clock above still runs so the audit trail and a
        # possible re-enable keep their data; the branch cannot fire
        # while the switch is off.
        elif (cfg.thesis_break_enabled
              and persist["thesis_break"] >= need and fair_t < thesis_threshold):
            rule = "thesis_break"
            persistence_used = persist["thesis_break"]
            threshold_used = thesis_threshold
            reason = (f"thesis-break: fair {fair_t:.3f} < thesis threshold "
                      f"{thesis_threshold:.2f} (tau {tau:.0f}s), sustained "
                      f"{persistence_used:.1f}s >= {need:.0f}s persistence")
        # 3. Full-value capture: at bid >= 0.97 the remaining upside
        # is <= 3c against real gap risk — sell regardless of the
        # confidence state.
        elif bid_price >= cfg.full_value_capture_bid:
            rule = "take_profit"
            is_capture = True
            threshold_used = cfg.full_value_capture_bid
            reason = (f"take-profit: full-value capture, bid {bid_price:.3f} "
                      f">= capture level {cfg.full_value_capture_bid:.2f}")
        # 4. Take-profit at fair value + greed premium. DISABLED
        # entirely since 2026-10-20 (optimal hold,
        # TAKE_PROFIT_ENABLED=false — the path leaked vs holding);
        # when re-enabled it is also disabled in the high-confidence
        # state (rule 1 of the redesign) and fee-guarded: net
        # proceeds must beat entry.
        elif (cfg.take_profit_enabled and not high_confidence and profit_ok
              and bid_price >= fair_t + premium):
            rule = "take_profit"
            threshold_used = fair_t + premium
            reason = (f"take-profit: bid {bid_price:.3f} >= fair {fair_t:.3f} "
                      f"+ premium {premium * 100:.2f}c, net {net_per_share:.3f} "
                      f"> entry {pos.entry_price:.3f}")
        # 5. Early take-profit (the operator, 2026-10-17): the position is up
        # at least TAKE_PROFIT_MIN_RETURN over its entry basis — the
        # venue-adopted price in live mode, since adoption sets
        # Position.entry_price — AND the model sees no strong reason
        # to keep holding: the remaining edge (fair - bid) has fallen
        # below the greed scaler's CURRENT effective margin, i.e. the
        # position no longer clears the bar we would require to enter.
        # A fat remaining edge keeps the position open. DISABLED
        # entirely since 2026-10-20 with the fair-value TP (optimal
        # hold, TAKE_PROFIT_ENABLED=false); when re-enabled it is
        # also disabled in the high-confidence state and fee-guarded
        # like rule 4.
        elif (cfg.take_profit_enabled and not high_confidence and profit_ok
              and pos.entry_price > 0
              and bid_price / pos.entry_price - 1.0
              >= cfg.take_profit_min_return):
            remaining_edge_cents = (fair_t - bid_price) * 100.0
            greed_now = self.scaler.compute(
                edge_cents=remaining_edge_cents,
                tau_fraction=tau / WINDOW_SECONDS,
                momentum=mom_aligned,
                sigma_per_sec=sigma_per_sec,
                base_margin_cents=cfg.min_profit_margin_cents,
            )
            if remaining_edge_cents < greed_now.effective_margin_cents:
                rule = "take_profit_early"
                exit_return = bid_price / pos.entry_price - 1.0
                exit_remaining_edge_cents = remaining_edge_cents
                threshold_used = greed_now.effective_margin_cents / 100.0
                reason = (
                    f"take-profit-early: return {exit_return * 100:.1f}% >= "
                    f"{cfg.take_profit_min_return * 100:.0f}% min, "
                    f"remaining edge {remaining_edge_cents:.2f}c < effective "
                    f"margin {greed_now.effective_margin_cents:.2f}c, net "
                    f"{net_per_share:.3f} > entry {pos.entry_price:.3f}")
        # 6. Force-flatten just before resolution. FORCE_CLOSE_ENABLED
        # (Phase 2.6, prompt 01) defaults True; disabled, positions
        # ride to settlement.
        if (reason is None and cfg.force_close_enabled
                and tau <= cfg.force_close_seconds):
            rule = "force_close"
            reason = f"force-close: {tau:.0f}s to window end"

        if reason is None:
            return None
        # Phase 2.5 (prompt 01): exit limits must be exact multiples
        # of the WINDOW's tick size (entries already are) — a
        # hardcoded 0.001 produced off-tick limits on 0.01-tick
        # windows, which a strict venue rejects.
        limit_price = _round_to_tick(bid_price - cfg.max_slippage,
                                     tick_size, "down")
        limit_price = max(limit_price, tick_size)
        return Signal(
            kind="SELL", label=pos.label, token_id=pos.token_id,
            limit_price=limit_price, shares=pos.shares,
            usdc=pos.shares * bid_price, fair=fair_t,
            edge_cents=(bid_price - fair_t) * 100.0, reason=reason,
            exit_return=exit_return,
            exit_remaining_edge_cents=exit_remaining_edge_cents,
            exit_rule=rule,
            exit_persistence_seconds=persistence_used,
            exit_threshold=threshold_used,
            exit_bid_price=bid_price,
            exit_is_capture=is_capture,
        )
