"""
greed.py — Dynamic risk-reward scaling ("greed scaler"), greed-leaning.

Recomputed on every strategy evaluation from live inputs:

  * edge_cents   — model edge of the candidate trade (fair - price, cents)
  * tau_fraction — fraction of the 15-minute window remaining, 0..1
  * momentum     — spot momentum z-score ALIGNED to the side being
                   evaluated, squashed to [-1, 1] (+1 = running our way)
  * vol_ratio    — current realized vol / its own recent baseline

Outputs (all bounded by config):

  1. Effective MIN_PROFIT_MARGIN_CENTS
       margin_factor = 1
           - 0.40 * edge_strength * tau_fraction     (strong edge + time
                                                        left -> trade more)
           + 0.35 * (1 - tau_fraction)^2             (late -> pickier)
           + 0.25 * vol_excess                       (chaotic vol -> pickier)
       clamped to [GREED_MARGIN_MIN_FACTOR, GREED_MARGIN_MAX_FACTOR]
       = [0.6, 1.5].  edge_strength = edge_cents / GREED_EDGE_REF_CENTS
       clamped 0..1;  vol_excess = clamp(vol_ratio - 1, 0, 2).

  2. Effective KELLY_MULTIPLIER
       kelly = KELLY_MULTIPLIER (base 1.1)
           + 0.20 * edge_strength * max(0, momentum)  (edge + confirmation)
           - 0.10 * (1 - edge_strength)               (thin edge -> safer)
           - 0.10 * vol_excess                        (chaos -> safer)
       clamped to [GREED_KELLY_MIN, GREED_KELLY_MAX] = [1.0, 1.3].

  3. Take-profit greed premium (cents)
       premium = GREED_PREMIUM_CENTS * clamp(momentum, 0, 1)
       Exit target becomes fair value + premium when momentum runs in our
       favor (let winners run); at momentum <= 0 the premium is 0 and we
       exit at fair value, exactly like the base strategy.

HARD LIMITS NEVER SCALE AWAY: MAX_POSITION_SIZE_USDC, MAX_SLIPPAGE, the
final-seconds no-trade guard, and the stop-loss are enforced outside this
module and are unaffected by anything computed here.
"""

from __future__ import annotations

import statistics
import time
from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional, Tuple

from config import Config


def _clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))


@dataclass
class GreedState:
    edge_cents: float
    tau_fraction: float
    momentum: float          # aligned, [-1, 1]
    vol_ratio: float
    margin_factor: float
    effective_margin_cents: float
    kelly_multiplier: float
    premium_cents: float

    def describe(self) -> str:
        return (
            f"greed[edge={self.edge_cents:.1f}c tau={self.tau_fraction:.2f} "
            f"mom={self.momentum:+.2f} vol_ratio={self.vol_ratio:.2f} -> "
            f"margin={self.effective_margin_cents:.2f}c (x{self.margin_factor:.2f}) "
            f"kelly_x={self.kelly_multiplier:.2f} premium={self.premium_cents:.2f}c]"
        )

    def materially_different(self, other: Optional["GreedState"]) -> bool:
        if other is None:
            return True
        return (
            abs(self.margin_factor - other.margin_factor) > 0.05
            or abs(self.kelly_multiplier - other.kelly_multiplier) > 0.03
            or abs(self.premium_cents - other.premium_cents) > 0.25
        )


def compute_greed_state(
    *,
    edge_cents: float,
    tau_fraction: float,
    momentum: float,
    vol_ratio: float,
    base_margin_cents: float,
    cfg: Config,
) -> GreedState:
    """Pure function — the heart of the scaler (unit-tested)."""
    tau_fraction = _clamp(tau_fraction, 0.0, 1.0)
    momentum = _clamp(momentum, -1.0, 1.0)
    edge_strength = _clamp(edge_cents / max(cfg.greed_edge_ref_cents, 0.01), 0.0, 1.0)
    vol_excess = _clamp(vol_ratio - 1.0, 0.0, 2.0)

    margin_factor = (
        1.0
        - 0.40 * edge_strength * tau_fraction
        + 0.35 * (1.0 - tau_fraction) ** 2
        + 0.25 * vol_excess
    )
    margin_factor = _clamp(
        margin_factor, cfg.greed_margin_min_factor, cfg.greed_margin_max_factor
    )

    kelly_multiplier = (
        cfg.kelly_multiplier
        + 0.20 * edge_strength * max(0.0, momentum)
        - 0.10 * (1.0 - edge_strength)
        - 0.10 * vol_excess
    )
    kelly_multiplier = _clamp(kelly_multiplier, cfg.greed_kelly_min, cfg.greed_kelly_max)

    premium_cents = cfg.greed_premium_cents * _clamp(momentum, 0.0, 1.0)

    return GreedState(
        edge_cents=edge_cents,
        tau_fraction=tau_fraction,
        momentum=momentum,
        vol_ratio=vol_ratio,
        margin_factor=margin_factor,
        effective_margin_cents=base_margin_cents * margin_factor,
        kelly_multiplier=kelly_multiplier,
        premium_cents=premium_cents,
    )


class GreedScaler:
    """Stateful wrapper: tracks the realized-vol baseline (median of the
    trailing ~30 minutes, excluding the most recent 30 s so a fresh spike
    measures against the regime that preceded it)."""

    def __init__(self, cfg: Config):
        self.cfg = cfg
        self._vol_history: Deque[Tuple[float, float]] = deque(maxlen=100000)

    def observe_vol(self, sigma_per_sec: float) -> None:
        now = time.time()
        self._vol_history.append((now, sigma_per_sec))
        cutoff = now - 3600
        while self._vol_history and self._vol_history[0][0] < cutoff:
            self._vol_history.popleft()

    def vol_ratio(self, sigma_per_sec: float) -> float:
        now = time.time()
        baseline_samples = [
            s for (t, s) in self._vol_history if now - 1800 <= t <= now - 30
        ]
        if len(baseline_samples) < 20:
            return 1.0
        baseline = statistics.median(baseline_samples)
        if baseline <= 0:
            return 1.0
        return max(0.1, min(10.0, sigma_per_sec / baseline))

    def compute(
        self,
        *,
        edge_cents: float,
        tau_fraction: float,
        momentum: float,
        sigma_per_sec: float,
        base_margin_cents: float,
    ) -> GreedState:
        return compute_greed_state(
            edge_cents=edge_cents,
            tau_fraction=tau_fraction,
            momentum=momentum,
            vol_ratio=self.vol_ratio(sigma_per_sec),
            base_margin_cents=base_margin_cents,
            cfg=self.cfg,
        )

    def premium_cents(self, momentum: float) -> float:
        """Standalone premium for exit evaluation (momentum aligned to the
        open position, [-1, 1])."""
        return self.cfg.greed_premium_cents * _clamp(momentum, 0.0, 1.0)
