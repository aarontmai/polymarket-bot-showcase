"""
latency.py — Venue API latency telemetry + latency-adjusted entry math.

The operator's VM reaches Polymarket US through an egress proxy with heavy,
variable latency (a read-only balances call took ~18 s on 2026-10-17;
the bot's first live orders.create died at the SDK's old 30 s timeout).
For a scalper, that latency is not just an operations problem — it
changes the trade itself: between the moment the strategy reads the
book (the "signal") and the moment an order actually reaches the venue
(the "actual entry"), the market moves. The operator's direction: gauge that
"debounce" — approximate the risk/reward of the ACTUAL entry given
current network conditions, and don't enter when the adjusted math no
longer clears the bar.

This module provides:

  * LatencyTracker — rolling round-trip-time stats for venue API calls
    (per method and overall): count, median, p95 over the last N calls.
    Fed by the execution adapter, which times every SDK call. p95 (not
    the mean) is the planning number: it is the delay a new order will
    beat 95% of the time.

  * token_price_drift() — the expected adverse token-price move over an
    execution delay, derived from the SAME diffusion the fair-value
    model uses. With z = ln(S/K)/(sigma*sqrt(tau)), fair value is
    N(z), and the token's sensitivity to log-spot is
    dP/dlnS = phi(z)/(sigma*sqrt(tau)). Spot's log-move over `delay`
    seconds has std sigma*sqrt(delay). Multiplying (sigma cancels):

        drift_std = phi(z) * sqrt(delay / tau)

    i.e. the token price's own clock runs on tau (time left in the
    window): a delay of d seconds is worth sqrt(d/tau) of a full-window
    standard deviation, scaled by phi(z) <= 0.3989 (max at the money).

  * adjusted_entry() — applies the drift adversely to the ask and
    recomputes expected return / edge on the ADJUSTED price. The entry
    gate (bot.py) and the RR override both key off these adjusted
    figures, never the stale signal-time ones.
"""

from __future__ import annotations

import math
import statistics
import threading
import time
from collections import deque
from typing import Optional

# Hard cap on the drift estimate: a token price lives in [0, 1], and an
# unbounded Gaussian extrapolation is meaningless near the boundaries.
MAX_DRIFT = 0.50


class LatencyTracker:
    """Rolling RTT statistics for venue API calls.

    Samples are recorded from the adapter's worker threads
    (asyncio.to_thread) and read from the bot's event loop, so all
    access is lock-guarded. Windows are per-method plus one overall
    window; each keeps the most recent `window` samples.
    """

    def __init__(self, window: int = 50):
        self._window = max(5, int(window))
        self._lock = threading.Lock()
        self._by_method: dict[str, deque] = {}
        self._all: deque = deque(maxlen=self._window)
        self._last_ts: Optional[float] = None

    def record(self, method: str, seconds: float) -> None:
        """Record one API call's round-trip time (success or failure —
        a call that took 40 s to time out IS the latency reality)."""
        now = time.time()
        with self._lock:
            bucket = self._by_method.setdefault(
                method, deque(maxlen=self._window))
            bucket.append(seconds)
            self._all.append(seconds)
            self._last_ts = now

    @staticmethod
    def _summarize(samples: list[float]) -> Optional[dict]:
        if not samples:
            return None
        ordered = sorted(samples)
        # Nearest-rank p95.
        rank = max(0, math.ceil(0.95 * len(ordered)) - 1)
        return {
            "count": len(ordered),
            "median_ms": round(statistics.median(ordered) * 1000.0, 1),
            "p95_ms": round(ordered[rank] * 1000.0, 1),
            "max_ms": round(ordered[-1] * 1000.0, 1),
        }

    def stats(self, method: Optional[str] = None) -> Optional[dict]:
        """{count, median_ms, p95_ms, max_ms} for one method, or overall
        when method is None. None when no samples yet."""
        with self._lock:
            if method is None:
                samples = list(self._all)
            else:
                samples = list(self._by_method.get(method, ()))
            last_ts = self._last_ts
        summary = self._summarize(samples)
        if summary is not None:
            summary["last_sample_ts"] = last_ts
        return summary

    def p95_seconds(self, method: Optional[str] = None) -> Optional[float]:
        summary = self.stats(method)
        if summary is None:
            return None
        return summary["p95_ms"] / 1000.0

    def sample_count(self, method: Optional[str] = None) -> int:
        summary = self.stats(method)
        return summary["count"] if summary else 0

    def last_sample_age(self, now: Optional[float] = None) -> Optional[float]:
        """Seconds since the most recent sample (any method)."""
        with self._lock:
            last = self._last_ts
        if last is None:
            return None
        return (time.time() if now is None else now) - last


def norm_pdf(x: float) -> float:
    return math.exp(-0.5 * x * x) / math.sqrt(2.0 * math.pi)


def token_price_drift(*, spot: float, strike: float, sigma_per_sec: float,
                      tau_seconds: float, delay_seconds: float) -> float:
    """Std-dev (in token-price units) of the token price's move over
    `delay_seconds`, under the fair-value diffusion. Derivation in the
    module docstring: phi(z) * sqrt(delay / tau). The result is the
    same for the Up and Down legs (their deltas have equal magnitude,
    opposite sign), and is applied adversely by adjusted_entry()."""
    if delay_seconds <= 0 or tau_seconds <= 0:
        return 0.0
    if spot <= 0 or strike <= 0 or sigma_per_sec <= 0:
        # No usable diffusion inputs (e.g. tau unknown): fall back to
        # the at-the-money worst case, phi(0) ~= 0.3989.
        return min(MAX_DRIFT, norm_pdf(0.0) * math.sqrt(delay_seconds / max(tau_seconds, 1.0)))
    z = math.log(spot / strike) / (sigma_per_sec * math.sqrt(tau_seconds))
    return min(MAX_DRIFT, norm_pdf(z) * math.sqrt(delay_seconds / tau_seconds))


class SlippageTracker:
    """Rolling adverse-slippage telemetry (Phase 2, 2026-10-20).

    Every fill records its ADVERSE slippage in cents vs the price
    the signal saw: entries fill_price - ask_at_signal, exits
    bid_at_signal - fill_price (positive = worse than signalled).
    The fee-aware entry margin's slippage buffer is the rolling
    p95 of these samples once enough exist — the cost floor is
    therefore measured from the bot's own execution reality, not
    assumed. Samples are kept per kind and combined."""

    def __init__(self, window: int = 100):
        self._window = max(10, int(window))
        self._samples: dict[str, deque] = {
            "entry": deque(maxlen=self._window),
            "exit": deque(maxlen=self._window),
        }

    def record(self, kind: str, adverse_cents: float) -> None:
        bucket = self._samples.get(kind)
        if bucket is not None:
            bucket.append(float(adverse_cents))

    def _combined(self) -> list[float]:
        return list(self._samples["entry"]) + list(self._samples["exit"])

    def stats(self, kind: Optional[str] = None) -> Optional[dict]:
        samples = (list(self._samples[kind]) if kind in self._samples
                   else self._combined())
        if not samples:
            return None
        ordered = sorted(samples)
        rank = max(0, math.ceil(0.95 * len(ordered)) - 1)
        return {
            "count": len(ordered),
            "mean_cents": round(statistics.mean(ordered), 3),
            "p95_cents": round(ordered[rank], 3),
            "max_cents": round(ordered[-1], 3),
        }

    def buffer_cents(self, cfg) -> float:
        """The slippage buffer for the fee-aware margin: the
        configured default until MIN_SAMPLES fills are measured,
        then the rolling adverse p95 clamped to the configured
        [min, max] band."""
        samples = self._combined()
        if len(samples) < 10:
            return float(cfg.slippage_buffer_cents)
        ordered = sorted(samples)
        rank = max(0, math.ceil(0.95 * len(ordered)) - 1)
        return max(float(cfg.slippage_buffer_min_cents),
                   min(float(cfg.slippage_buffer_max_cents),
                       ordered[rank]))


def adjusted_entry(*, ask: float, fair: float, drift: float) -> dict:
    """Recompute the entry economics at the price the order will
    plausibly ACTUALLY get: the current ask shifted adversely by the
    latency drift (when you buy after a delay, the cheap ask is the
    thing that moves away from you).

    Returns the adjusted ask plus expected return and edge on the
    adjusted price — directly comparable to the raw figures the
    strategy computed at signal time."""
    adj_ask = min(ask + max(0.0, drift), 0.999)
    if adj_ask <= 0:
        return {"adjusted_ask": adj_ask, "adjusted_expected_return": 0.0,
                "adjusted_edge_cents": (fair - adj_ask) * 100.0}
    return {
        "adjusted_ask": adj_ask,
        "adjusted_expected_return": (fair - adj_ask) / adj_ask,
        "adjusted_edge_cents": (fair - adj_ask) * 100.0,
    }
