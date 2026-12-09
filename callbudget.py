"""
callbudget.py — Venue-call token bucket with priority classes
(Phase 2 robustness, item 8, 2026-12-08).

WHY: Polymarket US (and the Cloudflare layer in front of it) rate-limits
the bot intermittently (HTTP 429 / error 1015). Venue calls come from
several places — order placement/cancel, position/finals reconciliation,
balance telemetry, the US book poller — and in a burst they compete with
each other. The calls that must NEVER wait behind telemetry are the
order-lifecycle calls, above all exits: a stop-loss create that queues
behind balance pings is a robustness failure, not a tuning detail.

DESIGN: a classic token bucket (capacity + steady refill) shared by all
venue calls, with four priority classes:

    exit            order creates with side == SELL, and ALL cancels
                    (a cancel is part of flattening / re-pricing an
                    exit; it is never deferrable)
    reconciliation  positions / order retrieve+list / finals /
                    trade-cashflow reads — the venue-truth reads the
                    safety machinery consumes
    entry           order creates with side == BUY
    telemetry       balances reads (warmup / latency ping / balance
                    cache refresh) — lowest

Rules:
  * EXIT calls never wait and never fail to acquire: they draw from the
    main bucket when a token is available, then from a RESERVED pool
    that only exits may touch, and if even the reserve is empty they
    proceed anyway (counted as reserve_bypass). An exit is never
    delayed by this module — the budget shapes everyone else around it.
  * Non-exit calls wait asynchronously up to a per-class max wait for a
    token. The waiting itself is the throttle: bursts spread out at the
    refill rate instead of hitting the venue simultaneously.
  * If the wait expires, the call PROCEEDS anyway (counted as a bypass,
    and reported through the deferred-event callback, sampled). This is
    a deliberate liveness guarantee: a misconfigured rate can degrade
    the budget to telemetry, but it can never deadlock trading or
    reconciliation. Under normal load the configured refill rate is far
    above the bot's call rate, so waits only occur in genuine bursts /
    rate-limit storms — exactly when spreading calls out helps.
  * A 429/1015 the venue still returns is handled by the callers'
    existing backoffs (usbook.py, execution.py); this module budgets
    AHEAD of the call, it does not retry.

The budget is advisory plumbing, not a strategy input: it never changes
WHAT is called, only WHEN (and by at most the per-class max wait).

Integration (execution.py PolymarketUSAdapter): every SDK call goes
through _timed() (or the explicitly-timed create in place_limit_order);
_timed acquires under the method's class before dispatching. The US
book poller (usbook.py) acquires as telemetry when handed a budget.
Discovery (Gamma) is a different host and is NOT budgeted here — see
ROBUSTNESS_P2_REPORT.md for the unwrapped-call inventory.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Callable, Optional

log = logging.getLogger("callbudget")

EXIT = "exit"
RECONCILIATION = "reconciliation"
ENTRY = "entry"
TELEMETRY = "telemetry"

CLASSES = (EXIT, RECONCILIATION, ENTRY, TELEMETRY)

# Default per-class max wait (seconds) before a call proceeds anyway.
_DEFAULT_MAX_WAIT = {
    EXIT: 0.0,
    RECONCILIATION: 5.0,
    ENTRY: 2.0,
    TELEMETRY: 0.5,
}


class CallBudget:
    """Async token bucket. Threading: single event loop (all venue
    calls in this codebase are awaited from the bot's loop; the SDK
    work itself runs in threads, but acquisition happens on the loop
    before dispatch)."""

    def __init__(self, *, capacity: float = 20.0,
                 refill_per_sec: float = 5.0,
                 reserve_tokens: float = 4.0,
                 max_wait: Optional[dict] = None,
                 event_callback: Optional[Callable[[str, dict], None]] = None,
                 event_sample_seconds: float = 10.0,
                 now_fn: Callable[[], float] = time.monotonic):
        self.capacity = float(capacity)
        self.refill_per_sec = float(refill_per_sec)
        self.reserve_capacity = float(reserve_tokens)
        self.max_wait = dict(_DEFAULT_MAX_WAIT)
        if max_wait:
            self.max_wait.update(max_wait)
        self._tokens = float(capacity)
        self._reserve = float(reserve_tokens)
        self._last_refill = now_fn()
        self._now = now_fn
        # Optional fn(kind, payload) for deferred/bypass reporting —
        # wired to reporter.emit by bot.py. Sampled per class so a
        # storm produces a trickle of events, not a flood.
        self.event_callback = event_callback
        self._event_sample_seconds = float(event_sample_seconds)
        self._last_event_ts: dict[str, float] = {}
        # Counters (per class): granted immediately, waited-then-granted,
        # bypassed after max wait, reserve draws (exits), reserve bypass.
        self.stats: dict[str, dict[str, int]] = {
            cls: {"granted": 0, "waited": 0, "bypassed": 0,
                  "reserve_draws": 0, "reserve_bypass": 0}
            for cls in CLASSES}

    # -- internals ---------------------------------------------------------

    def _refill(self) -> None:
        now = self._now()
        elapsed = now - self._last_refill
        if elapsed <= 0:
            return
        self._last_refill = now
        add = elapsed * self.refill_per_sec
        self._tokens = min(self.capacity, self._tokens + add)
        # The reserve refills only from overflow discipline: top it up
        # at the same rate once the main bucket is at least half full,
        # so a burst of entries cannot starve tomorrow's exits.
        if self._tokens >= self.capacity / 2.0:
            self._reserve = min(self.reserve_capacity,
                                self._reserve + add)

    def _emit(self, kind: str, cls: str, waited: float) -> None:
        cb = self.event_callback
        if cb is None:
            return
        now = time.time()
        if now - self._last_event_ts.get(cls, 0.0) < self._event_sample_seconds:
            return
        self._last_event_ts[cls] = now
        try:
            cb(kind, {"call_class": cls, "waited_seconds": round(waited, 3),
                      "stats": self.snapshot()})
        except Exception:
            pass

    # -- public API ----------------------------------------------------------

    async def acquire(self, call_class: str) -> bool:
        """Acquire one token for a venue call of `call_class`.

        Returns True when a token was granted (immediately or after
        waiting within the class budget), False when the call is
        proceeding on the bypass path (wait expired / reserve empty).
        Callers may proceed either way — the return value is for
        telemetry; EXIT calls always return promptly."""
        if call_class not in CLASSES:
            call_class = TELEMETRY
        st = self.stats[call_class]
        if call_class == EXIT:
            self._refill()
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                st["granted"] += 1
            elif self._reserve >= 1.0:
                self._reserve -= 1.0
                st["reserve_draws"] += 1
            else:
                st["reserve_bypass"] += 1
                self._emit("venue_call_reserve_bypass", call_class, 0.0)
            return True
        deadline = self._now() + self.max_wait[call_class]
        waited_from = self._now()
        slept = False
        while True:
            self._refill()
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                st["waited" if slept else "granted"] += 1
                return True
            remaining = deadline - self._now()
            if remaining <= 0:
                st["bypassed"] += 1
                self._emit("venue_call_deferred", call_class,
                           self._now() - waited_from)
                return False
            # Sleep until one token accrues (or the deadline, whichever
            # is sooner). Poll in small slices so a concurrent refill
            # state change is picked up promptly.
            need = (1.0 - self._tokens) / max(self.refill_per_sec, 1e-9)
            slept = True
            await asyncio.sleep(max(0.01, min(need, remaining, 0.25)))

    def snapshot(self) -> dict:
        self._refill()
        return {"tokens": round(self._tokens, 2),
                "reserve": round(self._reserve, 2),
                "capacity": self.capacity,
                "refill_per_sec": self.refill_per_sec,
                "classes": {cls: dict(counts)
                            for cls, counts in self.stats.items()}}
