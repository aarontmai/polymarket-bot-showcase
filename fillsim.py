"""
fillsim.py — Realistic paper-fill simulation (Prompt 01, Phase 1).

The legacy dry-run fill walked whatever book happened to be cached at
the instant of the signal, at signal-time prices, with no delay and
no fees — it systematically overstated what live trading would get
(most importantly for stop-loss exits, which "filled" at prices the
market had already left). This module is the honest replacement, used
by BOTH the live DryRunAdapter and the offline replay (replay.py), so
paper and replay can never drift into two different fill models.

Rules (prompt 01, Phase 1):
  1.1 Both BUY and SELL fills walk the US VENUE book series for the
      traded token. If the US book is missing at match time, or the
      first snapshot at/after the match time arrives more than
      `stale_seconds` (US_BOOK_STALE_SECONDS) after it, the order
      does NOT fill.
  1.2 Latency: the order is matched against the first snapshot
      received at or after `signal_ts + delay` — never the book at
      signal time. (The caller supplies the delay: live p95 create
      RTT when known, else PAPER_FILL_DELAY_MS.)
  1.3 Queue / adverse selection: the marketable part fills by walking
      the match snapshot. Any RESTING remainder fills only if a LATER
      snapshot shows the opposite side trading strictly THROUGH the
      limit (crossed, never merely touching), and then only for
      `displayed crossed size x queue_fraction` shares, at the limit
      price. One crossing snapshot is considered (conservative).
  1.4 Fees: the taker formula fee — coeff x p x (1-p) x shares, coeff
      0.0695 — is charged on every fill portion.
  1.5 Stops: a stop SELL walks the book as it is AFTER the delay; if
      the bid collapsed meanwhile it walks down the post-delay book.
      There is no "fill at first-signal price" anywhere in here.

A snapshot series is just (ts, bids, asks) triples with price->size
dicts — the recorder's format and the OrderBook's shape, so recorded
days and live caches feed the same code.
"""

from __future__ import annotations

import bisect
from dataclasses import dataclass, field
from typing import Optional

_EPS = 1e-9


@dataclass
class BookSnapshot:
    ts: float
    bids: dict  # price -> size
    asks: dict  # price -> size


class BookSeries:
    """Append-only snapshot series for one token, ts-ordered."""

    def __init__(self):
        self.snaps: list[BookSnapshot] = []
        self._ts: list[float] = []

    def add(self, ts: float, bids: dict, asks: dict) -> None:
        snap = BookSnapshot(float(ts), dict(bids), dict(asks))
        idx = bisect.bisect_right(self._ts, snap.ts)
        self._ts.insert(idx, snap.ts)
        self.snaps.insert(idx, snap)

    def first_at_or_after(self, ts: float) -> Optional[BookSnapshot]:
        idx = bisect.bisect_left(self._ts, ts)
        return self.snaps[idx] if idx < len(self.snaps) else None

    def at_or_before(self, ts: float) -> Optional[BookSnapshot]:
        idx = bisect.bisect_right(self._ts, ts)
        return self.snaps[idx - 1] if idx > 0 else None

    def after(self, ts: float, until_ts: float):
        """Snapshots with ts < snap.ts <= until_ts, in order."""
        idx = bisect.bisect_right(self._ts, ts)
        while idx < len(self.snaps) and self.snaps[idx].ts <= until_ts:
            yield self.snaps[idx]
            idx += 1

    def prune_before(self, ts: float) -> None:
        idx = bisect.bisect_left(self._ts, ts)
        if idx:
            del self._ts[:idx]
            del self.snaps[:idx]

    def __len__(self) -> int:
        return len(self.snaps)


@dataclass
class FillResult:
    filled_shares: float = 0.0
    cost: float = 0.0            # sum(filled x price), signed-neutral
    fee: float = 0.0
    taker_shares: float = 0.0    # filled by walking the match snapshot
    resting_shares: float = 0.0  # filled by a later cross-through
    match_ts: Optional[float] = None
    reason: str = "no_fill"      # filled|partial|no_snapshot|stale_book|no_cross

    @property
    def vwap(self) -> float:
        return self.cost / self.filled_shares if self.filled_shares > 0 else 0.0


def _walk(levels: dict, descending: bool, limit_price: float,
          want: float, fee_coeff: float):
    """Consume displayed levels marketable at `limit_price`.
    BUY consumes asks ascending with price <= limit; SELL consumes
    bids descending with price >= limit. Returns (filled, cost, fee)."""
    prices = sorted(levels, reverse=descending)
    filled = cost = fee = 0.0
    for price in prices:
        if want - filled <= _EPS:
            break
        if descending:
            if price < limit_price - _EPS:
                break
        else:
            if price > limit_price + _EPS:
                break
        take = min(levels[price], want - filled)
        if take <= 0:
            continue
        filled += take
        cost += take * price
        fee += fee_coeff * price * (1.0 - price) * take
    return filled, cost, fee


def simulate_fill(series: BookSeries, *, side: str, limit_price: float,
                  shares: float, signal_ts: float, delay_seconds: float,
                  stale_seconds: float, queue_fraction: float,
                  fee_coeff: float, until_ts: float) -> FillResult:
    """Match one order against a recorded/observed book series under
    the Phase 1 rules. Pure function of its inputs (deterministic —
    the replay byte-identity test depends on it)."""
    out = FillResult()
    if series is None or shares <= 0:
        return out
    target = signal_ts + max(0.0, delay_seconds)
    snap = series.first_at_or_after(target)
    if snap is None:
        out.reason = "no_snapshot"
        return out
    if snap.ts - target > stale_seconds:
        # The venue book was missing/stale at match time: rule 1.1 —
        # the order does not fill at all (we do not let it rest into
        # a later, unrelated book).
        out.reason = "stale_book"
        return out
    out.match_ts = snap.ts

    # --- taker match against the post-delay snapshot (rules 1.1/1.2/1.5)
    if side == "BUY":
        filled, cost, fee = _walk(snap.asks, False, limit_price,
                                  shares, fee_coeff)
    else:
        filled, cost, fee = _walk(snap.bids, True, limit_price,
                                  shares, fee_coeff)
    out.filled_shares += filled
    out.taker_shares += filled
    out.cost += cost
    out.fee += fee
    remaining = shares - filled
    if remaining <= _EPS:
        out.reason = "filled"
        return out

    # --- resting remainder: needs a later CROSS-THROUGH (rule 1.3)
    prev_ts = snap.ts
    for later in series.after(snap.ts, until_ts):
        if later.ts - prev_ts > stale_seconds:
            break  # book went dark; what follows is not the same market
        prev_ts = later.ts
        if side == "BUY":
            crossed = sum(s for p, s in later.asks.items()
                          if p < limit_price - _EPS)
        else:
            crossed = sum(s for p, s in later.bids.items()
                          if p > limit_price + _EPS)
        if crossed > 0:
            take = min(remaining, crossed * queue_fraction)
            if take > _EPS:
                out.filled_shares += take
                out.resting_shares += take
                out.cost += take * limit_price
                out.fee += (fee_coeff * limit_price
                            * (1.0 - limit_price) * take)
                remaining -= take
            break  # one crossing snapshot only (conservative)
    out.reason = "filled" if remaining <= _EPS else (
        "partial" if out.filled_shares > 0 else "no_cross")
    return out
