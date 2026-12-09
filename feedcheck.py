"""
feedcheck.py — Spot cross-check + clock-drift monitor
(Phase 2 robustness, item 9, 2026-12-08).

WHY: the bot's fair value hangs entirely off ONE spot source (Coinbase
BTC-USD). A bad print, a stuck feed, or a Coinbase-side anomaly moves
the model with nothing to contradict it; and every tau computation in
the bot is wall-clock arithmetic, so silent clock drift on the host
would corrupt window timing invisibly. Both failure modes are cheap to
detect from the outside:

  (a) CROSS-CHECK: a second, independent BTC-USD spot source (Kraken
      public REST ticker — no key, US-accessible; Binance's API is
      geo-blocked from US hosts) is polled every
      CROSSCHECK_POLL_SECONDS. Kraken is a sanity reference ONLY: it
      never feeds the model, the strike, or any price the strategy
      consumes. When |primary - cross| / cross exceeds
      CROSSCHECK_THRESHOLD_BPS sustained for CROSSCHECK_SUSTAIN_SECONDS,
      the feeds are declared DIVERGED: a `feed_divergence` event opens
      the episode (both prices, deviation in bps), and
      `feed_divergence_cleared` closes it. Sustained-duration gating
      keeps a single Kraken print or a momentary Coinbase gap from
      crying wolf.
  (b) CLOCK DRIFT: every cross-check poll also reads the response's
      HTTP Date header (the exchange server's clock, 1-second
      granularity) and compares it against the local wall clock at
      receipt. When |drift| exceeds CLOCK_DRIFT_THRESHOLD_SECONDS on
      two consecutive polls (the double-sample requirement absorbs the
      header's 1 s granularity + one-way network asymmetry), a
      `clock_drift` event fires once per episode, and
      `clock_drift_cleared` when it resolves.

ENTRY BLOCKING (config-gated, DEFAULT OFF): when
CROSSCHECK_BLOCK_ENTRIES=true AND the feeds are currently diverged,
bot.py's entry gates refuse NEW entries (event entry_skip_feed_divergence,
deduped per window+leg like the other Phase 2 gates). Exits are never
blocked — a diverged feed is a reason not to OPEN risk, never a reason
to trap an open position. With the flag off (the default), this module
is observe-only: events and status, zero behavior change.

The cross-check's own health is reported honestly: if Kraken itself is
unreachable, polls fail quietly (debug log, stale-cross status) and NO
divergence is declared — an absent referee cannot call a foul.
"""

from __future__ import annotations

import asyncio
import logging
import time
from email.utils import parsedate_to_datetime
from typing import Callable, Optional

import httpx

import netutil  # noqa: F401 — proxy/CA sanitization for httpx (see feed.py)

log = logging.getLogger("feedcheck")

KRAKEN_TICKER_URL = "https://api.kraken.com/0/public/Ticker?pair=XBTUSD"


def deviation_bps(primary: float, cross: float) -> float:
    if cross <= 0:
        return 0.0
    return abs(primary - cross) / cross * 10_000.0


def parse_kraken_price(payload: dict) -> Optional[float]:
    """Kraken Ticker payload -> last-trade price (result.XXBTZUSD.c[0])."""
    try:
        result = payload.get("result") or {}
        pair = next(iter(result.values()))
        return float(pair["c"][0])
    except (StopIteration, KeyError, IndexError, TypeError, ValueError):
        return None


def parse_http_date(header: Optional[str]) -> Optional[float]:
    """HTTP Date header -> epoch seconds (server clock at response)."""
    if not header:
        return None
    try:
        dt = parsedate_to_datetime(header)
        return dt.timestamp() if dt is not None else None
    except (TypeError, ValueError):
        return None


class CrossCheck:
    """Divergence + drift state machine. Pure logic (poll I/O lives in
    CrossCheckFeed); unit-testable with injected clocks."""

    def __init__(self, *, threshold_bps: float = 25.0,
                 sustain_seconds: float = 10.0,
                 drift_threshold_seconds: float = 2.0,
                 drift_confirm_polls: int = 2,
                 emit_fn: Optional[Callable] = None,
                 now_fn: Callable[[], float] = time.time):
        self.threshold_bps = float(threshold_bps)
        self.sustain_seconds = float(sustain_seconds)
        self.drift_threshold = float(drift_threshold_seconds)
        self.drift_confirm_polls = int(drift_confirm_polls)
        self._emit = emit_fn
        self._now = now_fn
        self.diverged = False
        self._over_since: Optional[float] = None
        self.last_deviation_bps: Optional[float] = None
        self.last_cross_price: Optional[float] = None
        self.last_cross_ts: Optional[float] = None
        self.last_drift_seconds: Optional[float] = None
        self._drift_over_count = 0
        self.drift_alerted = False

    def _fire(self, event: str, **payload) -> None:
        if self._emit is not None:
            try:
                self._emit(event, **payload)
            except Exception:
                pass

    def observe(self, *, primary_price: Optional[float],
                cross_price: Optional[float],
                server_ts: Optional[float] = None) -> None:
        """Fold one poll result into the state machine.

        primary_price: the bot's primary feed latest (None if empty).
        cross_price:   this poll's cross-check price (None if the poll
                       failed — no state changes on a failed poll).
        server_ts:     the poll response's server clock (Date header),
                       compared against local receipt time for drift."""
        now = self._now()
        if cross_price is not None and cross_price > 0:
            self.last_cross_price = cross_price
            self.last_cross_ts = now
        # --- clock drift (independent of prices) ---
        if server_ts is not None:
            drift = server_ts - now
            self.last_drift_seconds = drift
            if abs(drift) > self.drift_threshold:
                self._drift_over_count += 1
                if (self._drift_over_count >= self.drift_confirm_polls
                        and not self.drift_alerted):
                    self.drift_alerted = True
                    log.error("CLOCK DRIFT: local clock off venue server "
                              "clock by %+.2fs (threshold %.1fs)",
                              drift, self.drift_threshold)
                    self._fire("clock_drift",
                               drift_seconds=round(drift, 3),
                               threshold_seconds=self.drift_threshold,
                               source="kraken_http_date")
            else:
                if self.drift_alerted:
                    self.drift_alerted = False
                    self._fire("clock_drift_cleared",
                               drift_seconds=round(drift, 3))
                self._drift_over_count = 0
        # --- price divergence ---
        if primary_price is None or cross_price is None \
                or primary_price <= 0 or cross_price <= 0:
            return
        dev = deviation_bps(primary_price, cross_price)
        self.last_deviation_bps = dev
        if dev > self.threshold_bps:
            if self._over_since is None:
                self._over_since = now
            if (not self.diverged
                    and now - self._over_since >= self.sustain_seconds):
                self.diverged = True
                log.error("FEED DIVERGENCE: primary %.2f vs cross %.2f "
                          "= %.1f bps (threshold %.1f bps, sustained "
                          "%.0fs)", primary_price, cross_price, dev,
                          self.threshold_bps, self.sustain_seconds)
                self._fire("feed_divergence",
                           primary_price=round(primary_price, 2),
                           cross_price=round(cross_price, 2),
                           deviation_bps=round(dev, 2),
                           threshold_bps=self.threshold_bps,
                           primary_source="coinbase",
                           cross_source="kraken")
        else:
            self._over_since = None
            if self.diverged:
                self.diverged = False
                log.info("FEED DIVERGENCE CLEARED: deviation %.1f bps", dev)
                self._fire("feed_divergence_cleared",
                           primary_price=round(primary_price, 2),
                           cross_price=round(cross_price, 2),
                           deviation_bps=round(dev, 2))

    def entries_blocked(self, block_enabled: bool) -> bool:
        """The ONLY consumer-facing gate: True only when the operator
        opted in (config) AND the feeds are currently diverged."""
        return bool(block_enabled and self.diverged)


class CrossCheckFeed:
    """Async Kraken poller feeding a CrossCheck state machine."""

    def __init__(self, check: CrossCheck, *,
                 primary_latest_fn: Callable[[], Optional[tuple]],
                 poll_seconds: float = 5.0,
                 url: str = KRAKEN_TICKER_URL):
        self.check = check
        self._primary_latest = primary_latest_fn
        self.poll_seconds = float(poll_seconds)
        self.url = url
        self._stop = asyncio.Event()

    async def stop(self) -> None:
        self._stop.set()

    async def _poll_once(self, client: httpx.AsyncClient) -> None:
        resp = await client.get(
            self.url, headers={"User-Agent": "polymarket-bot/1.0"})
        resp.raise_for_status()
        price = parse_kraken_price(resp.json())
        server_ts = parse_http_date(resp.headers.get("date"))
        latest = self._primary_latest()
        primary = latest[0] if latest else None
        self.check.observe(primary_price=primary, cross_price=price,
                           server_ts=server_ts)

    async def run(self) -> None:
        errors = 0
        async with httpx.AsyncClient(
                timeout=10.0, verify=netutil.httpx_verify()) as client:
            while not self._stop.is_set():
                try:
                    await self._poll_once(client)
                    errors = 0
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    errors += 1
                    if errors == 1 or errors % 10 == 0:
                        log.warning("Cross-check poll failed (%s) — "
                                    "no divergence can be declared "
                                    "without a referee", exc)
                await asyncio.sleep(self.poll_seconds)
