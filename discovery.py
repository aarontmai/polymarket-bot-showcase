"""
discovery.py — Find the currently active 15-minute BTC Up/Down market.

How Polymarket structures these (verified against the live Gamma API):
  * One event per 15-minute window, slug:  btc-updown-15m-<window_start_epoch>
    where <window_start_epoch> is the Unix timestamp of the window start
    (always a multiple of 900).
  * The event holds a single market whose `clobTokenIds` are
    [Up_token, Down_token] matching `outcomes` ["Up", "Down"].
    (The original spec said "Yes/No tokens" — the real tokens are Up/Down.
    This bot treats Up as the "YES-equivalent" leg and Down as its
    complement, so fair_down = 1 - fair_up.)
  * Resolution: the market resolves "Up" if the Chainlink BTC/USD
    60-second TWAP over the window is >= the Chainlink price at the
    beginning of the window. So the "strike" (price to beat) is the
    Chainlink price at window start.
  * Gamma does NOT currently expose a machine-readable strike /
    price-to-beat field for these events (checked live: no `eventMetadata`,
    no `priceToBeat`). When a future/experimental field appears we use it;
    otherwise the caller snapshots the spot price at window start as the
    strike (see bot.py) — a close approximation of the Chainlink print.

Gamma API docs: https://docs.polymarket.com  (GET /events?slug=...)
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Optional

import httpx

import netutil  # sanitizes NO_PROXY + resolves the egress CA bundle

log = logging.getLogger("discovery")

GAMMA_HOST = "https://gamma-api.polymarket.com"
WINDOW_SECONDS = 900  # 15 minutes

# Bounded discovery retry (2026-10-21, incidents.md Class 7): when a
# window is not visible at the boundary — Gamma publication lag, or
# a transient network/TLS failure — _setup_window retries with
# backoff through roughly the first DISCOVERY_RETRY_DEADLINE_SECONDS
# of the window before reporting failure (the bot's main loop then
# keeps retrying on its slower cadence; discovery failing NEVER
# blocks exits or extends entries). 90 s leaves the strategy 810 s
# of window, far inside the 240 s late-entry cutoff: the retry can
# only recover entry time, never consume the protected tail.
DISCOVERY_RETRY_DEADLINE_SECONDS = 90.0
DISCOVERY_RETRY_INITIAL_DELAY = 2.0
DISCOVERY_RETRY_MAX_DELAY = 15.0


def window_start_epoch(ts: Optional[float] = None) -> int:
    """Unix epoch of the start of the 15m window containing `ts`."""
    t = int(time.time() if ts is None else ts)
    return (t // WINDOW_SECONDS) * WINDOW_SECONDS


def _parse_dt(value: Optional[str]) -> Optional[datetime]:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _as_list(value) -> list:
    """Gamma sometimes returns JSON-encoded strings, sometimes real lists."""
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, list) else []
        except json.JSONDecodeError:
            return []
    return []


def _extract_strike(event: dict, market: dict) -> Optional[float]:
    """Best-effort strike extraction from metadata, if Polymarket adds it.
    Returns None today (verified live) — caller falls back to a snapshot."""
    candidates = []
    meta = event.get("eventMetadata")
    if isinstance(meta, dict):
        candidates += [meta.get("priceToBeat"), meta.get("strike"), meta.get("startPrice")]
    candidates += [
        market.get("priceToBeat"),
        market.get("strikePrice"),
        event.get("priceToBeat"),
    ]
    for c in candidates:
        if c is not None:
            try:
                return float(c)
            except (TypeError, ValueError):
                continue
    return None


@dataclass
class MarketWindow:
    slug: str
    title: str
    condition_id: str
    up_token_id: str        # "Up" leg  == YES-equivalent
    down_token_id: str      # "Down" leg == complement
    window_start: datetime  # UTC
    window_end: datetime    # UTC
    tick_size: float = 0.001
    min_order_size: float = 5.0
    neg_risk: bool = False
    strike: Optional[float] = None        # "price to beat"
    strike_source: str = "none"           # metadata | spot_snapshot | spot_snapshot_late

    @property
    def window_start_ts(self) -> float:
        return self.window_start.timestamp()

    @property
    def window_end_ts(self) -> float:
        return self.window_end.timestamp()

    def seconds_remaining(self, now_ts: Optional[float] = None) -> float:
        return self.window_end_ts - (time.time() if now_ts is None else now_ts)

    def token_for(self, label: str) -> str:
        return self.up_token_id if label == "UP" else self.down_token_id

    def label_for(self, token_id: str) -> str:
        return "UP" if token_id == self.up_token_id else "DOWN"


class MarketDiscovery:
    def __init__(self, timeout: float = 10.0):
        self._timeout = timeout
        # Why the most recent lookup failed, in one short string:
        # "not published yet", or the exception (e.g. a TLS failure).
        # A bare None cannot distinguish "Gamma hasn't published the
        # window" from "we cannot reach Gamma at all" — the two need
        # opposite responses (wait seconds vs fix the transport), and
        # conflating them is what made the 2026-10-21 blindness look
        # like a publication race (see current_window_with_retry and
        # reports/incidents.md Class 7).
        self.last_error: Optional[str] = None

    async def fetch_window(self, start_epoch: int) -> Optional[MarketWindow]:
        """Fetch one window by its start epoch; None if not published yet."""
        slug = f"btc-updown-15m-{start_epoch}"
        url = f"{GAMMA_HOST}/events"
        try:
            async with httpx.AsyncClient(
                    timeout=self._timeout,
                    verify=netutil.httpx_verify()) as client:
                resp = await client.get(url, params={"slug": slug})
                resp.raise_for_status()
                events = resp.json()
        except Exception as exc:  # network hiccup — caller retries
            log.warning("Gamma lookup failed for %s: %s", slug, exc)
            self.last_error = f"{type(exc).__name__}: {exc}"[:200]
            return None
        if not events:
            self.last_error = "not published yet"
            return None
        event = events[0]
        markets = event.get("markets") or []
        if not markets:
            self.last_error = "event published without markets"
            return None
        market = markets[0]
        tokens = _as_list(market.get("clobTokenIds"))
        outcomes = _as_list(market.get("outcomes")) or ["Up", "Down"]
        if len(tokens) < 2:
            log.warning("Market %s has <2 token ids: %s", slug, tokens)
            self.last_error = "market published with <2 token ids"
            return None
        # Map outcomes to tokens defensively (order is [Up, Down] in practice).
        token_by_outcome = {str(o).lower(): t for o, t in zip(outcomes, tokens)}
        up_token = token_by_outcome.get("up", tokens[0])
        down_token = token_by_outcome.get("down", tokens[1])

        start_dt = datetime.fromtimestamp(start_epoch, tz=timezone.utc)
        end_dt = _parse_dt(market.get("endDate")) or datetime.fromtimestamp(
            start_epoch + WINDOW_SECONDS, tz=timezone.utc
        )
        strike = _extract_strike(event, market)
        self.last_error = None
        return MarketWindow(
            slug=slug,
            title=event.get("title") or market.get("question") or slug,
            condition_id=market.get("conditionId", ""),
            up_token_id=str(up_token),
            down_token_id=str(down_token),
            window_start=start_dt,
            window_end=end_dt,
            tick_size=float(market.get("orderPriceMinTickSize") or 0.001),
            min_order_size=float(market.get("orderMinSize") or 5.0),
            neg_risk=bool(market.get("negRisk", False)),
            strike=strike,
            strike_source="metadata" if strike is not None else "none",
        )

    async def fetch_outcome(self, start_epoch: int) -> Optional[str]:
        """The RESOLVED outcome ("UP" | "DOWN") of a PAST window, from
        the Gamma event's published resolution — or None when the
        market is not decisively resolved yet or cannot be read.

        Settlement recovery (bot.py) uses this to book windows the bot
        missed while it was down. The published resolution IS the
        market's settlement: per the event description it resolves
        "Up" iff the Chainlink BTC/USD 60-second TWAP over the window
        is >= the price at the beginning of the window — the same
        comparison the bot makes live (final spot vs strike), with
        the official TWAP print standing in for the bot's snapshot.

        Decisive means: the market is closed and outcomePrices holds
        exactly one winner (>= 0.999) with every other price ~0.
        Anything else — unresolved, ambiguous, malformed, network
        failure — returns None and the caller leaves the window
        unbooked rather than guess."""
        slug = f"btc-updown-15m-{start_epoch}"
        url = f"{GAMMA_HOST}/events"
        try:
            async with httpx.AsyncClient(
                    timeout=self._timeout,
                    verify=netutil.httpx_verify()) as client:
                resp = await client.get(url, params={"slug": slug})
                resp.raise_for_status()
                events = resp.json()
        except Exception as exc:  # network hiccup — caller retries next start
            log.warning("Gamma outcome lookup failed for %s: %s", slug, exc)
            return None
        if not events:
            return None
        markets = events[0].get("markets") or []
        if not markets:
            return None
        market = markets[0]
        if not market.get("closed"):
            return None
        outcomes = [str(o).lower()
                    for o in _as_list(market.get("outcomes"))]
        raw_prices = _as_list(market.get("outcomePrices"))
        if len(outcomes) < 2 or len(raw_prices) != len(outcomes):
            return None
        try:
            prices = [float(p) for p in raw_prices]
        except (TypeError, ValueError):
            return None
        winners = [i for i, p in enumerate(prices) if p >= 0.999]
        if len(winners) != 1:
            return None
        if any(p > 0.001 for i, p in enumerate(prices)
               if i != winners[0]):
            return None
        name = outcomes[winners[0]]
        if name == "up":
            return "UP"
        if name == "down":
            return "DOWN"
        return None

    async def current_window(self) -> Optional[MarketWindow]:
        """The window we should be trading right now: the one whose
        [start, end) contains now.

        Until 2026-10-21 this fell FORWARD to the next window when
        the current one was missing — which opened a window up to
        ~10 minutes BEFORE its start (observed 2026-10-21 03:05 UTC:
        the 03:15 window opened at 03:05, strike snapshotted from
        the wrong moment, the missing 03:00 window silently skipped).
        A future window is never tradeable now; a not-yet-published
        current window is a job for the retry loop, not for opening
        the wrong market early."""
        now = time.time()
        for offset in (0, WINDOW_SECONDS):
            window = await self.fetch_window(window_start_epoch(now) + offset)
            if window is not None \
                    and window.window_start_ts <= now < window.window_end_ts:
                return window
        return None

    async def current_window_with_retry(
            self,
            deadline_seconds: float = DISCOVERY_RETRY_DEADLINE_SECONDS,
            initial_delay: float = DISCOVERY_RETRY_INITIAL_DELAY,
            max_delay: float = DISCOVERY_RETRY_MAX_DELAY,
            _now=time.time, _sleep=asyncio.sleep) -> Optional[MarketWindow]:
        """current_window() with bounded backoff retry: attempts at
        ~0, +2, +6, +14, +29, +44, ... seconds until the deadline
        (~90 s by default — the first tenth of the window), then
        gives up and returns None so the caller fails closed with a
        clear discovery_status event (the bot's main loop keeps
        retrying on its slower cadence afterwards; a window that
        appears mid-window still opens, it just opens late).

        The deadline is deliberately far inside the 240 s late-entry
        cutoff: discovery recovering at +90 s still leaves the
        strategy ~13.5 minutes; nothing here extends entries later
        into a window than the existing guards allow."""
        deadline = _now() + deadline_seconds
        delay = initial_delay
        attempt = 0
        while True:
            attempt += 1
            window = await self.current_window()
            if window is not None:
                if attempt > 1:
                    log.info("Discovery: window %s found on attempt "
                             "%d (reason before: %s)",
                             window.slug, attempt, self.last_error)
                return window
            remaining = deadline - _now()
            if remaining <= 0:
                log.warning("Discovery: no window after %d attempt(s) "
                            "over %.0fs — last failure: %s",
                            attempt, deadline_seconds, self.last_error)
                return None
            await _sleep(min(delay, remaining))
            delay = min(delay * 2, max_delay)
