"""
feed.py — Fast external BTC spot feed (the "correlation engine" input).

Settlement truth for these markets is the **Chainlink BTC/USD** feed
(Polymarket US settles its 15m BTC Up/Down markets on Chainlink, with a
60-second TWAP at the window endpoints on the global venue). We cannot
practically consume Chainlink's institutional data stream at retail, so
this bot uses a major exchange spot feed as a high-speed proxy:

  * Primary: Coinbase WebSocket `ticker` channel for BTC-USD
    (wss://ws-feed.exchange.coinbase.com — public, no key needed).
  * Fallback (config SPOT_FEED=binance): Binance BTCUSDT trade stream.

Coinbase spot tracks Chainlink BTC/USD to within a few basis points in
normal conditions; the residual basis risk is noted in the README and is
one reason the strategy demands a minimum edge before trading.

Provides:
  * latest()            — most recent (price, ts)
  * sigma_per_second()  — rolling realized volatility per sqrt(second),
                          estimated from ~1s log returns over
                          VOL_WINDOW_SECONDS; used as sigma in the
                          fair-value diffusion (strategy.py).
  * momentum_z()        — z-score of the spot move over the momentum
                          lookback: ln(S/S0) / (sigma * sqrt(dt)).
                          +1 means "one sigma of upward drift recently";
                          consumed by the greed scaler (greed.py).
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import statistics
import time
from collections import deque
from typing import Deque, Optional, Tuple

import httpx
import websockets

import netutil  # noqa: F401 — sanitizes NO_PROXY for the REST fallback's httpx
from book import _connect_kwargs

log = logging.getLogger("feed")

COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"
BINANCE_WS = "wss://stream.binance.com:9443/ws/btcusdt@trade"

# --- REST fallback (engages when the WebSocket path keeps failing) -----------
# Some networks (notably the operator's VM, whose egress proxy corrupts WebSocket
# upgrade headers: "InvalidUpgrade: invalid Connection header: close")
# cannot sustain these WS feeds at all. After WS_FAIL_THRESHOLD consecutive
# connection failures that delivered no data, the feed switches to REST
# polling for REST_CYCLE_SECONDS, then retries the WebSocket (which stays
# the primary source wherever it works).
WS_FAIL_THRESHOLD = 3
REST_POLL_SECONDS = 1.0
REST_CYCLE_SECONDS = 120.0

COINBASE_REST_TICKER = "https://api.exchange.coinbase.com/products/BTC-USD/ticker"
BINANCE_REST_TICKER = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"


class SpotFeed:
    def __init__(self, source: str = "coinbase", vol_window_seconds: int = 300,
                 fallback_sigma_per_sec: float = 0.00012):
        self.source = source
        self.vol_window_seconds = vol_window_seconds
        self.fallback_sigma = fallback_sigma_per_sec
        self._samples: Deque[Tuple[float, float]] = deque(maxlen=20000)
        self._stop = asyncio.Event()
        self._session_got_data = False   # current WS session delivered >= 1 tick
        self.rest_active = False         # True while the REST fallback is polling
        # Optional transition callback: fn(state, detail) with state in
        # {"ws", "rest-fallback", "ws-retry"} — wired to reporting by bot.py.
        self.status_callback = None
        # Optional per-tick callback: fn(source, ts, price) for every
        # accepted tick — wired to the Phase 0 recorder by bot.py.
        # Must never raise or block; _add guards the call.
        self.tick_callback = None

    def _notify(self, state: str, detail: str = "") -> None:
        cb = self.status_callback
        if cb is not None:
            try:
                cb(state, detail)
            except Exception:
                pass

    # -- data access -----------------------------------------------------------
    def _add(self, ts: float, price: float) -> None:
        if price > 0:
            self._samples.append((ts, price))
            self._session_got_data = True
            cb = self.tick_callback
            if cb is not None:
                try:
                    cb(self.source, ts, price)
                except Exception:
                    pass

    def latest(self) -> Optional[Tuple[float, float]]:
        if not self._samples:
            return None
        ts, price = self._samples[-1]
        return price, ts

    def age_seconds(self) -> float:
        if not self._samples:
            return float("inf")
        return time.time() - self._samples[-1][0]

    def price_at_or_before(self, ts: float) -> Optional[float]:
        for s_ts, s_price in reversed(self._samples):
            if s_ts <= ts:
                return s_price
        return None

    # -- volatility / momentum ---------------------------------------------------
    def sigma_per_second(self) -> float:
        """Realized vol per sqrt(second) from recent ~1s log returns.

        For consecutive samples (t1,p1),(t2,p2) with dt = t2-t1, the
        per-second-normalized return r = ln(p2/p1)/sqrt(dt) has (under a
        diffusion) standard deviation ~= sigma. We take the sample stdev
        of r over the trailing window. Falls back to a sane constant until
        enough samples exist (BTC per-second sigma is typically ~1e-4)."""
        if len(self._samples) < 20:
            return self.fallback_sigma
        cutoff = time.time() - self.vol_window_seconds
        pts = [(t, p) for (t, p) in self._samples if t >= cutoff]
        if len(pts) < 20:
            pts = list(self._samples)[-600:]
        rs: list[float] = []
        for (t1, p1), (t2, p2) in zip(pts, pts[1:]):
            dt = t2 - t1
            if 0.05 <= dt <= 5.0 and p1 > 0 and p2 > 0:
                rs.append(math.log(p2 / p1) / math.sqrt(dt))
        if len(rs) < 10:
            return self.fallback_sigma
        sd = statistics.pstdev(rs)
        return sd if sd > 0 else self.fallback_sigma

    def momentum_z(self, lookback_seconds: int = 30) -> float:
        """Z-score of recent drift: ln(S_now / S_then) / (sigma*sqrt(dt)).
        Positive = upward momentum. Clamped to [-4, 4] for sanity."""
        if len(self._samples) < 5:
            return 0.0
        now_ts = self._samples[-1][0]
        p_now = self._samples[-1][1]
        p_then = self.price_at_or_before(now_ts - lookback_seconds)
        if p_then is None or p_then <= 0:
            return 0.0
        dt = max(1.0, now_ts - (now_ts - lookback_seconds))
        sigma = self.sigma_per_second()
        if sigma <= 0:
            return 0.0
        z = math.log(p_now / p_then) / (sigma * math.sqrt(lookback_seconds))
        return max(-4.0, min(4.0, z))

    # -- streaming -----------------------------------------------------------------
    async def stop(self) -> None:
        self._stop.set()

    async def run(self) -> None:
        backoff = 1.0
        failures = 0  # consecutive WS sessions that delivered NO data
        while not self._stop.is_set():
            self._session_got_data = False
            try:
                if self.source == "binance":
                    await self._run_binance()
                else:
                    await self._run_coinbase()
                backoff = 1.0
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._session_got_data:
                    failures = 0  # a working session dropped — not a dead path
                else:
                    failures += 1
                if failures >= WS_FAIL_THRESHOLD:
                    log.warning(
                        "Spot feed (%s): %d consecutive WebSocket failures (%s) — "
                        "engaging REST fallback polling", self.source, failures, exc)
                    self._notify("rest-fallback",
                                 f"{failures} consecutive WS failures: {exc}")
                    failures = 0
                    backoff = 1.0
                    await self._rest_poll_cycle()
                    continue
                log.warning("Spot feed (%s) dropped (%s); reconnecting in %.0fs",
                            self.source, exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)

    async def _rest_poll_cycle(self) -> None:
        """Poll the exchange REST ticker ~1x/sec for REST_CYCLE_SECONDS,
        feeding the same sample buffer the WS path feeds (so vol/momentum
        keep working), then return so run() retries the WebSocket."""
        url = BINANCE_REST_TICKER if self.source == "binance" else COINBASE_REST_TICKER
        label = "Binance" if self.source == "binance" else "Coinbase"
        self.rest_active = True
        log.info("Spot feed REST fallback ACTIVE: %s REST ticker, %.0fs polls "
                 "for %.0fs, then WebSocket retry", label, REST_POLL_SECONDS,
                 REST_CYCLE_SECONDS)
        deadline = time.time() + REST_CYCLE_SECONDS
        errors = 0
        try:
            async with httpx.AsyncClient(
                    timeout=5.0, verify=netutil.httpx_verify()) as client:
                while not self._stop.is_set() and time.time() < deadline:
                    try:
                        resp = await client.get(
                            url, headers={"User-Agent": "polymarket-bot/1.0"})
                        resp.raise_for_status()
                        price = float(resp.json()["price"])
                        self._add(time.time(), price)
                        errors = 0
                    except Exception as exc:
                        errors += 1
                        if errors == 1 or errors % 10 == 0:
                            log.warning("Spot REST poll failed (%s)", exc)
                    await asyncio.sleep(REST_POLL_SECONDS)
        finally:
            self.rest_active = False
            log.info("Spot feed REST fallback cycle ended; retrying WebSocket")
            self._notify("ws-retry", "REST fallback cycle ended")

    async def _run_coinbase(self) -> None:
        async with websockets.connect(COINBASE_WS, **_connect_kwargs()) as ws:
            await ws.send(json.dumps({
                "type": "subscribe",
                "product_ids": ["BTC-USD"],
                "channels": ["ticker"],
            }))
            log.info("Spot feed connected: Coinbase BTC-USD ticker")
            self._notify("ws", "Coinbase WebSocket connected")
            async for raw in ws:
                if self._stop.is_set():
                    return
                try:
                    msg = json.loads(raw)
                except (TypeError, json.JSONDecodeError):
                    continue
                if msg.get("type") == "ticker" and msg.get("price"):
                    self._add(time.time(), float(msg["price"]))

    async def _run_binance(self) -> None:
        async with websockets.connect(BINANCE_WS, **_connect_kwargs()) as ws:
            log.info("Spot feed connected: Binance BTCUSDT trades")
            self._notify("ws", "Binance WebSocket connected")
            async for raw in ws:
                if self._stop.is_set():
                    return
                try:
                    msg = json.loads(raw)
                except (TypeError, json.JSONDecodeError):
                    continue
                if msg.get("p"):
                    ts = (msg.get("T") or time.time() * 1000) / 1000.0
                    self._add(ts, float(msg["p"]))
