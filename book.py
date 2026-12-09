"""
book.py — Live L2 order-book cache for the two legs (Up / Down) of the
current 15-minute market, fed by a streaming WebSocket.

Data-source note (Polymarket US pivot):
  * The operator's *execution* venue is Polymarket US (see execution.py).
  * This module streams the **global** Polymarket CLOB market channel
    (public, no auth) because it is a reliable, always-on public reference
    book for the identical product (same 15m BTC Up/Down design, same
    Chainlink settlement). It drives the DRY-RUN simulation.
  * TODO (live US): Polymarket US exposes its own market WebSocket
    (wss://api.polymarket.us/v1/ws/markets per docs.polymarket.us) keyed by
    market slug rather than token id, with YES-side pricing semantics.
    When the US adapter is finished, point this cache at that channel (or
    run both) so simulated and live books cannot diverge unnoticed.

Global CLOB market channel facts (verified):
  * URL: wss://ws-subscriptions-clob.polymarket.com/ws/market
  * Subscribe: {"assets_ids": [...], "type": "market"}
  * Server expects a text "PING" every ~10s; replies "PONG".
  * Messages: "book" (full snapshot), "price_change" (level updates with
    best_bid/best_ask), "last_trade_price", "tick_size_change".
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import time
from typing import Dict, Optional, Tuple

import httpx
import websockets

import netutil  # noqa: F401 — sanitizes NO_PROXY for the REST fallback's httpx

log = logging.getLogger("book")

CLOB_WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"

# --- REST fallback (engages when the WebSocket path keeps failing) -----------
# Same rationale as feed.py: some egress proxies corrupt WebSocket upgrades,
# so after WS_FAIL_THRESHOLD consecutive no-data WS failures the book cache
# is maintained by polling the global CLOB REST /book endpoint (the same
# public book the WS streams — and the documented dry-run stand-in for the
# US book) for REST_CYCLE_SECONDS, then the WebSocket is retried.
CLOB_REST_BOOK = "https://clob.polymarket.com/book"
WS_FAIL_THRESHOLD = 3
REST_POLL_SECONDS = 1.0
REST_CYCLE_SECONDS = 120.0


def _connect_kwargs() -> dict:
    """websockets >= 13 can route through env proxies (proxy=True)."""
    try:
        if "proxy" in inspect.signature(websockets.connect).parameters:
            return {"proxy": True}
    except (ValueError, TypeError):
        pass
    return {}


class OrderBook:
    """One token's L2 book: price -> size maps for bids and asks."""

    def __init__(self, asset_id: str):
        self.asset_id = asset_id
        self.bids: Dict[float, float] = {}
        self.asks: Dict[float, float] = {}
        self.last_update_ts: float = 0.0
        # Optional change listener fn(book) — set by BookCache when a
        # consumer (the realistic fill simulator's snapshot history)
        # needs every applied state, not just the latest.
        self._listener = None

    def _notify(self) -> None:
        cb = self._listener
        if cb is not None:
            try:
                cb(self)
            except Exception:
                pass

    # -- ingestion -----------------------------------------------------------
    def apply_snapshot(self, bids: list, asks: list) -> None:
        self.bids = {float(l["price"]): float(l["size"]) for l in bids if float(l["size"]) > 0}
        self.asks = {float(l["price"]): float(l["size"]) for l in asks if float(l["size"]) > 0}
        self.last_update_ts = time.time()
        self._notify()

    def apply_change(self, price: float, size: float, side: str) -> None:
        book = self.bids if side.upper() == "BUY" else self.asks
        if size <= 0:
            book.pop(price, None)
        else:
            book[price] = size
        self.last_update_ts = time.time()
        self._notify()

    # -- queries ---------------------------------------------------------------
    def best_bid(self) -> Optional[Tuple[float, float]]:
        if not self.bids:
            return None
        p = max(self.bids)
        return p, self.bids[p]

    def best_ask(self) -> Optional[Tuple[float, float]]:
        if not self.asks:
            return None
        p = min(self.asks)
        return p, self.asks[p]

    def walk(self, side: str, limit_price: float, want_shares: float):
        """Simulate taking liquidity up to `limit_price`.
        side="BUY" consumes asks with price <= limit; side="SELL" consumes
        bids with price >= limit. Returns (filled_shares, vwap, levels_used).
        Does NOT mutate the book (the venue/WS remains the source of truth;
        the next snapshot or price_change resyncs us)."""
        if side == "BUY":
            levels = sorted((p, s) for p, s in self.asks.items() if p <= limit_price)
        else:
            levels = sorted(
                ((p, s) for p, s in self.bids.items() if p >= limit_price), reverse=True
            )
        filled = 0.0
        cost = 0.0
        used = 0
        for price, size in levels:
            take = min(size, want_shares - filled)
            if take <= 0:
                break
            filled += take
            cost += take * price
            used += 1
            if filled >= want_shares:
                break
        vwap = (cost / filled) if filled > 0 else 0.0
        return filled, vwap, used

    def age_seconds(self) -> float:
        return time.time() - self.last_update_ts if self.last_update_ts else float("inf")


class BookCache:
    """Books for the current window's two tokens."""

    def __init__(self):
        self.books: Dict[str, OrderBook] = {}
        # Optional fn(book) invoked after every applied snapshot /
        # change on every book in this cache (see OrderBook._listener).
        self.snapshot_listener = None

    def register(self, asset_id: str) -> OrderBook:
        if asset_id not in self.books:
            book = OrderBook(asset_id)
            book._listener = lambda b: (
                self.snapshot_listener(b)
                if self.snapshot_listener is not None else None)
            self.books[asset_id] = book
        return self.books[asset_id]

    def get(self, asset_id: str) -> Optional[OrderBook]:
        return self.books.get(asset_id)

    def handle_message(self, msg: dict) -> None:
        event_type = msg.get("event_type")
        asset_id = msg.get("asset_id")
        if event_type == "book" and asset_id:
            self.register(asset_id).apply_snapshot(msg.get("bids", []), msg.get("asks", []))
        elif event_type == "price_change":
            for change in msg.get("price_changes", []):
                aid = change.get("asset_id")
                if not aid:
                    continue
                self.register(aid).apply_change(
                    float(change["price"]), float(change["size"]), change["side"]
                )
        # last_trade_price / tick_size_change: informational only here.


class MarketBookFeed:
    """Maintains the BookCache from the streaming channel, with
    auto-reconnect (exponential backoff) and the required PING heartbeat."""

    def __init__(self, cache: BookCache):
        self.cache = cache
        self._asset_ids: list[str] = []
        self._ws = None
        self._stop = asyncio.Event()
        self._session_got_data = False  # current WS session delivered >= 1 message
        self.rest_active = False        # True while the REST fallback is polling
        # Optional transition callback: fn(state, detail) with state in
        # {"ws", "rest-fallback", "ws-retry"} — wired to reporting by bot.py.
        self.status_callback = None

    def _notify(self, state: str, detail: str = "") -> None:
        cb = self.status_callback
        if cb is not None:
            try:
                cb(state, detail)
            except Exception:
                pass

    async def set_assets(self, asset_ids: list[str]) -> None:
        """Point the feed at a new window's tokens (forces a reconnect so
        the fresh subscription gets full snapshots)."""
        if list(asset_ids) == self._asset_ids:
            return
        self._asset_ids = list(asset_ids)
        for aid in self._asset_ids:
            self.cache.register(aid)
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass

    async def stop(self) -> None:
        self._stop.set()
        if self._ws is not None:
            try:
                await self._ws.close()
            except Exception:
                pass

    async def run(self) -> None:
        backoff = 1.0
        failures = 0  # consecutive WS sessions that delivered NO data
        while not self._stop.is_set():
            if not self._asset_ids:
                await asyncio.sleep(0.5)
                continue
            self._session_got_data = False
            try:
                async with websockets.connect(CLOB_WS_URL, **_connect_kwargs()) as ws:
                    self._ws = ws
                    await ws.send(json.dumps({"assets_ids": self._asset_ids, "type": "market"}))
                    log.info("Book feed subscribed: %s", self._asset_ids)
                    self._notify("ws", "CLOB WebSocket subscribed")
                    backoff = 1.0
                    ping_task = asyncio.create_task(self._ping_loop(ws))
                    try:
                        async for raw in ws:
                            if raw == "PONG":
                                continue
                            self._session_got_data = True
                            try:
                                payload = json.loads(raw)
                            except (TypeError, json.JSONDecodeError):
                                continue
                            messages = payload if isinstance(payload, list) else [payload]
                            for msg in messages:
                                if isinstance(msg, dict):
                                    self.cache.handle_message(msg)
                    finally:
                        ping_task.cancel()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if self._session_got_data:
                    failures = 0  # a working session dropped — not a dead path
                else:
                    failures += 1
                if failures >= WS_FAIL_THRESHOLD:
                    log.warning(
                        "Book feed: %d consecutive WebSocket failures (%s) — "
                        "engaging REST fallback polling", failures, exc)
                    self._notify("rest-fallback",
                                 f"{failures} consecutive WS failures: {exc}")
                    failures = 0
                    backoff = 1.0
                    await self._rest_poll_cycle()
                    continue
                log.warning("Book feed dropped (%s); reconnecting in %.0fs", exc, backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 30.0)
            finally:
                self._ws = None

    async def _rest_poll_cycle(self) -> None:
        """Poll the CLOB REST /book endpoint for every subscribed token
        ~1x/sec for REST_CYCLE_SECONDS, applying each response as a full
        snapshot to the cache, then return so run() retries the WS."""
        self.rest_active = True
        log.info("Book feed REST fallback ACTIVE: CLOB REST /book for %d tokens, "
                 "%.0fs polls for %.0fs, then WebSocket retry",
                 len(self._asset_ids), REST_POLL_SECONDS, REST_CYCLE_SECONDS)
        deadline = time.time() + REST_CYCLE_SECONDS
        errors = 0
        try:
            async with httpx.AsyncClient(
                    timeout=5.0, verify=netutil.httpx_verify()) as client:
                while not self._stop.is_set() and time.time() < deadline:
                    if not self._asset_ids:
                        break  # window rolled; run() will re-enter with new ids
                    for asset_id in list(self._asset_ids):
                        try:
                            resp = await client.get(
                                CLOB_REST_BOOK, params={"token_id": asset_id},
                                headers={"User-Agent": "polymarket-bot/1.0"})
                            resp.raise_for_status()
                            data = resp.json()
                            self.cache.register(asset_id).apply_snapshot(
                                data.get("bids", []), data.get("asks", []))
                            errors = 0
                        except Exception as exc:
                            errors += 1
                            if errors == 1 or errors % 10 == 0:
                                log.warning("Book REST poll failed for %s... (%s)",
                                            asset_id[:12], exc)
                    await asyncio.sleep(REST_POLL_SECONDS)
        finally:
            self.rest_active = False
            log.info("Book feed REST fallback cycle ended; retrying WebSocket")
            self._notify("ws-retry", "REST fallback cycle ended")

    @staticmethod
    async def _ping_loop(ws) -> None:
        try:
            while True:
                await asyncio.sleep(10)
                await ws.send("PING")
        except (asyncio.CancelledError, Exception):
            return
