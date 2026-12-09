"""
tape.py — Market-wide trade tape capture for Polymarket US
(BUILD TASK C, 2026-12-08; NOT yet wired into bot.py — see
RECORDER_BUILD_REPORT.md for the assembly hook points).

WHY: every flow question the research program has raised (is the
mispricing flow-driven? who is on the other side of the quoter's
refresh?) was unanswerable because the recorder captured only the
bot's OWN orders (the `order` stream) and book snapshots. The flow
study (20261208-flow-dynamics) died on exactly this: "no market
trade tape exists in the recorder."

THE SOURCE EXISTS — via WebSocket, not REST. Part 1 of the build
task established, from the installed polymarket_us SDK and a live
read-only probe (2026-12-08 22:37Z, market
cpc-btc-updown-15m-2026-12-08-2230z):

  * No REST market-trades endpoint exists. The complete endpoint
    inventory of the SDK's resources is: markets (list / retrieve /
    retrieve_by_slug / book / bbo / settlement), events, search,
    series, sports, account balances, orders (account), portfolio
    positions/activities (ACCOUNT-scoped), and /v1/rfqs/trades
    (the account's own RFQ executions). Nothing returns another
    participant's fills over REST.
  * The markets WebSocket DOES carry them:
    `MarketsWebSocket.subscribe_trades(request_id, market_slugs)`
    -> SUBSCRIPTION_TYPE_TRADE on wss://api.polymarket.us/v1/ws/markets,
    authenticated with the same Ed25519 signed headers as REST.
    The subscription is BY MARKET SLUG on the markets channel —
    the private channel (orders/positions/account) is a separate
    socket — and each print names BOTH counterparties' sides.
    The probe received live prints for a market the bot was flat
    in, within seconds. Wire shape (verified live; the SDK's
    TypedDict is a subset — id/state/outcomeSide/action ride along):

      {"requestId": ..., "subscriptionType": "SUBSCRIPTION_TYPE_TRADE",
       "trade": {"marketSlug": "cpc-btc-updown-15m-...",
                 "price": {"value": "0.9500", "currency": "USD"},
                 "quantity": {"value": "1.1000", "currency": "USD"},
                 "tradeTime": "2026-12-08T22:37:44.289536071Z",
                 "maker": {"side": "ORDER_SIDE_BUY",
                           "intent": "ORDER_INTENT_BUY_LONG",
                           "outcomeSide": "OUTCOME_SIDE_YES",
                           "action": "ORDER_ACTION_BUY"},
                 "taker": {"side": "ORDER_SIDE_SELL",
                           "intent": "ORDER_INTENT_UNDEFINED",
                           "outcomeSide": "OUTCOME_SIDE_UNSPECIFIED",
                           "action": "ORDER_ACTION_UNSPECIFIED"},
                 "id": "E72JC7R0Q68A", "state": "TRADE_STATE_NEW"}}

    Caveat for consumers: the TAKER side is often UNSPECIFIED in
    the prints observed; the maker's outcomeSide is the reliable
    leg identifier. Aggressor inference should key off the maker
    side + price vs the prevailing book, not the taker fields.

DESIGN (mirrors recorder.py's rules, deliberately):
  * Producers never block: the WS callback only normalizes and
    does a non-blocking queue put; a single writer thread owns
    all file IO. Overflow drops and counts, never stalls.
  * Same durability policy as recorder.py: plain-JSONL segments
    `tape-{seq:06d}.jsonl` under `data/YYYY-MM-DD/` (UTC), flush
    AND fsync every `flush_records` records or `flush_interval`
    seconds, rotation at `segment_max_bytes`, closed segments
    gzip-compressed in place (temp + fsync + atomic rename), and
    leftover plain segments from a dead process are compressed
    at start. A hard kill loses at most ~2 s of prints.
  * The transport is injected (`ws_factory`) so tests drive the
    recorder with a fake socket; production wiring passes a
    factory building the SDK's MarketsWebSocket from the bot's
    configured credentials.
  * Reconnect is this module's job: the run loop rebuilds the
    socket with bounded backoff and resubscribes the current
    market. Window rolls are pushed in via `set_market()` by the
    host (bot._setup_window at assembly time).
"""

from __future__ import annotations

import asyncio
import gzip
import json
import logging
import os
import queue
import re
import shutil
import threading
import time
from datetime import datetime, timezone
from typing import Callable, Optional

log = logging.getLogger("tape")

_SEGMENT_RE = re.compile(r"^tape-(\d{6})\.jsonl(\.gz)?$")


def _utc_day(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _amount(raw) -> Optional[float]:
    """Venue Amount ({value, currency} dict, bare string, or number)
    -> float, or None when unparseable. Mirrors usbook._levels'
    defensive parsing."""
    try:
        if isinstance(raw, dict):
            raw = raw.get("value")
        if raw is None:
            return None
        return float(raw)
    except (TypeError, ValueError):
        return None


def _side(raw) -> dict:
    raw = raw if isinstance(raw, dict) else {}
    return {
        "side": raw.get("side"),
        "intent": raw.get("intent"),
        "outcome_side": raw.get("outcomeSide"),
        "action": raw.get("action"),
    }


def normalize_trade_message(msg, recv_ts: Optional[float] = None) -> Optional[dict]:
    """One SUBSCRIPTION_TYPE_TRADE wire message -> one tape record,
    or None when the message carries no usable trade payload.

    The record keeps the venue's own fields (price/quantity as
    floats parsed from the Amount envelopes, the venue tradeTime
    string verbatim, both counterparties) plus the local receive
    timestamp and the raw message for full fidelity."""
    if not isinstance(msg, dict):
        return None
    trade = msg.get("trade")
    if not isinstance(trade, dict):
        return None
    slug = trade.get("marketSlug")
    price = _amount(trade.get("price"))
    quantity = _amount(trade.get("quantity"))
    if not slug or price is None or quantity is None:
        return None
    return {
        "ts": recv_ts if recv_ts is not None else time.time(),
        "kind": "tape",
        "source": "polymarket_us_ws",
        "derived": False,
        "market_slug": slug,
        "trade_id": trade.get("id"),
        "state": trade.get("state"),
        "price": price,
        "quantity": quantity,
        "trade_time": trade.get("tradeTime"),
        "maker": _side(trade.get("maker")),
        "taker": _side(trade.get("taker")),
        "raw": msg,
    }


class _Segment:
    __slots__ = ("fh", "path", "day_dir", "nbytes")

    def __init__(self, fh, path: str, day_dir: str):
        self.fh = fh
        self.path = path
        self.day_dir = day_dir
        self.nbytes = 0


class _SegmentWriter:
    """Single-kind segment writer: the recorder.py durability
    policy (see module docstring) specialized to the tape stream.
    All file IO happens on the writer thread; `offer()` is the
    only producer entry point and never blocks."""

    def __init__(self, root: str = "data", queue_max: int = 10000,
                 flush_records: int = 50, flush_interval: float = 2.0,
                 segment_max_bytes: int = 8 * 1024 * 1024):
        self.root = root
        self.queue_max = max(1, int(queue_max))
        self.flush_records = max(1, int(flush_records))
        self.flush_interval = max(0.05, float(flush_interval))
        self.segment_max_bytes = max(1024, int(segment_max_bytes))
        self._queue: "queue.Queue[Optional[dict]]" = queue.Queue(
            maxsize=self.queue_max)
        self._thread: Optional[threading.Thread] = None
        self._segments: dict[str, _Segment] = {}
        self.dropped = 0
        self.written = 0
        self.errors = 0
        self.flushes = 0

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._writer_loop, name="tape-writer", daemon=True)
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        if self._thread is None:
            return
        try:
            self._queue.put(None, timeout=timeout)
        except queue.Full:
            log.warning("Tape writer stop: queue full, drain abandoned "
                        "(%d dropped total)", self.dropped)
        self._thread.join(timeout=timeout)
        self._thread = None

    def offer(self, record: dict) -> bool:
        if self._thread is None:
            return False
        try:
            self._queue.put_nowait(record)
            return True
        except queue.Full:
            self.dropped += 1
            if self.dropped == 1 or self.dropped % 1000 == 0:
                log.warning("Tape queue full — dropped %d prints so far "
                            "(capture has gaps; capture never blocks)",
                            self.dropped)
            return False

    # ---------------------------------------------------------- segments
    def _next_seq(self, day_dir: str) -> int:
        seq = 0
        try:
            names = os.listdir(day_dir)
        except OSError:
            return 1
        for name in names:
            m = _SEGMENT_RE.match(name)
            if m:
                seq = max(seq, int(m.group(1)))
        return seq + 1

    def _segment_for(self, day: str) -> _Segment:
        seg = self._segments.get(day)
        if seg is None:
            day_dir = os.path.join(self.root, day)
            os.makedirs(day_dir, exist_ok=True)
            seq = self._next_seq(day_dir)
            path = os.path.join(day_dir, f"tape-{seq:06d}.jsonl")
            fh = open(path, "wb")
            _fsync_dir(day_dir)
            seg = _Segment(fh, path, day_dir)
            self._segments[day] = seg
        return seg

    def _flush_all(self) -> None:
        for seg in self._segments.values():
            seg.fh.flush()
            os.fsync(seg.fh.fileno())
        self.flushes += 1

    def _compress_segment(self, seg: _Segment) -> None:
        tmp = seg.path + ".gz.tmp"
        final = seg.path + ".gz"
        try:
            with open(seg.path, "rb") as src, open(tmp, "wb") as raw:
                gz = gzip.GzipFile(filename="", mode="wb",
                                   fileobj=raw, mtime=0)
                try:
                    shutil.copyfileobj(src, gz, 256 * 1024)
                finally:
                    gz.close()
                raw.flush()
                os.fsync(raw.fileno())
            os.replace(tmp, final)
            _fsync_dir(seg.day_dir)
            os.unlink(seg.path)
            _fsync_dir(seg.day_dir)
        except Exception as exc:
            self.errors += 1
            log.error("Tape segment compression failed (plain segment "
                      "kept): %s: %s", seg.path, exc)
            try:
                if os.path.exists(tmp):
                    os.unlink(tmp)
            except OSError:
                pass

    def _close_segment(self, day: str) -> None:
        seg = self._segments.pop(day, None)
        if seg is None:
            return
        try:
            seg.fh.flush()
            os.fsync(seg.fh.fileno())
            seg.fh.close()
        except Exception:
            pass
        self._compress_segment(seg)

    def _compress_leftovers(self) -> None:
        try:
            days = sorted(os.listdir(self.root))
        except OSError:
            return
        for day in days:
            day_dir = os.path.join(self.root, day)
            if not os.path.isdir(day_dir):
                continue
            for name in sorted(os.listdir(day_dir)):
                m = _SEGMENT_RE.match(name)
                if m and not m.group(2):
                    seg = _Segment(None, os.path.join(day_dir, name),
                                   day_dir)
                    self._compress_segment(seg)

    # ------------------------------------------------------------ writer
    def _writer_loop(self) -> None:
        try:
            self._compress_leftovers()
        except Exception as exc:
            log.error("Tape leftover compression failed: %s", exc)
        since_flush = 0
        dirty = False
        last_flush = time.monotonic()
        while True:
            try:
                item = self._queue.get(timeout=self.flush_interval)
            except queue.Empty:
                item = _TIMEOUT
            if item is None:
                break
            if item is not _TIMEOUT:
                try:
                    ts = float(item.get("ts") or time.time())
                    line = json.dumps(item, separators=(",", ":"),
                                      sort_keys=True, default=str)
                    data = (line + "\n").encode("utf-8")
                    day = _utc_day(ts)
                    seg = self._segment_for(day)
                    seg.fh.write(data)
                    seg.nbytes += len(data)
                    self.written += 1
                    since_flush += 1
                    dirty = True
                    if seg.nbytes >= self.segment_max_bytes:
                        self._close_segment(day)
                except Exception as exc:
                    self.errors += 1
                    if self.errors == 1 or self.errors % 100 == 0:
                        log.error("Tape write failed (%d): %s",
                                  self.errors, exc)
            if dirty and (since_flush >= self.flush_records
                          or time.monotonic() - last_flush
                          >= self.flush_interval):
                try:
                    self._flush_all()
                except Exception as exc:
                    self.errors += 1
                    log.error("Tape flush failed (%d): %s",
                              self.errors, exc)
                since_flush = 0
                dirty = False
                last_flush = time.monotonic()
        for day in list(self._segments):
            self._close_segment(day)


class _Timeout:
    pass


_TIMEOUT = _Timeout()


def _sdk_ws_factory(cfg) -> Callable[[], object]:
    """Default transport factory: the SDK's MarketsWebSocket built
    from the bot's configured US credentials (lazy import so unit
    tests never touch the SDK)."""
    def factory():
        from polymarket_us.websocket.markets import MarketsWebSocket
        return MarketsWebSocket(key_id=cfg.us_api_key_id,
                                secret_key=cfg.us_secret_key)
    return factory


class TapeRecorder:
    """Subscribes the markets WebSocket's TRADE channel for the
    current window's venue slug and records every print.

    Host contract (bot.py at assembly time):
      tape = TapeRecorder(cfg, root=cfg.recorder_dir)
      task = asyncio.create_task(tape.run())     # in Bot.run
      tape.set_market(venue_slug)                # in Bot._setup_window
      await tape.stop()                          # in Bot.run's finally

    The transport is any object with the SDK socket's surface:
    .on(event, cb), await .connect(), await .subscribe_trades(id,
    slugs), await .close()."""

    def __init__(self, cfg=None, *, root: str = "data",
                 ws_factory: Optional[Callable[[], object]] = None,
                 enabled: bool = True,
                 queue_max: int = 10000,
                 flush_records: int = 50, flush_interval: float = 2.0,
                 segment_max_bytes: int = 8 * 1024 * 1024,
                 reconnect_initial: float = 1.0,
                 reconnect_max: float = 30.0):
        self.enabled = enabled
        self._ws_factory = ws_factory or (
            _sdk_ws_factory(cfg) if cfg is not None else None)
        self._writer = _SegmentWriter(
            root=root, queue_max=queue_max,
            flush_records=flush_records, flush_interval=flush_interval,
            segment_max_bytes=segment_max_bytes)
        self._reconnect_initial = max(0.1, float(reconnect_initial))
        self._reconnect_max = max(self._reconnect_initial,
                                  float(reconnect_max))
        self._market: Optional[str] = None
        self._ws = None
        self._stopped = False
        self._disconnected: Optional[asyncio.Event] = None
        self._sub_seq = 0
        self.received = 0
        self.malformed = 0
        self.reconnects = 0

    # ------------------------------------------------------------ host API
    def set_market(self, venue_slug: Optional[str]) -> None:
        """Point the tape at a new window's market. Safe to call
        before run() (the subscription happens on connect) or while
        connected (resubscribes immediately)."""
        if not venue_slug or venue_slug == self._market:
            return
        self._market = venue_slug
        ws = self._ws
        if ws is not None:
            self._sub_seq += 1
            request_id = f"tape-{self._sub_seq}"
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                return
            loop.create_task(self._subscribe(ws, request_id, venue_slug))

    async def _subscribe(self, ws, request_id: str, slug: str) -> None:
        try:
            await ws.subscribe_trades(request_id, [slug])
            log.info("Tape: subscribed TRADE for %s (%s)", slug, request_id)
        except Exception as exc:
            log.warning("Tape subscribe failed for %s: %s", slug, exc)
            self._signal_disconnect()

    def _signal_disconnect(self) -> None:
        if self._disconnected is not None:
            self._disconnected.set()

    # ------------------------------------------------------------ callbacks
    def _on_trade(self, msg) -> None:
        record = normalize_trade_message(msg)
        if record is None:
            self.malformed += 1
            return
        self.received += 1
        self._writer.offer(record)

    def _on_error(self, err) -> None:
        log.warning("Tape socket error: %s", err)
        self._signal_disconnect()

    # ------------------------------------------------------------ lifecycle
    async def run(self) -> None:
        """Connect / subscribe / supervise loop. Returns when
        stop() is called. Never raises for transport failures —
        a dead tape must not take the bot down; gaps are visible
        in `reconnects` and the writer's drop count."""
        if not self.enabled:
            return
        if self._ws_factory is None:
            log.error("Tape: no ws_factory and no cfg — tape disabled")
            return
        self._writer.start()
        backoff = self._reconnect_initial
        while not self._stopped:
            self._disconnected = asyncio.Event()
            ws = None
            try:
                ws = self._ws_factory()
                self._ws = ws
                ws.on("trade", self._on_trade)
                ws.on("error", self._on_error)
                ws.on("close", lambda: self._signal_disconnect())
                await ws.connect()
                backoff = self._reconnect_initial
                if self._market:
                    self._sub_seq += 1
                    await self._subscribe(
                        ws, f"tape-{self._sub_seq}", self._market)
                await self._disconnected.wait()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("Tape connection failed: %s", exc)
            finally:
                self._ws = None
                if ws is not None:
                    try:
                        await ws.close()
                    except Exception:
                        pass
            if self._stopped:
                break
            self.reconnects += 1
            log.info("Tape: reconnecting in %.1fs (reconnect #%d)",
                     backoff, self.reconnects)
            try:
                await asyncio.sleep(backoff)
            except asyncio.CancelledError:
                raise
            backoff = min(backoff * 2, self._reconnect_max)

    async def stop(self) -> None:
        self._stopped = True
        self._signal_disconnect()
        ws = self._ws
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass
        self._writer.stop()

    # ------------------------------------------------------------ stats
    @property
    def written(self) -> int:
        return self._writer.written

    @property
    def dropped(self) -> int:
        return self._writer.dropped
