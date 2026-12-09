"""
recorder.py — Append-only market-data capture (Prompt 01, Phase 0.1;
durability rework 2026-11-17).

WHY: every research question this bot has raised (are paper fills
realistic? is the calibration honest? what did the book look like when
the stop fired?) was unanswerable after the fact because the inputs
were never recorded. The recorder captures, under `data/YYYY-MM-DD/`
(UTC day), one stream per kind:

  * us_book   — every US venue book snapshot for the current window:
                BOTH legs at full depth, the local receive timestamp,
                and the venue's own `transactTime` when present.
  * spot      — every spot tick the SpotFeed accepts (the configured
                source: Coinbase or Binance), tagged with the source.
  * chainlink — Chainlink BTC/USD values IF a caller has them (the
                recorder supports the stream today and it simply
                stays empty until a source exists).
  * window    — window metadata at setup: slugs, token ids, strike
                and — critically — strike_source.
  * order     — every order the bot WOULD send (signal side, limit,
                size, reason), recorded at dispatch in both modes,
                filled or not.

ON-DISK FORMAT (2026-11-17 rework): each stream is a sequence of
SEGMENTS. The live segment is PLAIN JSONL — `{kind}-{seq:06d}.jsonl`
— and when a segment closes (size rotation, day rollover, clean
stop, or housekeeping at the next start) it is compressed in place
to `{kind}-{seq:06d}.jsonl.gz` (gzip of the identical bytes, via a
temp file + atomic rename; the plain file is removed only after the
.gz is durable). Readers (replay.py) read BOTH this format and the
pre-rework legacy format (a single `{kind}.jsonl.gz` per day).

WHY THE REWORK — the original design wrote gzipped streams through
`gzip.open(..., "ab")` and NEVER flushed or fsynced; files were only
closed on a clean `stop()`. Three consequences, all observed on the
live bot between 2026-11-09 and 2026-11-17 (69 straight monitoring
cycles):

  1. Low-rate streams (window, order) NEVER reached disk at all:
     their compressed output never filled one io/gzip buffer in the
     process's lifetime, so the files sat at exactly 0 bytes — not
     even a gzip header escaped. Every window/order record since
     deployment was lost with each VM replacement (~every 1–2 h,
     no clean shutdown).
  2. High-rate streams (spot, us_book) spilled partial buffers to
     disk, and a hard kill mid-spill truncated the final gzip
     member — the files on disk fail `gzip -t` with CRC / format
     errors, and strict readers die at the tail.
  3. There was no SIGTERM handler anywhere in the process, so even
     a graceful `systemctl restart` behaved like a kill for the
     recorder (the `finally: recorder.stop()` in Bot.run is never
     reached when SIGTERM terminates the interpreter outright).

DURABILITY POLICY (the fix): the writer thread flushes AND fsyncs
every open segment when EITHER `flush_records` records have been
written since the last flush OR `flush_interval` seconds have
elapsed with unflushed writes (defaults: 50 records / 2.0 s,
configurable via RECORDER_FLUSH_RECORDS /
RECORDER_FLUSH_INTERVAL_SECONDS). A hard kill therefore loses at
most ~2 s (and at most 49) of records per stream — plus whatever
still sat in the bounded producer queue, which is drop-counted by
design. Plain JSONL is what makes this safe: every complete line
up to the last fsync is independently parseable, and a torn final
line is detectable and skippable by the reader — no stream-wide
CRC can take the whole day down. Segment rotation
(RECORDER_SEGMENT_MAX_BYTES, default 8 MiB) bounds how much data
sits uncompressed and lets closed history become .gz promptly.

DESIGN RULES (unchanged from the prompt):
  * Runs inside the bot but NEVER slows the eval loop: producers
    only do a non-blocking `queue.put_nowait`; a single writer
    thread does all JSON serialization, file IO, flush/fsync and
    compression.
  * Bounded queue: on overflow the record is DROPPED and counted
    (`dropped`), never blocked on. A gap in the data with a known
    drop count beats a stalled trading loop.
  * Append-only history: segments are never rewritten or truncated;
    a closed segment's only transformation is lossless compression
    under a new name (CLAUDE.md rule 5).
  * Default ON (authorized by the operator in prompt 01); RECORDER_ENABLED=false
    turns it off, in which case every record_* call is a cheap no-op.
  * Signal-aware: when started from the main thread with default
    handlers in place, the recorder installs a SIGTERM handler that
    drains and closes cleanly, then re-raises the signal so the
    process still dies with the expected status. (SIGINT is left
    alone: Python's default turns it into KeyboardInterrupt, which
    already unwinds through Bot.run's `finally: recorder.stop()`.)
"""

from __future__ import annotations

import gzip
import json
import logging
import os
import queue
import re
import shutil
import signal
import threading
import time
from datetime import datetime, timezone
from typing import Optional

log = logging.getLogger("recorder")

_KINDS = ("us_book", "spot", "chainlink", "window", "order")

_SEGMENT_RE = re.compile(r"^([a-z_]+)-(\d{6})\.jsonl(\.gz)?$")


def _utc_day(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def _fsync_dir(path: str) -> None:
    """Make a directory entry (create/rename/unlink) durable."""
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


class _Segment:
    """One open plain-JSONL segment file."""
    __slots__ = ("fh", "path", "day_dir", "nbytes")

    def __init__(self, fh, path: str, day_dir: str):
        self.fh = fh
        self.path = path
        self.day_dir = day_dir
        self.nbytes = 0


class Recorder:
    """Non-blocking, drop-and-count capture. See module docstring."""

    def __init__(self, root: str = "data", enabled: bool = True,
                 queue_max: int = 10000,
                 flush_records: int = 50, flush_interval: float = 2.0,
                 segment_max_bytes: int = 8 * 1024 * 1024,
                 handle_signals: bool = True):
        self.root = root
        self.enabled = enabled
        self.queue_max = max(1, int(queue_max))
        self.flush_records = max(1, int(flush_records))
        self.flush_interval = max(0.05, float(flush_interval))
        self.segment_max_bytes = max(1024, int(segment_max_bytes))
        self.handle_signals = handle_signals
        self._queue: "queue.Queue[Optional[tuple]]" = queue.Queue(
            maxsize=self.queue_max)
        self._thread: Optional[threading.Thread] = None
        self._segments: dict[tuple, _Segment] = {}
        self._installed_signals: list = []
        self.dropped = 0
        self.written = 0
        self.errors = 0
        self.flushes = 0

    # ------------------------------------------------------------- lifecycle
    def start(self) -> None:
        if not self.enabled or self._thread is not None:
            return
        self._thread = threading.Thread(
            target=self._writer_loop, name="recorder-writer", daemon=True)
        self._thread.start()
        self._install_signal_handlers()
        log.info("Recorder ON: capturing to %s/ (queue max %d, "
                 "flush every %d records or %.1fs, segment max %d bytes)",
                 self.root, self.queue_max, self.flush_records,
                 self.flush_interval, self.segment_max_bytes)

    def stop(self, timeout: float = 5.0) -> None:
        """Drain the queue, flush/fsync, close and compress the open
        segments. Bounded: after `timeout` the writer is abandoned
        (daemon thread) rather than hanging shutdown — the plain
        segments it leaves behind are still fully readable."""
        if self._thread is None:
            return
        try:
            self._queue.put(None, timeout=timeout)
        except queue.Full:
            log.warning("Recorder stop: queue full, drain abandoned "
                        "(%d dropped total)", self.dropped)
        self._thread.join(timeout=timeout)
        self._thread = None
        self._restore_signal_handlers()

    # ------------------------------------------------------------- signals
    def _install_signal_handlers(self) -> None:
        """SIGTERM -> clean drain + close, then die by the same
        signal (default disposition restored first, so exit status
        and supervisor semantics are unchanged). Only installed when
        running on the main thread and the current disposition is
        the default — a host that manages its own signals (asyncio
        loop handlers, a test runner) is never overridden."""
        if not self.handle_signals:
            return
        if threading.current_thread() is not threading.main_thread():
            return
        for sig in (signal.SIGTERM,):
            try:
                if signal.getsignal(sig) == signal.SIG_DFL:
                    signal.signal(sig, self._signal_handler)
                    self._installed_signals.append(sig)
            except (ValueError, OSError):
                pass
        if self._installed_signals:
            log.info("Recorder: SIGTERM handler installed "
                     "(clean close on terminate)")

    def _restore_signal_handlers(self) -> None:
        if threading.current_thread() is not threading.main_thread():
            self._installed_signals = []
            return
        for sig in self._installed_signals:
            try:
                if signal.getsignal(sig) == self._signal_handler:
                    signal.signal(sig, signal.SIG_DFL)
            except (ValueError, OSError):
                pass
        self._installed_signals = []

    def _signal_handler(self, signum, frame) -> None:
        # Restore the default disposition FIRST: a second signal
        # kills outright, and the re-raise below must terminate.
        try:
            signal.signal(signum, signal.SIG_DFL)
        except (ValueError, OSError):
            pass
        self._installed_signals = []
        try:
            log.info("Recorder: signal %d — draining and closing "
                     "cleanly before exit", signum)
            self.stop(timeout=2.0)
        except Exception:
            pass
        os.kill(os.getpid(), signum)

    # ------------------------------------------------------------- producers
    def _offer(self, kind: str, payload: dict) -> bool:
        """The ONLY thing a producer ever does: a non-blocking queue
        put. Returns False (and counts a drop) when disabled, not
        started, or the queue is full."""
        if not self.enabled or self._thread is None:
            return False
        try:
            self._queue.put_nowait((kind, payload))
            return True
        except queue.Full:
            self.dropped += 1
            if self.dropped == 1 or self.dropped % 1000 == 0:
                log.warning("Recorder queue full — dropped %d records "
                            "so far (capture has gaps; trading is "
                            "never blocked)", self.dropped)
            return False

    def record(self, kind: str, payload: dict) -> bool:
        if kind not in _KINDS:
            raise ValueError(f"unknown recorder kind {kind!r}")
        return self._offer(kind, payload)

    def record_us_book(self, *, slug: str, venue_slug: Optional[str],
                       up_token: str, down_token: str,
                       up_bids: list, up_asks: list,
                       down_bids: list, down_asks: list,
                       transact_time=None, recv_ts: Optional[float] = None
                       ) -> bool:
        """One US book snapshot, both legs, full depth. `up_*` are the
        YES-side levels; `down_*` the mirrored NO-side levels (the
        books the strategy actually trades). Levels are
        {"price": float, "size": float} dicts."""
        ts = recv_ts if recv_ts is not None else time.time()
        return self._offer("us_book", {
            "ts": ts, "kind": "us_book", "slug": slug,
            "venue_slug": venue_slug,
            "up_token": up_token, "down_token": down_token,
            "transact_time": transact_time,
            "up": {"bids": up_bids, "asks": up_asks},
            "down": {"bids": down_bids, "asks": down_asks},
        })

    def record_spot(self, *, source: str, price: float,
                    ts: float) -> bool:
        return self._offer("spot", {
            "ts": ts, "ts_recv": time.time(), "kind": "spot",
            "source": source, "price": price,
        })

    def record_chainlink(self, *, value: float, ts: float,
                         source: str = "chainlink") -> bool:
        return self._offer("chainlink", {
            "ts": ts, "ts_recv": time.time(), "kind": "chainlink",
            "source": source, "value": value,
        })

    def record_window(self, meta: dict) -> bool:
        payload = dict(meta)
        payload.setdefault("ts", time.time())
        payload["kind"] = "window"
        return self._offer("window", payload)

    def record_order(self, order: dict) -> bool:
        payload = dict(order)
        payload.setdefault("ts", time.time())
        payload["kind"] = "order"
        return self._offer("order", payload)

    # ------------------------------------------------------------- segments
    def _next_seq(self, day_dir: str, kind: str) -> int:
        seq = 0
        try:
            names = os.listdir(day_dir)
        except OSError:
            return 1
        for name in names:
            m = _SEGMENT_RE.match(name)
            if m and m.group(1) == kind:
                seq = max(seq, int(m.group(2)))
        return seq + 1

    def _segment_for(self, day: str, kind: str) -> _Segment:
        key = (day, kind)
        seg = self._segments.get(key)
        if seg is None:
            day_dir = os.path.join(self.root, day)
            os.makedirs(day_dir, exist_ok=True)
            seq = self._next_seq(day_dir, kind)
            path = os.path.join(day_dir, f"{kind}-{seq:06d}.jsonl")
            fh = open(path, "wb")
            _fsync_dir(day_dir)  # the directory entry itself durable
            seg = _Segment(fh, path, day_dir)
            self._segments[key] = seg
        return seg

    def _flush_all(self) -> None:
        for seg in self._segments.values():
            seg.fh.flush()
            os.fsync(seg.fh.fileno())
        self.flushes += 1

    def _compress_segment(self, seg: _Segment) -> None:
        """gzip a CLOSED segment: temp file, fsync, atomic rename to
        `{name}.gz`, then remove the plain file. On any failure the
        plain segment is kept — compression is cosmetics, never a
        reason to lose data."""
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
            log.error("Recorder segment compression failed (plain "
                      "segment kept): %s: %s", seg.path, exc)
            try:
                if os.path.exists(tmp):
                    os.unlink(tmp)
            except OSError:
                pass

    def _close_segment(self, key: tuple, compress: bool = True) -> None:
        seg = self._segments.pop(key, None)
        if seg is None:
            return
        try:
            seg.fh.flush()
            os.fsync(seg.fh.fileno())
            seg.fh.close()
        except Exception:
            pass
        if compress:
            self._compress_segment(seg)

    def _compress_leftovers(self) -> None:
        """Housekeeping at writer start: any plain segment found on
        disk belongs to a previous (dead) process — this writer
        never appends to an existing segment — so compress it now.
        Self-heals the leftovers of every hard kill."""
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
                if m and not m.group(3):  # plain .jsonl segment
                    path = os.path.join(day_dir, name)
                    seg = _Segment(None, path, day_dir)
                    self._compress_segment(seg)

    # ------------------------------------------------------------- writer
    def _writer_loop(self) -> None:
        try:
            self._compress_leftovers()
        except Exception as exc:  # housekeeping must never kill capture
            log.error("Recorder leftover compression failed: %s", exc)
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
                kind, payload = item
                try:
                    ts = float(payload.get("ts") or time.time())
                    line = json.dumps(payload, separators=(",", ":"),
                                      sort_keys=True, default=str)
                    data = (line + "\n").encode("utf-8")
                    seg = self._segment_for(_utc_day(ts), kind)
                    seg.fh.write(data)
                    seg.nbytes += len(data)
                    self.written += 1
                    since_flush += 1
                    dirty = True
                    if seg.nbytes >= self.segment_max_bytes:
                        self._close_segment((_utc_day(ts), kind))
                except Exception as exc:  # capture must never kill the bot
                    self.errors += 1
                    if self.errors == 1 or self.errors % 100 == 0:
                        log.error("Recorder write failed (%d): %s",
                                  self.errors, exc)
            if dirty and (since_flush >= self.flush_records
                          or time.monotonic() - last_flush
                          >= self.flush_interval):
                try:
                    self._flush_all()
                except Exception as exc:
                    self.errors += 1
                    log.error("Recorder flush failed (%d): %s",
                              self.errors, exc)
                since_flush = 0
                dirty = False
                last_flush = time.monotonic()
        for key in list(self._segments):
            self._close_segment(key)


class _Timeout:
    pass


_TIMEOUT = _Timeout()
