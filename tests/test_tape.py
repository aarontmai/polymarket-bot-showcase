"""Tape recorder tests (BUILD TASK C, 2026-12-08).

Drives tape.py with the REAL wire payload captured by the live
read-only probe (2026-12-08 22:37Z, market
cpc-btc-updown-15m-2026-12-08-2230z — a market the bot was flat
in) and a fake WebSocket transport. No network, no SDK.
"""

import asyncio
import gzip
import json
import os
import time

import pytest

from tape import TapeRecorder, _SegmentWriter, normalize_trade_message

# The live probe payload, verbatim (amounts are {value, currency}
# envelopes; the taker side is UNSPECIFIED, as observed live).
LIVE_TRADE_MSG = {
    "requestId": "tape-probe-1",
    "subscriptionType": "SUBSCRIPTION_TYPE_TRADE",
    "trade": {
        "marketSlug": "cpc-btc-updown-15m-2026-12-08-2230z",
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
        "id": "E72JC7R0Q68A",
        "state": "TRADE_STATE_NEW",
    },
}

TS = 1796769464.0  # 2026-12-08T22:37:44Z
DAY = "2026-12-08"


def _read_tape_records(root):
    # Read back every tape segment under the root, across all day folders.
    # The writer files each record under its own UTC day, and the live
    # recorder stamps arrival time — so a reader pinned to one calendar
    # day (this helper used to read only DAY) silently finds nothing
    # once the run date moves past the fixture date.
    records = []
    if not os.path.isdir(root):
        return records
    for day in sorted(os.listdir(root)):
        day_dir = os.path.join(root, day)
        if not os.path.isdir(day_dir):
            continue
        for name in sorted(os.listdir(day_dir)):
            if not name.startswith("tape-"):
                continue
            path = os.path.join(day_dir, name)
            opener = gzip.open if name.endswith(".gz") else open
            with opener(path, "rt", encoding="utf-8") as fh:
                for line in fh:
                    records.append(json.loads(line))
    return records


# ------------------------------------------------------------ normalize

def test_normalize_live_payload():
    rec = normalize_trade_message(LIVE_TRADE_MSG, recv_ts=TS)
    assert rec is not None
    assert rec["kind"] == "tape"
    assert rec["source"] == "polymarket_us_ws"
    assert rec["derived"] is False
    assert rec["market_slug"] == "cpc-btc-updown-15m-2026-12-08-2230z"
    assert rec["price"] == pytest.approx(0.95)
    assert rec["quantity"] == pytest.approx(1.1)
    assert rec["trade_time"] == "2026-12-08T22:37:44.289536071Z"
    assert rec["trade_id"] == "E72JC7R0Q68A"
    assert rec["state"] == "TRADE_STATE_NEW"
    assert rec["maker"]["outcome_side"] == "OUTCOME_SIDE_YES"
    assert rec["maker"]["intent"] == "ORDER_INTENT_BUY_LONG"
    assert rec["taker"]["outcome_side"] == "OUTCOME_SIDE_UNSPECIFIED"
    assert rec["ts"] == TS
    assert rec["raw"] == LIVE_TRADE_MSG


def test_normalize_rejects_junk():
    assert normalize_trade_message(None) is None
    assert normalize_trade_message({}) is None
    assert normalize_trade_message({"trade": {}}) is None
    bad = {"trade": {"marketSlug": "x", "price": {"value": "abc"},
                     "quantity": {"value": "1"}}}
    assert normalize_trade_message(bad) is None
    # Bare-string amounts (defensive shape) still parse.
    ok = {"trade": {"marketSlug": "x", "price": "0.5", "quantity": "10"}}
    rec = normalize_trade_message(ok, recv_ts=TS)
    assert rec["price"] == 0.5 and rec["quantity"] == 10.0


# ------------------------------------------------------------ writer

def test_writer_durability_roundtrip(tmp_path):
    writer = _SegmentWriter(root=str(tmp_path), flush_records=2,
                            flush_interval=0.1)
    writer.start()
    for i in range(5):
        rec = normalize_trade_message(LIVE_TRADE_MSG, recv_ts=TS + i)
        rec["trade_id"] = f"T{i}"
        assert writer.offer(rec)
    writer.stop()
    records = _read_tape_records(str(tmp_path))
    assert [r["trade_id"] for r in records] == [f"T{i}" for i in range(5)]
    assert writer.written == 5
    assert writer.dropped == 0


def test_writer_rotation(tmp_path):
    writer = _SegmentWriter(root=str(tmp_path), flush_records=1,
                            flush_interval=0.05, segment_max_bytes=1200)
    writer.start()
    for _ in range(6):
        writer.offer(normalize_trade_message(LIVE_TRADE_MSG,
                                              recv_ts=TS))
    writer.stop()
    day_dir = os.path.join(str(tmp_path), DAY)
    segments = [n for n in os.listdir(day_dir)
                if n.startswith("tape-") and n.endswith(".gz")]
    assert len(segments) >= 2
    assert len(_read_tape_records(str(tmp_path))) == 6


def test_writer_compresses_leftovers_at_start(tmp_path):
    day_dir = tmp_path / DAY
    day_dir.mkdir(parents=True)
    plain = day_dir / "tape-000003.jsonl"
    plain.write_text(json.dumps({"kind": "tape", "ts": TS}) + "\n")
    writer = _SegmentWriter(root=str(tmp_path))
    writer.start()
    writer.stop()
    assert not plain.exists()
    assert (day_dir / "tape-000003.jsonl.gz").exists()


# ------------------------------------------------------------ recorder

class FakeWS:
    """The SDK socket's surface: .on / connect / subscribe_trades /
    close. Emits scripted trade messages on subscribe."""

    def __init__(self, messages=(), close_after=False):
        self._callbacks = {}
        self._messages = list(messages)
        self._close_after = close_after
        self.subscriptions = []
        self.connected = False

    def on(self, event, cb):
        self._callbacks.setdefault(event, []).append(cb)

    def _emit(self, event, *args):
        for cb in self._callbacks.get(event, []):
            cb(*args)

    async def connect(self):
        self.connected = True
        self._emit("open")

    async def subscribe_trades(self, request_id, slugs):
        self.subscriptions.append((request_id, list(slugs)))
        for msg in self._messages:
            self._emit("trade", msg)
        if self._close_after:
            asyncio.get_running_loop().call_later(
                0.05, lambda: self._emit("close"))

    async def close(self):
        self.connected = False


async def _wait_for(predicate, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return True
        await asyncio.sleep(0.02)
    return predicate()


def test_recorder_captures_fake_trades(tmp_path):
    async def main():
        fake = FakeWS(messages=[LIVE_TRADE_MSG, LIVE_TRADE_MSG])
        tape = TapeRecorder(root=str(tmp_path),
                            ws_factory=lambda: fake,
                            flush_interval=0.05)
        tape.set_market("cpc-btc-updown-15m-2026-12-08-2230z")
        task = asyncio.create_task(tape.run())
        assert await _wait_for(lambda: tape.written >= 2)
        await tape.stop()
        task.cancel()
        return tape, fake

    tape, fake = asyncio.run(main())
    assert tape.received == 2
    assert fake.subscriptions and \
        fake.subscriptions[0][1] == ["cpc-btc-updown-15m-2026-12-08-2230z"]
    records = _read_tape_records(str(tmp_path))
    assert len(records) == 2
    assert all(r["derived"] is False for r in records)


def test_recorder_resubscribes_on_market_change(tmp_path):
    async def main():
        fake = FakeWS()
        tape = TapeRecorder(root=str(tmp_path),
                            ws_factory=lambda: fake,
                            flush_interval=0.05)
        task = asyncio.create_task(tape.run())
        assert await _wait_for(lambda: fake.connected)
        tape.set_market("cpc-btc-updown-15m-2026-12-08-2245z")
        assert await _wait_for(lambda: len(fake.subscriptions) >= 1)
        tape.set_market("cpc-btc-updown-15m-2026-12-08-2300z")
        assert await _wait_for(lambda: len(fake.subscriptions) >= 2)
        await tape.stop()
        task.cancel()
        return fake

    fake = asyncio.run(main())
    slugs = [s[1][0] for s in fake.subscriptions]
    assert slugs == ["cpc-btc-updown-15m-2026-12-08-2245z",
                     "cpc-btc-updown-15m-2026-12-08-2300z"]


def test_recorder_reconnects_after_close(tmp_path):
    async def main():
        fakes = []

        def factory():
            fake = FakeWS(messages=[LIVE_TRADE_MSG],
                          close_after=(len(fakes) == 0))
            fakes.append(fake)
            return fake

        tape = TapeRecorder(root=str(tmp_path), ws_factory=factory,
                            flush_interval=0.05, reconnect_initial=0.05,
                            reconnect_max=0.1)
        tape.set_market("cpc-btc-updown-15m-2026-12-08-2230z")
        task = asyncio.create_task(tape.run())
        assert await _wait_for(lambda: tape.written >= 2)
        assert len(fakes) >= 2  # first socket closed -> rebuilt
        await tape.stop()
        task.cancel()
        return tape

    tape = asyncio.run(main())
    assert tape.reconnects >= 1
    assert tape.received >= 2
