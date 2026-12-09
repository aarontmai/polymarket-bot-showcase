"""Recorder durability (2026-11-17 rework).

The pre-rework recorder never flushed its gzip streams: low-rate
streams (window/order) sat at 0 bytes for 9 straight days on the
live bot and high-rate streams ended in corrupt gzip tails, because
every VM replacement (~1–2 h) killed the process with its buffers
full. These tests pin the fix:

  * the flush policy makes records durable WITHOUT a clean stop;
  * a writer process killed with SIGKILL mid-stream loses nothing
    past the durability bound, and everything durable still parses;
  * readers tolerate torn plain tails and truncated legacy gzip;
  * a clean stop compresses segments, and replay reads the result.
"""

import gzip
import json
import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from recorder import Recorder
from replay import _load_stream, _read_records

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TS = datetime(2026, 11, 9, 12, 0, 0, tzinfo=timezone.utc).timestamp()
DAY = "2026-11-09"


def _wait_for(predicate, timeout=10.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(0.05)
    return predicate()


def _plain_segment_lines(root, kind):
    day_dir = os.path.join(root, DAY)
    if not os.path.isdir(day_dir):
        return []
    lines = []
    for name in sorted(os.listdir(day_dir)):
        if name.startswith(kind + "-") and name.endswith(".jsonl"):
            with open(os.path.join(day_dir, name), encoding="utf-8") as fh:
                lines += [ln for ln in fh if ln.strip()]
    return lines


class FlushPolicyTests(unittest.TestCase):
    def test_records_durable_without_stop_after_count_flush(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(root=tmp, enabled=True, queue_max=1000,
                           flush_records=5, flush_interval=3600.0,
                           handle_signals=False)
            rec.start()
            try:
                for i in range(5):
                    self.assertTrue(rec.record_window(
                        {"ts": TS + i, "slug": f"w-{i}"}))
                # No stop(): the count-based flush alone must put
                # complete, parseable lines on disk. This is the
                # exact case that produced 0-byte files for 9 days.
                ok = _wait_for(
                    lambda: len(_plain_segment_lines(tmp, "window")) >= 5)
                self.assertTrue(ok, "flushed window records never "
                                    "reached disk without stop()")
                for line in _plain_segment_lines(tmp, "window"):
                    json.loads(line)
            finally:
                rec.stop()

    def test_records_durable_without_stop_after_time_flush(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(root=tmp, enabled=True, queue_max=1000,
                           flush_records=100000, flush_interval=0.2,
                           handle_signals=False)
            rec.start()
            try:
                self.assertTrue(rec.record_order(
                    {"ts": TS, "slug": "w", "side": "BUY"}))
                ok = _wait_for(
                    lambda: len(_plain_segment_lines(tmp, "order")) >= 1)
                self.assertTrue(ok, "time-based flush never fired")
            finally:
                rec.stop()

    def test_rotation_compresses_and_continues(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(root=tmp, enabled=True, queue_max=100000,
                           flush_records=10, flush_interval=0.2,
                           segment_max_bytes=2048,
                           handle_signals=False)
            rec.start()
            for i in range(60):
                rec.record_spot(source="coinbase",
                                price=100_000.0 + i, ts=TS + i)
            rec.stop()
            day_dir = os.path.join(tmp, DAY)
            gz = [n for n in os.listdir(day_dir)
                  if n.startswith("spot-") and n.endswith(".jsonl.gz")]
            self.assertGreaterEqual(len(gz), 2,
                                    "rotation should produce several "
                                    "compressed segments")
            records = _load_stream(day_dir, "spot")
            self.assertEqual(len(records), 60)
            self.assertEqual([r["price"] for r in records],
                             [100_000.0 + i for i in range(60)])


class HardKillTests(unittest.TestCase):
    CHILD = r"""
import os, sys, time
sys.path.insert(0, sys.argv[1])
from recorder import Recorder
root = sys.argv[2]
TS = float(sys.argv[3])
rec = Recorder(root=root, enabled=True, queue_max=100000,
               flush_records=5, flush_interval=0.2,
               handle_signals=False)
rec.start()
for i in range(30):
    rec.record_spot(source="coinbase", price=1000.0 + i, ts=TS + i)
for i in range(4):
    rec.record_window({"ts": TS + i, "slug": "w-%d" % i})
print("READY", flush=True)
time.sleep(60)
"""

    def test_sigkill_mid_stream_loses_nothing_durable(self):
        with tempfile.TemporaryDirectory() as tmp:
            proc = subprocess.Popen(
                [sys.executable, "-c", self.CHILD, REPO, tmp, repr(TS)],
                stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                text=True)
            try:
                self.assertEqual(proc.stdout.readline().strip(), "READY")
                # Wait until the flush policy has made everything
                # durable, THEN kill -9: nothing may be lost.
                ok = _wait_for(
                    lambda: len(_plain_segment_lines(tmp, "spot")) >= 30
                    and len(_plain_segment_lines(tmp, "window")) >= 4)
                self.assertTrue(ok, "child never flushed its records")
                proc.send_signal(signal.SIGKILL)
                proc.wait(timeout=10)
            finally:
                if proc.poll() is None:
                    proc.kill()
                    proc.wait(timeout=10)
            day_dir = os.path.join(tmp, DAY)
            spots = _load_stream(day_dir, "spot")
            self.assertEqual(len(spots), 30)
            self.assertEqual([r["price"] for r in spots],
                             [1000.0 + i for i in range(30)])
            wins = _load_stream(day_dir, "window")
            self.assertEqual(len(wins), 4)


class ReaderToleranceTests(unittest.TestCase):
    def test_torn_plain_tail_skipped(self):
        with tempfile.TemporaryDirectory() as tmp:
            day_dir = os.path.join(tmp, DAY)
            os.makedirs(day_dir)
            path = os.path.join(day_dir, "spot-000001.jsonl")
            with open(path, "w", encoding="utf-8") as fh:
                for i in range(3):
                    fh.write(json.dumps({"ts": TS + i, "price": i}) + "\n")
                fh.write('{"ts": 123, "pri')  # torn mid-write
            records = _read_records(path)
            self.assertEqual(len(records), 3)

    def test_truncated_legacy_gzip_keeps_complete_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            day_dir = os.path.join(tmp, DAY)
            os.makedirs(day_dir)
            path = os.path.join(day_dir, "spot.jsonl.gz")
            with gzip.open(path, "wt", encoding="utf-8") as fh:
                for i in range(100):
                    fh.write(json.dumps(
                        {"ts": TS + i, "price": 100_000.0 + i,
                         "pad": "x" * 40}) + "\n")
            with open(path, "r+b") as fh:
                fh.truncate(os.path.getsize(path) // 2)
            records = _load_stream(day_dir, "spot")  # must not raise
            self.assertGreaterEqual(len(records), 10)
            self.assertLessEqual(len(records), 100)
            for rec in records:
                self.assertIn("price", rec)

    def test_corrupt_gzip_tail_crc_keeps_complete_records(self):
        with tempfile.TemporaryDirectory() as tmp:
            day_dir = os.path.join(tmp, DAY)
            os.makedirs(day_dir)
            path = os.path.join(day_dir, "spot.jsonl.gz")
            with gzip.open(path, "wt", encoding="utf-8") as fh:
                for i in range(20):
                    fh.write(json.dumps({"ts": TS + i, "price": i}) + "\n")
            with open(path, "r+b") as fh:  # smash the CRC trailer
                fh.seek(-8, os.SEEK_END)
                fh.write(b"\xde\xad\xbe\xef")
            records = _load_stream(day_dir, "spot")
            self.assertEqual(len(records), 20)


class CleanStopAndSignalTests(unittest.TestCase):
    def test_stop_compresses_segments_and_loader_reads_all(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(root=tmp, enabled=True, queue_max=1000,
                           handle_signals=False)
            rec.start()
            for i in range(7):
                rec.record_order({"ts": TS + i, "slug": "w",
                                  "side": "BUY", "shares": 10.0})
            rec.stop()
            day_dir = os.path.join(tmp, DAY)
            names = os.listdir(day_dir)
            self.assertTrue(any(n.endswith(".jsonl.gz")
                                for n in names if n.startswith("order-")))
            self.assertFalse(any(n.endswith(".jsonl")
                                 for n in names if n.startswith("order-")),
                             "clean stop should leave no plain segments")
            orders = _load_stream(day_dir, "order")
            self.assertEqual(len(orders), 7)

    def test_leftover_plain_segments_compressed_at_next_start(self):
        with tempfile.TemporaryDirectory() as tmp:
            day_dir = os.path.join(tmp, DAY)
            os.makedirs(day_dir)
            path = os.path.join(day_dir, "window-000003.jsonl")
            with open(path, "w", encoding="utf-8") as fh:
                fh.write(json.dumps({"ts": TS, "slug": "orphan"}) + "\n")
            rec = Recorder(root=tmp, enabled=True, handle_signals=False)
            rec.start()
            try:
                ok = _wait_for(lambda: os.path.exists(path + ".gz")
                               and not os.path.exists(path))
                self.assertTrue(ok, "leftover segment not compressed "
                                    "at startup")
            finally:
                rec.stop()
            wins = _load_stream(day_dir, "window")
            self.assertEqual(len(wins), 1)
            self.assertEqual(wins[0]["slug"], "orphan")

    def test_signal_handler_drains_then_reraises(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(root=tmp, enabled=True, handle_signals=True)
            rec.start()
            rec.record_window({"ts": TS, "slug": "sig"})
            with mock.patch.object(os, "kill") as mkill, \
                    mock.patch.object(signal, "signal"):
                rec._signal_handler(signal.SIGTERM, None)
            self.assertIsNone(rec._thread, "handler must stop the writer")
            mkill.assert_called_once_with(os.getpid(), signal.SIGTERM)
            wins = _load_stream(os.path.join(tmp, DAY), "window")
            self.assertEqual(len(wins), 1)


if __name__ == "__main__":
    unittest.main()
