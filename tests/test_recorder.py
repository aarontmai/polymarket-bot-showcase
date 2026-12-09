"""Phase 0.1 (prompt 01): the recorder.

Covers: records land as parseable gzipped JSONL under
data/YYYY-MM-DD/<kind>.jsonl.gz with both book legs at full depth and
the venue transactTime preserved; the bounded queue drops-and-counts
instead of blocking; a disabled recorder is a no-op; the feed hooks
(spot tick callback, US book snapshot callback) actually fire.
"""

import gzip
import json
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from recorder import Recorder

TS = datetime(2026, 11, 9, 12, 0, 0, tzinfo=timezone.utc).timestamp()
DAY = "2026-11-09"


def _read(root, kind):
    # Post-2026-11-17 format: compressed segments
    # `{kind}-{seq:06d}.jsonl.gz` (legacy single-file `{kind}.jsonl.gz`
    # also accepted). Mirrors replay._load_stream's discovery.
    import re
    day_dir = os.path.join(root, DAY)
    records = []
    legacy = os.path.join(day_dir, f"{kind}.jsonl.gz")
    paths = [legacy] if os.path.exists(legacy) else []
    segs = {}
    for name in os.listdir(day_dir):
        m = re.match(rf"^{kind}-(\d{{6}})\.jsonl(\.gz)?$", name)
        if m:
            seq = int(m.group(1))
            if m.group(2):
                segs[seq] = name
            else:
                segs.setdefault(seq, name)
    paths += [os.path.join(day_dir, segs[s]) for s in sorted(segs)]
    for path in paths:
        opener = gzip.open if path.endswith(".gz") else open
        with opener(path, "rt", encoding="utf-8") as fh:
            records += [json.loads(line) for line in fh if line.strip()]
    return records


class RecorderTests(unittest.TestCase):
    def test_records_written_per_kind(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(root=tmp, enabled=True, queue_max=100)
            rec.start()
            self.assertTrue(rec.record_us_book(
                slug="btc-updown-15m-x", venue_slug="cpc-x",
                up_token="U", down_token="D",
                up_bids=[{"price": 0.58, "size": 100.0},
                         {"price": 0.57, "size": 250.0}],
                up_asks=[{"price": 0.59, "size": 80.0}],
                down_bids=[{"price": 0.41, "size": 80.0}],
                down_asks=[{"price": 0.42, "size": 100.0},
                           {"price": 0.43, "size": 250.0}],
                transact_time="2026-11-09T12:00:00.123Z", recv_ts=TS))
            self.assertTrue(rec.record_spot(
                source="coinbase", price=100_500.0, ts=TS))
            self.assertTrue(rec.record_window({
                "ts": TS, "slug": "btc-updown-15m-x", "strike": 100_000.0,
                "strike_source": "spot_snapshot_late"}))
            self.assertTrue(rec.record_order({
                "ts": TS, "slug": "btc-updown-15m-x", "side": "BUY",
                "label": "UP", "limit_price": 0.60, "shares": 25.0}))
            self.assertTrue(rec.record_chainlink(value=100_499.0, ts=TS))
            rec.stop()

            books = _read(tmp, "us_book")
            self.assertEqual(len(books), 1)
            b = books[0]
            self.assertEqual(b["transact_time"], "2026-11-09T12:00:00.123Z")
            self.assertEqual(b["ts"], TS)
            self.assertEqual(len(b["up"]["bids"]), 2)     # full depth
            self.assertEqual(len(b["down"]["asks"]), 2)   # both legs
            spots = _read(tmp, "spot")
            self.assertEqual(spots[0]["price"], 100_500.0)
            self.assertEqual(spots[0]["source"], "coinbase")
            wins = _read(tmp, "window")
            self.assertEqual(wins[0]["strike_source"], "spot_snapshot_late")
            orders = _read(tmp, "order")
            self.assertEqual(orders[0]["limit_price"], 0.60)
            cl = _read(tmp, "chainlink")
            self.assertEqual(cl[0]["value"], 100_499.0)
            self.assertEqual(rec.dropped, 0)
            self.assertEqual(rec.written, 5)

    def test_full_queue_drops_and_counts_without_blocking(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(root=tmp, enabled=True, queue_max=2)
            rec.start()
            # Stop the writer from draining by never starting it is not
            # possible once start() ran; instead fill faster than a
            # blocked writer: monkeypatch the writer's file open to
            # stall is overkill — use a fresh recorder whose writer
            # thread we pause via a huge queue and direct _offer calls
            # after filling the queue manually.
            rec2 = Recorder(root=tmp, enabled=True, queue_max=2)
            rec2._thread = object()  # pretend started; no drainer
            self.assertTrue(rec2._offer("spot", {"ts": TS}))
            self.assertTrue(rec2._offer("spot", {"ts": TS}))
            started = time.time()
            self.assertFalse(rec2._offer("spot", {"ts": TS}))
            self.assertLess(time.time() - started, 0.5)  # never blocks
            self.assertEqual(rec2.dropped, 1)
            rec.stop()

    def test_disabled_recorder_is_noop(self):
        with tempfile.TemporaryDirectory() as tmp:
            rec = Recorder(root=tmp, enabled=False)
            rec.start()
            self.assertFalse(rec.record_spot(
                source="coinbase", price=1.0, ts=TS))
            rec.stop()
            self.assertFalse(os.path.exists(os.path.join(tmp, DAY)))

    def test_feed_hooks_fire(self):
        from feed import SpotFeed
        from usbook import USBookFeed
        from book import BookCache
        from config import Config

        seen = []
        feed = SpotFeed(source="coinbase")
        feed.tick_callback = lambda src, ts, price: seen.append((src, price))
        feed._add(1000.0, 100_000.0)
        self.assertEqual(seen, [("coinbase", 100_000.0)])

        snaps = []

        class _Client:
            class markets:
                @staticmethod
                def book(slug):
                    return {"marketData": {
                        "bids": [{"px": {"value": "0.58"}, "qty": "10"}],
                        "offers": [{"px": {"value": "0.59"}, "qty": "12"}],
                        "transactTime": "2026-11-09T12:00:00Z"}}

        usf = USBookFeed(Config(), _Client(), BookCache(),
                         slug_cb=lambda: "cpc-x",
                         tokens_cb=lambda: ("U", "D"))
        usf.snapshot_callback = lambda *a: snaps.append(a)
        import asyncio
        asyncio.run(usf._poll_once())
        self.assertEqual(len(snaps), 1)
        slug, up_t, down_t, bids, offers, tt = snaps[0]
        self.assertEqual((slug, up_t, down_t), ("cpc-x", "U", "D"))
        self.assertEqual(tt, "2026-11-09T12:00:00Z")
        self.assertEqual(bids, [{"price": 0.58, "size": 10.0}])


if __name__ == "__main__":
    unittest.main()
