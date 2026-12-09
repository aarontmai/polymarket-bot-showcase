"""Phase 0.2 (prompt 01): deterministic replay + legacy vs realistic.

The fixture is a synthetic recorded day written through the real
Recorder: spot rises (UP entry at the 0.55 ask), then falls through
the strike while the UP bid steps down 2c/second. The legacy model
fills the stop at the signal-time bid (0.24); the realistic model
matches after its delay against the collapsing book and exits at the
0.10 floor — the delay costs real money on stops (the mechanism
behind the 2026-11-02 live evidence). Same recorded day, two fill
bases, materially different P/L.
"""

import json
import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Config
from recorder import Recorder
from replay import Replay

T0 = datetime(2026, 11, 9, 0, 0, 0, tzinfo=timezone.utc).timestamp()
SLUG = f"btc-updown-15m-{int(T0)}"
UP, DOWN = "UPTOKEN", "DOWNTOKEN"


def build_fixture(root):
    rec = Recorder(root=root, enabled=True, queue_max=100000)
    rec.start()
    rec.record_window({
        "ts": T0, "slug": SLUG, "venue_slug": "cpc-fixture",
        "title": "fixture", "up_token": UP, "down_token": DOWN,
        "window_start_ts": T0, "window_end_ts": T0 + 900,
        "strike": 100_000.0, "strike_source": "spot_snapshot",
        "tick_size": 0.01, "min_order_size": 5.0,
    })
    for t in range(0, 201):
        ts = T0 + t
        spot = (100_000.0 + 10.0 * t) if t <= 60 else (
            100_600.0 - 20.0 * (t - 60))
        rec.record_spot(source="coinbase", price=spot, ts=ts)
        if t < 90:
            bid = 0.54
        else:
            bid = max(0.10, 0.54 - 0.02 * (t - 90))
        ask = round(bid + 0.01, 4)
        rec.record_us_book(
            slug=SLUG, venue_slug="cpc-fixture",
            up_token=UP, down_token=DOWN,
            up_bids=[{"price": bid, "size": 500.0}],
            up_asks=[{"price": ask, "size": 500.0}],
            down_bids=[{"price": round(1.0 - ask, 4), "size": 500.0}],
            down_asks=[{"price": round(1.0 - bid, 4), "size": 500.0}],
            transact_time=None, recv_ts=ts)
    rec.stop()
    return os.path.join(root, "2026-11-09")


def run_replay(data_dir, model):
    cfg = Config()
    cfg.paper_fill_model = model
    return Replay(cfg, model).run(data_dir)


class ReplayTests(unittest.TestCase):
    def test_deterministic_byte_identical(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = build_fixture(tmp)
            a = run_replay(data_dir, "realistic")
            b = run_replay(data_dir, "realistic")
            sa = "\n".join(json.dumps(r, sort_keys=True, default=str)
                           for r in a)
            sb = "\n".join(json.dumps(r, sort_keys=True, default=str)
                           for r in b)
            self.assertEqual(sa, sb)
            self.assertGreater(len(a), 0)

    def test_legacy_vs_realistic_diverge_on_collapsing_bid(self):
        with tempfile.TemporaryDirectory() as tmp:
            data_dir = build_fixture(tmp)
            legacy = run_replay(data_dir, "legacy")
            realistic = run_replay(data_dir, "realistic")
            self.assertGreater(len(legacy), 0)
            self.assertGreater(len(realistic), 0)
            up_legacy = [r for r in legacy if r["leg"] == "UP"]
            up_real = [r for r in realistic if r["leg"] == "UP"]
            self.assertEqual(len(up_legacy), 1)
            self.assertEqual(len(up_real), 1)
            # Both models enter identically (0.55) and both stops
            # eventually execute — but the realistic stop matches
            # AFTER its delay, walking a book that kept collapsing,
            # while legacy filled at the signal-time bid.
            self.assertEqual(up_legacy[0]["exit"]["exit_rule"], "stop_loss")
            self.assertEqual(
                up_legacy[0]["entry"]["fill_basis"], "legacy")
            self.assertEqual(up_real[0]["exit"]["exit_rule"], "stop_loss")
            self.assertEqual(
                up_real[0]["entry"]["fill_basis"], "realistic")
            self.assertAlmostEqual(up_legacy[0]["entry"]["price"], 0.55)
            self.assertAlmostEqual(up_real[0]["entry"]["price"], 0.55)
            self.assertLessEqual(
                up_real[0]["exit"]["price"],
                up_legacy[0]["exit"]["price"] - 0.10)
            leg_pnl = up_legacy[0]["exit"]["realized_pnl_usdc"]
            real_pnl = up_real[0]["exit"]["realized_pnl_usdc"]
            self.assertLess(real_pnl, leg_pnl)


if __name__ == "__main__":
    unittest.main()
