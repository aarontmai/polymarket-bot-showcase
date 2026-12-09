"""Reporting module: events.jsonl schema + status.json maintenance."""

import json
import os
import sys
import tempfile
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from reporting import Reporter


class TestReporting(unittest.TestCase):
    def test_events_and_status(self):
        with tempfile.TemporaryDirectory() as tmp:
            rep = Reporter(tmp)
            now = time.time()
            rep.window_open(slug="btc-updown-15m-1", title="t", strike=100.0,
                            strike_source="spot_snapshot", start_ts=now,
                            end_ts=now + 900, tick_size=0.01,
                            min_order_size=5.0)
            rep.entry(slug="btc-updown-15m-1", leg="UP", price=0.40,
                      shares=100.0, fair_value=0.73, edge_cents=33.0,
                      kelly_fraction=0.55, kelly_multiplier=1.1,
                      greed={"margin_factor": 0.9,
                             "effective_margin_cents": 1.8,
                             "kelly_multiplier": 1.1,
                             "tp_premium_cents": 0.0})
            rep.exit(slug="btc-updown-15m-1", leg="UP", reason="take_profit",
                     price=0.74, shares=100.0, pnl=34.0)
            rep.window_close(slug="btc-updown-15m-1", result="win",
                             window_pnl=34.0, cumulative_pnl=34.0,
                             windows_traded=1, wins=1)
            rep.auth_check(ok=True, detail="balance endpoint reachable")

            with open(rep.events_path, encoding="utf-8") as fh:
                events = [json.loads(line) for line in fh if line.strip()]
            kinds = [e["event"] for e in events]
            self.assertEqual(kinds, ["window_open", "entry", "exit",
                                     "window_close", "auth_check"])
            for e in events:
                self.assertIn("ts", e)
                self.assertIn("epoch", e)
            entry = events[1]
            self.assertEqual(entry["leg"], "UP")
            self.assertEqual(entry["greed"]["margin_factor"], 0.9)
            self.assertEqual(events[2]["reason"], "take_profit")

            with open(rep.status_path, encoding="utf-8") as fh:
                status = json.load(fh)
            self.assertEqual(status["mode"], "dry_run")
            self.assertEqual(status["windows_traded"], 1)
            self.assertEqual(status["wins"], 1)
            self.assertEqual(status["cumulative_pnl_usdc"], 34.0)
            self.assertIsNone(status["current_window"])
            self.assertIsNotNone(status["last_event_ts"])

    def test_feed_status_updates_status_file(self):
        with tempfile.TemporaryDirectory() as tmp:
            rep = Reporter(tmp)
            rep.feed_status(feed="spot", state="rest-fallback",
                            detail="3 consecutive WS failures")
            with open(rep.status_path, encoding="utf-8") as fh:
                status = json.load(fh)
            self.assertEqual(status["feed_mode"]["spot"], "rest-fallback")


if __name__ == "__main__":
    unittest.main()
