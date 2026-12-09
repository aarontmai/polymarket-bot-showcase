"""Dead-man's switch (watchdog.py): liveness signals, alert/escalate/
recover transitions, and the supervisor-facing status flag."""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from watchdog import LivenessWatchdog


class _Clock:
    def __init__(self):
        self.t = 1_000_000.0

    def __call__(self):
        return self.t

    def advance(self, seconds):
        self.t += seconds


def _make(dry_run=True, **overrides):
    clock = _Clock()
    events = []
    status = {}
    ages = {"spot": 0.0, "book": 0.0}
    kwargs = dict(
        dry_run=dry_run,
        emit_fn=lambda event, **kw: events.append((event, kw)),
        set_status_fn=lambda **kw: status.update(kw),
        spot_age_fn=lambda: ages["spot"],
        book_age_fn=lambda: ages["book"],
        now_fn=clock,
        startup_grace_seconds=120.0,
    )
    kwargs.update(overrides)
    wd = LivenessWatchdog(**kwargs)
    return wd, clock, events, status, ages


class TestWatchdog(unittest.TestCase):
    def test_healthy_signals_stay_ok(self):
        wd, clock, events, status, ages = _make()
        wd.note_window_open("slug-1")
        clock.advance(300)
        payload = wd.check_once()
        self.assertTrue(payload["ok"])
        self.assertFalse(payload["escalated"])
        self.assertEqual(events, [])

    def test_startup_grace_suppresses_alerts(self):
        wd, clock, events, status, ages = _make()
        ages["spot"] = float("inf")  # feed not connected yet
        clock.advance(60)  # inside the 120 s grace
        payload = wd.check_once()
        self.assertTrue(payload["ok"])
        self.assertEqual(events, [])

    def test_spot_stale_alerts_once_then_escalates(self):
        wd, clock, events, status, ages = _make()
        wd.note_window_open("slug-1")
        clock.advance(200)  # past startup grace
        ages["spot"] = 61.0  # past the 60 s warn bound
        wd.check_once()
        wd.check_once()  # no duplicate alert within the episode
        alerts = [e for e in events if e[0] == "watchdog_alert"]
        self.assertEqual(len(alerts), 1)
        self.assertEqual(alerts[0][1]["signal"], "spot_feed")
        # Escalation: failing for feed_stale - feed_warn = 60 s more.
        clock.advance(61)
        payload = wd.check_once()
        self.assertTrue(payload["escalated"])
        self.assertTrue(payload["restart_requested"])  # paper mode
        esc = [e for e in events if e[0] == "watchdog_escalated"]
        self.assertEqual(len(esc), 1)
        self.assertEqual(status["watchdog"]["signals"]["spot_feed"]
                         ["escalated"], True)

    def test_live_escalation_never_requests_restart(self):
        wd, clock, events, status, ages = _make(dry_run=False)
        wd.note_window_open("slug-1")
        clock.advance(200)
        ages["book"] = 500.0
        wd.check_once()
        clock.advance(120)
        payload = wd.check_once()
        self.assertTrue(payload["escalated"])
        self.assertFalse(payload["restart_requested"])  # LIVE: report-only
        esc = [e for e in events if e[0] == "watchdog_escalated"]
        self.assertEqual(esc[0][1]["restart_requested"], False)

    def test_recovery_clears_episode(self):
        wd, clock, events, status, ages = _make()
        wd.note_window_open("slug-1")
        clock.advance(200)
        ages["spot"] = 300.0
        wd.check_once()
        clock.advance(120)
        wd.check_once()
        ages["spot"] = 1.0
        payload = wd.check_once()
        self.assertTrue(payload["ok"])
        self.assertFalse(payload["escalated"])
        kinds = [e[0] for e in events]
        self.assertIn("watchdog_recovered", kinds)

    def test_missing_window_open_alerts_and_escalates(self):
        wd, clock, events, status, ages = _make()
        clock.advance(120 + 961)  # grace + past the 960 s alert bound
        wd.check_once()
        alerts = [e for e in events
                  if e[0] == "watchdog_alert"
                  and e[1]["signal"] == "window_open"]
        self.assertEqual(len(alerts), 1)
        clock.advance(901)  # full-window grace
        payload = wd.check_once()
        self.assertTrue(payload["signals"]["window_open"]["escalated"])

    def test_window_open_notes_keep_signal_healthy(self):
        wd, clock, events, status, ages = _make()
        for _ in range(4):
            clock.advance(800)
            wd.note_window_open("slug-x")
            wd.check_once()
        self.assertEqual([e for e in events if e[0] == "watchdog_alert"],
                         [])

    def test_event_loop_lag_alert(self):
        wd, clock, events, status, ages = _make()
        wd.note_window_open("slug-1")
        clock.advance(200)
        wd.note_loop_lag(6.0)  # > 5 s warn
        wd.check_once()
        alerts = [e for e in events
                  if e[0] == "watchdog_alert"
                  and e[1]["signal"] == "event_loop"]
        self.assertEqual(len(alerts), 1)


if __name__ == "__main__":
    unittest.main()
