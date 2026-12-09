"""External mini heartbeat (tools/mini_heartbeat_check.py): the pure
verdict logic — fresh / stale / unparseable status, and the watchdog
escalation annotation."""

import importlib.util
import os
import sys
import unittest
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

_SPEC = importlib.util.spec_from_file_location(
    "mini_heartbeat_check",
    os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                 "tools", "mini_heartbeat_check.py"))
hb = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(hb)


def _payload(age_seconds, **extra):
    now = datetime.now(timezone.utc).timestamp()
    from datetime import timedelta
    ts = datetime.fromtimestamp(now - age_seconds, tz=timezone.utc)
    payload = {"mode": "live", "updated_ts": ts.isoformat()}
    payload.update(extra)
    return payload


class TestHeartbeat(unittest.TestCase):
    def test_fresh_status_is_ok(self):
        now = datetime.now(timezone.utc).timestamp()
        code, msg = hb.evaluate(_payload(30), now=now, max_age=600)
        self.assertEqual(code, 0)
        self.assertIn("OK", msg)

    def test_stale_status_exits_1(self):
        now = datetime.now(timezone.utc).timestamp()
        code, msg = hb.evaluate(_payload(3600), now=now, max_age=600)
        self.assertEqual(code, 1)
        self.assertIn("STALE", msg)

    def test_missing_timestamp_is_stale(self):
        now = datetime.now(timezone.utc).timestamp()
        code, msg = hb.evaluate({"mode": "live"}, now=now, max_age=600)
        self.assertEqual(code, 1)

    def test_watchdog_escalation_is_annotated(self):
        now = datetime.now(timezone.utc).timestamp()
        payload = _payload(30, watchdog={
            "escalated": True,
            "signals": {"spot_feed": {"escalated": True},
                        "book_feed": {"escalated": False}}})
        code, msg = hb.evaluate(payload, now=now, max_age=600)
        self.assertEqual(code, 0)
        self.assertIn("spot_feed", msg)


if __name__ == "__main__":
    unittest.main()
