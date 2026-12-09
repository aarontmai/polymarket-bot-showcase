"""Venue-call token bucket (callbudget.py): priority classes, the
exit reserve, bounded waits, and the bypass liveness path."""

import asyncio
import os
import sys
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from callbudget import CallBudget


class TestCallBudget(unittest.IsolatedAsyncioTestCase):
    async def test_grants_immediately_when_tokens_available(self):
        budget = CallBudget(capacity=5, refill_per_sec=1.0)
        self.assertTrue(await budget.acquire("entry"))
        self.assertTrue(await budget.acquire("telemetry"))
        self.assertEqual(budget.stats["entry"]["granted"], 1)

    async def test_exit_never_waits_and_draws_reserve(self):
        budget = CallBudget(capacity=0, refill_per_sec=0.0,
                            reserve_tokens=2)
        started = time.monotonic()
        self.assertTrue(await budget.acquire("exit"))
        self.assertTrue(await budget.acquire("exit"))
        self.assertLess(time.monotonic() - started, 0.5)
        self.assertEqual(budget.stats["exit"]["reserve_draws"], 2)
        # Reserve empty: exits STILL proceed immediately (bypass).
        self.assertTrue(await budget.acquire("exit"))
        self.assertEqual(budget.stats["exit"]["reserve_bypass"], 1)

    async def test_entry_waits_for_refill(self):
        budget = CallBudget(capacity=1, refill_per_sec=50.0,
                            max_wait={"entry": 2.0})
        self.assertTrue(await budget.acquire("entry"))  # drains the token
        started = time.monotonic()
        self.assertTrue(await budget.acquire("entry"))
        elapsed = time.monotonic() - started
        self.assertGreaterEqual(elapsed, 0.01)  # it actually waited
        self.assertLess(elapsed, 1.0)
        self.assertEqual(budget.stats["entry"]["waited"], 1)

    async def test_bypass_after_max_wait_reports_event(self):
        seen = []
        budget = CallBudget(
            capacity=0, refill_per_sec=0.01, reserve_tokens=0,
            max_wait={"telemetry": 0.05},
            event_callback=lambda kind, payload: seen.append((kind, payload)),
            event_sample_seconds=0.0)
        granted = await budget.acquire("telemetry")
        self.assertFalse(granted)  # proceeded on the bypass path
        self.assertEqual(budget.stats["telemetry"]["bypassed"], 1)
        self.assertEqual([k for k, _ in seen], ["venue_call_deferred"])
        self.assertEqual(seen[0][1]["call_class"], "telemetry")

    async def test_unknown_class_maps_to_telemetry(self):
        budget = CallBudget(capacity=1, refill_per_sec=1.0)
        self.assertTrue(await budget.acquire("something-else"))
        self.assertEqual(budget.stats["telemetry"]["granted"], 1)

    async def test_concurrent_entries_serialize_on_refill(self):
        budget = CallBudget(capacity=1, refill_per_sec=100.0,
                            max_wait={"entry": 5.0})
        results = await asyncio.gather(
            *[budget.acquire("entry") for _ in range(4)])
        self.assertTrue(all(results))

    def test_snapshot_shape(self):
        budget = CallBudget(capacity=7, refill_per_sec=3.0,
                            reserve_tokens=2)
        snap = budget.snapshot()
        self.assertEqual(snap["capacity"], 7.0)
        self.assertIn("exit", snap["classes"])
        self.assertIn("tokens", snap)


if __name__ == "__main__":
    unittest.main()
