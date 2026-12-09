"""Regression tests for the 2026-10-21 discovery-race / TLS-blindness
fix (reports/incidents.md Class 7):

  * MarketDiscovery.current_window_with_retry — bounded backoff retry
    through the first ~90 s of a window; a window discovered on a
    later attempt still opens; discovery that never succeeds returns
    None (fails closed) with the failure reason preserved.
  * MarketDiscovery.current_window — no more fall-forward: a FUTURE
    window is never returned as the current one (the 03:15 window
    opened at 03:05 on 2026-10-21, strike from the wrong moment).
  * netutil CA resolution — the egress CA bundle is found and pinned
    (systemd launches lack SSL_CERT_FILE; without it every proxied
    HTTPS call fails CERTIFICATE_VERIFY_FAILED); verify is never off.
  * USBookFeed — venue "market not found" (publication lag) is a
    pending state retried at base cadence, NOT an error feeding the
    exponential backoff.
  * Bot._setup_window wiring — a late discovery still opens the
    window; a failed one fails closed and its discovery detail
    carries the reason (TLS vs not-published is now distinguishable).
"""

import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import netutil
from book import BookCache
from bot import Bot
from config import Config
from discovery import MarketDiscovery, MarketWindow, window_start_epoch
from reporting import Reporter
from usbook import USBookFeed

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


def make_window(start: datetime, slug: str = "btc-updown-15m-test") -> MarketWindow:
    return MarketWindow(
        slug=slug, title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.001, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )


class FakeClock:
    def __init__(self):
        self.t = 1_000_000.0
        self.sleeps: list[float] = []

    def now(self) -> float:
        return self.t

    async def sleep(self, delay: float) -> None:
        self.sleeps.append(delay)
        self.t += delay


class ScriptedDiscovery(MarketDiscovery):
    """current_window() replays a script of results (None = miss)."""

    def __init__(self, script):
        super().__init__()
        self._script = list(script)
        self.attempts = 0

    async def current_window(self):
        self.attempts += 1
        if self._script:
            result = self._script.pop(0)
            if result is None:
                self.last_error = "not published yet"
            return result
        self.last_error = "not published yet"
        return None


class TestDiscoveryRetry(unittest.TestCase):
    def test_window_found_on_later_attempt(self):
        async def run():
            now = datetime.now(timezone.utc)
            window = make_window(now - timedelta(seconds=60))
            disc = ScriptedDiscovery([None, None, None, window])
            clock = FakeClock()
            got = await disc.current_window_with_retry(
                deadline_seconds=90.0, _now=clock.now, _sleep=clock.sleep)
            self.assertIs(got, window)
            self.assertEqual(disc.attempts, 4)
            # Backoff 2 -> 4 -> 8, all inside the 90 s deadline.
            self.assertEqual(clock.sleeps, [2.0, 4.0, 8.0])
            self.assertLessEqual(sum(clock.sleeps), 90.0)
        asyncio.run(run())

    def test_discovery_never_succeeds_fails_closed(self):
        async def run():
            disc = ScriptedDiscovery([])  # always misses
            clock = FakeClock()
            got = await disc.current_window_with_retry(
                deadline_seconds=10.0, _now=clock.now, _sleep=clock.sleep)
            self.assertIsNone(got)
            # Bounded: the last sleep is clamped to the deadline and
            # the loop stops instead of retrying forever.
            self.assertEqual(clock.sleeps, [2.0, 4.0, 4.0])
            self.assertEqual(disc.attempts, 4)
            self.assertEqual(disc.last_error, "not published yet")
        asyncio.run(run())

    def test_immediate_success_never_sleeps(self):
        async def run():
            now = datetime.now(timezone.utc)
            window = make_window(now - timedelta(seconds=60))
            disc = ScriptedDiscovery([window])
            clock = FakeClock()
            got = await disc.current_window_with_retry(
                _now=clock.now, _sleep=clock.sleep)
            self.assertIs(got, window)
            self.assertEqual(clock.sleeps, [])
        asyncio.run(run())


class TestNoFallForward(unittest.TestCase):
    def test_future_window_is_not_returned_as_current(self):
        async def run():
            disc = MarketDiscovery()
            start = window_start_epoch(time.time())

            async def fake_fetch(epoch):
                if epoch == start + 900:  # only the NEXT window exists
                    return make_window(
                        datetime.fromtimestamp(start + 900, tz=timezone.utc),
                        slug=f"btc-updown-15m-{start + 900}")
                return None

            disc.fetch_window = fake_fetch
            self.assertIsNone(await disc.current_window())
        asyncio.run(run())

    def test_current_window_returned_when_published(self):
        async def run():
            disc = MarketDiscovery()
            start = window_start_epoch(time.time())

            async def fake_fetch(epoch):
                if epoch == start:
                    return make_window(
                        datetime.fromtimestamp(start, tz=timezone.utc),
                        slug=f"btc-updown-15m-{start}")
                return None

            disc.fetch_window = fake_fetch
            got = await disc.current_window()
            self.assertIsNotNone(got)
            self.assertEqual(got.slug, f"btc-updown-15m-{start}")
        asyncio.run(run())


class TestCaBundleResolution(unittest.TestCase):
    def test_env_bundle_wins_and_verify_is_never_disabled(self):
        with tempfile.NamedTemporaryFile() as fh:
            with mock.patch.dict(os.environ, {"SSL_CERT_FILE": fh.name}):
                self.assertEqual(netutil.ca_bundle_path(), fh.name)
                self.assertEqual(netutil.httpx_verify(), fh.name)

    def test_egress_candidate_used_when_env_unset(self):
        with tempfile.NamedTemporaryFile() as fh:
            env = {k: v for k, v in os.environ.items()
                   if k != "SSL_CERT_FILE"}
            with mock.patch.dict(os.environ, env, clear=True):
                with mock.patch.object(
                        netutil, "_EGRESS_CA_CANDIDATES", (fh.name,)):
                    self.assertEqual(netutil.ca_bundle_path(), fh.name)

    def test_no_bundle_anywhere_falls_back_to_default_verify(self):
        env = {k: v for k, v in os.environ.items() if k != "SSL_CERT_FILE"}
        with mock.patch.dict(os.environ, env, clear=True):
            with mock.patch.object(netutil, "_EGRESS_CA_CANDIDATES", ()):
                self.assertIsNone(netutil.ca_bundle_path())
                self.assertIs(netutil.httpx_verify(), True)

    def test_ensure_ca_env_pins_bundle_when_unset(self):
        with tempfile.NamedTemporaryFile() as fh:
            env = {k: v for k, v in os.environ.items()
                   if k != "SSL_CERT_FILE"}
            with mock.patch.dict(os.environ, env, clear=True):
                with mock.patch.object(
                        netutil, "_EGRESS_CA_CANDIDATES", (fh.name,)):
                    netutil.ensure_ca_env()
                    self.assertEqual(os.environ.get("SSL_CERT_FILE"),
                                     fh.name)


class TestUsBookPending(unittest.TestCase):
    def test_not_found_is_pending_not_error_and_recovers_fast(self):
        async def run():
            cfg = SimpleNamespace(us_book_poll_seconds=0.02)
            calls = {"n": 0}

            class FakeMarkets:
                def book(self, slug):
                    calls["n"] += 1
                    if calls["n"] <= 3:
                        raise RuntimeError(
                            f'market with slug "{slug}" not found')
                    return {"marketData": {
                        "bids": [{"px": {"value": "0.50"}, "qty": "100"}],
                        "offers": [{"px": {"value": "0.52"}, "qty": "100"}]}}

            feed = USBookFeed(
                cfg, SimpleNamespace(markets=FakeMarkets()), BookCache(),
                slug_cb=lambda: "cpc-btc-updown-15m-2026-10-21-0500z",
                tokens_cb=lambda: (UP, DOWN))
            states: list[str] = []
            feed.status_callback = lambda s, d="": states.append(s)
            task = asyncio.create_task(feed.run())
            try:
                for _ in range(200):
                    if feed._state == "ok":
                        break
                    await asyncio.sleep(0.01)
            finally:
                task.cancel()
            self.assertEqual(feed._state, "ok")
            self.assertIn("pending", states)
            self.assertNotIn("error", states)
            # Publication lag must NOT feed the error backoff counter.
            self.assertEqual(feed._failures, 0)
            self.assertEqual(feed._pending, 0)  # reset on success
        asyncio.run(run())


class RetryDiscovery:
    """Bot-facing fake: current_window_with_retry that misses twice
    (recording backoff sleeps without really sleeping) then finds
    the window — or never finds it when window is None."""

    def __init__(self, window):
        self._window = window
        self.attempts = 0
        self.last_error = None

    async def current_window_with_retry(self, **kwargs):
        for _ in range(2):
            self.attempts += 1
            self.last_error = "not published yet"
            await asyncio.sleep(0)
        self.attempts += 1
        if self._window is not None:
            self.last_error = None
        return self._window


class TestBotSetupWindowWiring(unittest.TestCase):
    def _make_bot(self, tmp: str) -> Bot:
        cfg = Config()
        cfg.dry_run = True
        return Bot(cfg, reporter=Reporter(tmp),
                   state_path=os.path.join(tmp, "state.json"))

    def test_late_discovery_still_opens_window(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._make_bot(tmp)
                now = datetime.now(timezone.utc)
                window = make_window(now - timedelta(seconds=120))
                bot.discovery = RetryDiscovery(window)
                self.assertTrue(await bot._setup_window())
                self.assertIs(bot.window, window)
                events = [json.loads(line) for line in
                          open(os.path.join(tmp, "events.jsonl"))]
                self.assertTrue(any(e["event"] == "window_open"
                                    for e in events))
        asyncio.run(run())

    def test_failed_discovery_fails_closed_with_reason(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._make_bot(tmp)
                fake = RetryDiscovery(None)
                fake.last_error = ("ConnectError: [SSL: "
                                   "CERTIFICATE_VERIFY_FAILED] ...")
                bot.discovery = fake

                async def retry(**kwargs):
                    fake.attempts += 1
                    return None

                fake.current_window_with_retry = retry
                self.assertFalse(await bot._setup_window())
                self.assertIsNone(bot.window)
                self.assertIn("CERTIFICATE_VERIFY_FAILED",
                                bot._discovery_detail)
        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
