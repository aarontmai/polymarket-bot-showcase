"""Tests for the 2026-10-17 hardening round: latency telemetry +
latency-adjusted entry gate, and the execution gateway (entry lock,
window capital envelope, single-position invariant) with venue-truth
adoption. All mocked/offline — no network, no real orders.

Background: reports/forensics-2026-10-17.md — in live mode the bot
stacked ~2,900 shares of orders because fills from uncertain orders
were never applied locally and the strategy kept re-signaling. The
gateway makes that structurally impossible; the latency gate prices
the network delay into entry decisions.
"""

import asyncio
import json
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from bot import Bot
from config import Config
from discovery import MarketWindow
from execution import OrderResult
from gateway import ExecutionGateway, GatewayBlocked
from latency import LatencyTracker, adjusted_entry, token_price_drift
from reporting import Reporter
from strategy import Position, Signal

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}


def make_window() -> MarketWindow:
    start = datetime.now(timezone.utc) - timedelta(seconds=300)
    return MarketWindow(
        slug="btc-updown-15m-1792261800", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start, window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test")


class VenueStub:
    """Live adapter stub with a positions surface and programmable
    place results (mirrors the venue the gateway expects)."""

    LIVE_IMPLEMENTED = True

    def __init__(self, results=None, venue=None):
        self.placed: list[dict] = []
        self._results = list(results or [])
        self.venue_position = dict(venue or EMPTY_VENUE)
        self.latency = None

    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares):
        self.placed.append({"side": side, "label": label, "shares": shares,
                            "limit_price": limit_price})
        if self._results:
            return self._results.pop(0)
        return OrderResult(order_id=f"stub-{len(self.placed)}",
                           status="filled", filled_shares=shares,
                           avg_price=limit_price)

    async def cancel_order(self, order_id):
        return OrderResult(order_id=order_id, status="cancelled")

    async def get_available_balance(self):
        return 2500.0

    async def get_market_position(self, slug):
        return dict(self.venue_position)


def make_live_bot(tmp: str, adapter) -> Bot:
    cfg = Config()
    cfg.dry_run = False
    bot = Bot(cfg, adapter=adapter, reporter=Reporter(tmp),
              state_path=os.path.join(tmp, "state.json"))
    bot.window = make_window()
    # Phase 2 gates (prompt 01): entries require fresh US books
    # for both legs — seed them so this file's own subject is
    # exercised, not the gate.
    for _tok in (UP, DOWN):
        bot.us_book_cache.register(_tok).apply_snapshot(
            [{"price": 0.54, "size": 500.0}],
            [{"price": 0.55, "size": 500.0}])
    return bot


def buy_signal(label="UP", shares=10.0, price=0.50, fair=0.60) -> Signal:
    return Signal(kind="BUY", label=label,
                  token_id=UP if label == "UP" else DOWN,
                  limit_price=price, shares=shares, usdc=shares * price,
                  fair=fair, edge_cents=10.0, reason="test",
                  ask_price=price)


def read_events(tmp: str) -> list[dict]:
    path = os.path.join(tmp, "events.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(x) for x in fh if x.strip()]


# --------------------------------------------------------------------- latency
class TestLatencyTracker(unittest.TestCase):
    def test_median_and_p95_math(self):
        tracker = LatencyTracker(200)
        for i in range(1, 101):
            tracker.record("create", float(i) / 1000.0)  # seconds: 1..100 ms
        snap = tracker.stats()
        self.assertAlmostEqual(snap["median_ms"], 50.5)
        self.assertAlmostEqual(snap["p95_ms"], 95.0)
        self.assertEqual(snap["count"], 100)
        self.assertAlmostEqual(tracker.p95_seconds("create"), 0.095)

    def test_per_method_isolation_and_window_cap(self):
        tracker = LatencyTracker(5)
        for i in range(7):
            tracker.record("balances", 0.1)
        self.assertEqual(tracker.stats()["count"], 5)
        self.assertIsNone(tracker.p95_seconds("create"))
        self.assertIsNotNone(tracker.last_sample_age())

    def test_empty_tracker(self):
        tracker = LatencyTracker(10)
        self.assertIsNone(tracker.p95_seconds())
        self.assertIsNone(tracker.last_sample_age())
        self.assertIsNone(tracker.stats())


class TestDriftAndAdjustedEntry(unittest.TestCase):
    def test_drift_zero_cases(self):
        # Zero delay -> zero drift, always.
        self.assertEqual(token_price_drift(
            spot=100_000, strike=100_000, sigma_per_sec=1e-3,
            tau_seconds=600, delay_seconds=0), 0.0)
        # Unusable vol (sigma=0) -> the module's conservative ATM
        # worst-case fallback, NOT zero (documented in latency.py).
        self.assertGreater(token_price_drift(
            spot=100_000, strike=100_000, sigma_per_sec=0.0,
            tau_seconds=600, delay_seconds=30), 0.0)

    def test_drift_atm_exceeds_deep_itm_and_grows_with_delay(self):
        atm = token_price_drift(spot=100_000, strike=100_000,
                                sigma_per_sec=2e-4, tau_seconds=600,
                                delay_seconds=20)
        itm = token_price_drift(spot=103_000, strike=100_000,
                                sigma_per_sec=2e-4, tau_seconds=600,
                                delay_seconds=20)
        longer = token_price_drift(spot=100_000, strike=100_000,
                                   sigma_per_sec=2e-4, tau_seconds=600,
                                   delay_seconds=60)
        self.assertGreater(atm, itm)
        self.assertGreater(longer, atm)
        self.assertLessEqual(longer, 0.50)

    def test_adjusted_entry_math(self):
        # Gate formulation (bot.py): adjusted edge cents vs the floor.
        ok = adjusted_entry(ask=0.50, fair=0.60, drift=0.0)
        self.assertAlmostEqual(ok["adjusted_expected_return"], 0.20)
        self.assertAlmostEqual(ok["adjusted_edge_cents"], 10.0)
        self.assertGreaterEqual(ok["adjusted_edge_cents"], 3.0)
        bad = adjusted_entry(ask=0.50, fair=0.60, drift=0.08)
        self.assertAlmostEqual(bad["adjusted_ask"], 0.58)
        self.assertLess(bad["adjusted_edge_cents"], 3.0)  # below floor
        self.assertLess(bad["adjusted_expected_return"],
                        ok["adjusted_expected_return"])


# --------------------------------------------------------------------- gateway
class TestGatewayUnits(unittest.TestCase):
    def setUp(self):
        self.cfg = Config()
        self.cfg.dry_run = False
        self.gw = ExecutionGateway(self.cfg)

    def test_entry_lock_blocks_second_entry_until_confirmed(self):
        async def run():
            adapter = VenueStub(results=[
                OrderResult(order_id="u1", status="open", confirmed=False,
                            message="read-back failed")])
            key1 = self.gw.next_key("slug")
            result = await self.gw.place(
                adapter, key=key1, side="BUY", label="UP", current=None,
                additional_usd=10.0, override_fired=False,
                place_kwargs=dict(window=None, label="UP", instrument_id=UP,
                                  side="BUY", limit_price=0.5, shares=10.0))
            self.assertFalse(result.confirmed)
            self.assertTrue(self.gw.lock_engaged())
            with self.assertRaises(GatewayBlocked) as ctx:
                await self.gw.place(
                    adapter, key=self.gw.next_key("slug"), side="BUY",
                    label="UP", current=None, additional_usd=10.0,
                    override_fired=False,
                    place_kwargs=dict(window=None, label="UP",
                                      instrument_id=UP, side="BUY",
                                      limit_price=0.5, shares=10.0))
            self.assertEqual(ctx.exception.kind, "entry_lock")
            self.assertEqual(len(adapter.placed), 1)  # never reached venue
            self.gw.confirm(key1)
            self.assertFalse(self.gw.lock_engaged())

        asyncio.run(run())

    def test_envelope_blocks_past_cap_using_venue_cost(self):
        # Venue-adopted position already carries $480 of cost.
        self.gw.begin_window("slug", {"net": 900.0, "avg_px": 0.5333,
                                      "cost": 480.0})
        self.assertAlmostEqual(self.gw.window_committed_usd, 480.0)
        reason = self.gw.check_envelope(40.0, override_fired=False)
        self.assertIsNotNone(reason)          # 480 + 40 > 500 cap
        self.assertIsNone(self.gw.check_envelope(10.0, override_fired=False))
        # RR override raises the envelope cap to $1,000 for that entry.
        self.assertIsNone(self.gw.check_envelope(40.0, override_fired=True))

    def test_adoption_of_preexisting_net_with_venue_avgpx(self):
        adopted = self.gw.adopt(
            {"net": -120.5, "avg_px": 0.60, "cost": -72.30,
             "qty_bought": 0.0, "qty_sold": 120.5},
            up_token_id=UP, down_token_id=DOWN, entry_spot=100_000.0,
            now=time.time())
        self.assertIsNotNone(adopted)
        self.assertEqual(adopted.label, "DOWN")
        self.assertAlmostEqual(adopted.shares, 120.5)
        # avgPx is the held leg's OWN price — adopted verbatim, no
        # 1-avgPx mirror (the mirror was the Class 6 defect).
        self.assertAlmostEqual(adopted.entry_price, 0.60)
        self.assertAlmostEqual(self.gw.window_committed_usd, 72.30)
        flat = self.gw.adopt(dict(EMPTY_VENUE), up_token_id=UP,
                             down_token_id=DOWN, entry_spot=0.0,
                             now=time.time())
        self.assertIsNone(flat)
        long = self.gw.adopt(
            {"net": 42.0, "avg_px": 0.44, "cost": 18.48},
            up_token_id=UP, down_token_id=DOWN, entry_spot=0.0,
            now=time.time())
        self.assertEqual(long.label, "UP")
        self.assertAlmostEqual(long.entry_price, 0.44)

    def test_flip_requires_flatten_first(self):
        current = Position(token_id=DOWN, label="DOWN", shares=50.0,
                           entry_price=0.40, entry_spot=100_000.0,
                           opened_ts=time.time())
        self.assertIsNotNone(self.gw.check_direction(
            current=current, side="BUY", label="UP"))
        self.assertIsNone(self.gw.check_direction(
            current=current, side="BUY", label="DOWN"))   # add: fine
        self.assertIsNone(self.gw.check_direction(
            current=current, side="SELL", label="DOWN"))  # reduce: fine
        with self.assertRaises(GatewayBlocked) as ctx:
            self.gw.assert_can_enter(
                side="BUY", label="UP", current=current,
                additional_usd=10.0, override_fired=False)
        self.assertEqual(ctx.exception.kind, "direction_flip")


# ------------------------------------------------------------- bot integration
class TestBotGatewayIntegration(unittest.TestCase):
    def test_entry_lock_end_to_end(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                adapter = VenueStub(results=[
                    OrderResult(order_id="u1", status="open",
                                filled_shares=0.0, confirmed=False,
                                message="read-back failed")])
                bot = make_live_bot(tmp, adapter)
                await bot._execute(buy_signal(), spot=100_000.0)
                self.assertEqual(len(adapter.placed), 1)
                self.assertTrue(bot.gateway.lock_engaged())
                # Second entry refused by the lock — never placed.
                await bot._execute(buy_signal(), spot=100_000.0)
                self.assertEqual(len(adapter.placed), 1)
                blocks = [e for e in read_events(tmp)
                          if e["event"] == "gateway_block"]
                self.assertTrue(any(b["kind"] == "entry_lock" for b in blocks))
                # TTL-style confirmed cancel read releases the lock.
                bot._gateway_confirm_cancel(
                    "u1", OrderResult(order_id="u1", status="cancelled",
                                      filled_shares=0.0, confirmed=True))
                self.assertFalse(bot.gateway.lock_engaged())
                await bot._execute(buy_signal(), spot=100_000.0)
                self.assertEqual(len(adapter.placed), 2)

        asyncio.run(run())

    def test_pre_entry_adoption_blocks_flip_no_halt(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 0.0, "qty_sold": 50.0, "net": -50.0,
                         "avg_px": 0.60, "cost": -30.0, "realized": 0.0}
                adapter = VenueStub(venue=venue)
                bot = make_live_bot(tmp, adapter)
                # Bot's cache is flat; the VENUE holds DOWN 50. A BUY UP
                # would flip the merged position: refused.
                await bot._execute(buy_signal("UP"), spot=100_000.0)
                self.assertEqual(adapter.placed, [])
                self.assertIsNotNone(bot.strategy.position)
                self.assertEqual(bot.strategy.position.label, "DOWN")
                self.assertAlmostEqual(bot.strategy.position.shares, 50.0)
                # avgPx is the held leg's own price (no mirror).
                self.assertAlmostEqual(bot.strategy.position.entry_price, 0.60)
                # Fix 3 (venue-reconciliation spec; the operator's
                # 2026-12-07 report-only policy): the adoption
                # DIVERGED from local expectation, so it is REPORTED
                # via divergence_detected — but entries do NOT halt.
                # (Pre-Fix-3 this asserted the Phase 2 blow-up fuse
                # (a) day-latch here.) The subsequent add to the
                # adopted side is still refused — by the gateway's
                # leg_already_filled invariant (an adopted position
                # is a reconciled fill and closes the leg), not by
                # an entries halt.
                self.assertFalse(bot._entries_halted())
                events = read_events(tmp)
                self.assertEqual(
                    [e for e in events if e["event"] == "fuse_halt"],
                    [])
                divs = [e for e in events
                        if e["event"] == "divergence_detected"]
                self.assertEqual(len(divs), 1)
                self.assertTrue(divs[0]["reconciled"])
                self.assertFalse(divs[0]["entries_halted"])
                await bot._execute(buy_signal("DOWN"), spot=100_000.0)
                self.assertEqual(adapter.placed, [])
                blocks = [e for e in read_events(tmp)
                          if e["event"] == "gateway_block"
                          and e.get("kind") == "leg_already_filled"]
                self.assertEqual(len(blocks), 1)

        asyncio.run(run())

    def test_add_refused_after_adoption_no_fuse(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                venue = {"qty_bought": 0.0, "qty_sold": 50.0, "net": -50.0,
                         "avg_px": 0.60, "cost": -30.0, "realized": 0.0}
                adapter = VenueStub(venue=venue)
                bot = make_live_bot(tmp, adapter)
                # Local state already agrees with the venue (e.g. a
                # restored position): adoption finds no divergence
                # and no fuse fires. The venue reports the DOWN
                # leg's avgPx in leg terms (0.60); the local fill is
                # at that same leg price.
                bot.strategy.apply_buy_fill(DOWN, "DOWN", 50.0, 0.60,
                                            100_000.0, time.time())
                await bot._execute(buy_signal("DOWN"), spot=100_000.0)
                # 2026-12-07 double-fill fix: an adopted position IS
                # a reconciled fill, so the leg is closed to further
                # entries while the cycle is open — the add is
                # refused by the gateway (leg_already_filled), NOT
                # placed. The refusal is a per-order gateway block,
                # not an entries halt: _entries_halted stays False
                # and no divergence fuse fires.
                self.assertEqual(len(adapter.placed), 0)
                self.assertFalse(bot._entries_halted())

        asyncio.run(run())


class TestLatencyGateBot(unittest.TestCase):
    def _bot_with_tracker(self, tmp, create_seconds: float) -> Bot:
        adapter = VenueStub()
        tracker = LatencyTracker(50)
        for _ in range(5):
            tracker.record("create", create_seconds)
        adapter.latency = tracker
        return make_live_bot(tmp, adapter)

    def test_gate_blocks_when_p95_huge_and_vol_high(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._bot_with_tracker(tmp, 60.0)  # 60 s p95 RTT
                sig = buy_signal()
                sig.latency = bot._latency_assessment(sig, 100_000.0, 2e-4)
                self.assertIsNotNone(sig.latency)
                self.assertTrue(sig.latency["blocked"])
                await bot._execute(sig, spot=100_000.0)
                self.assertEqual(bot.adapter.placed, [])
                skips = [e for e in read_events(tmp)
                         if e["event"] == "entry_skip_latency"]
                self.assertEqual(len(skips), 1)
                self.assertFalse(skips[0]["shadow"])
                self.assertIn("adjusted_er", skips[0])
                self.assertIn("drift", skips[0])

        asyncio.run(run())

    def test_gate_passes_when_latency_low(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                bot = self._bot_with_tracker(tmp, 0.1)  # 100 ms p95 RTT
                sig = buy_signal()
                sig.latency = bot._latency_assessment(sig, 100_000.0, 2e-4)
                self.assertFalse(sig.latency["blocked"])
                await bot._execute(sig, spot=100_000.0)
                self.assertEqual(len(bot.adapter.placed), 1)

        asyncio.run(run())

    def test_override_keys_off_adjusted_er(self):
        with tempfile.TemporaryDirectory() as tmp:
            bot = self._bot_with_tracker(tmp, 0.1)
            bot.cfg.rr_override_enabled = True
            sig = buy_signal(price=0.40, fair=0.76)  # raw ER = 90%
            sig.latency = {"adjusted_er": 0.50}      # adjusted ER = 50%
            check = bot._rr_override_check(sig)
            self.assertAlmostEqual(check["expected_return_raw"], 0.90)
            self.assertAlmostEqual(check["expected_return"], 0.50)
            self.assertEqual(check["er_basis"], "latency_adjusted")
            self.assertFalse(check["fired"])  # raw would have fired
            sig.latency = {"adjusted_er": 0.85}
            self.assertTrue(bot._rr_override_check(sig)["fired"])

    def test_dry_run_shadow_never_blocks(self):
        async def run():
            with tempfile.TemporaryDirectory() as tmp:
                cfg = Config()  # dry-run defaults, real DryRunAdapter
                bot = Bot(cfg, reporter=Reporter(tmp),
                          state_path=os.path.join(tmp, "state.json"))
                bot.window = make_window()
                # Phase 2 gates (prompt 01): seed fresh US books.
                for _tok in (UP, DOWN):
                    bot.us_book_cache.register(_tok).apply_snapshot(
                        [{"price": 0.54, "size": 500.0}],
                        [{"price": 0.55, "size": 500.0}])
                sig = buy_signal(price=0.50, fair=0.55)
                # No RTT samples -> delay falls back to the 20 s default;
                # high vol makes the adjusted edge negative: would block.
                sig.latency = bot._latency_assessment(sig, 100_000.0, 3e-4)
                self.assertTrue(sig.latency["blocked"])
                await bot._execute(sig, spot=100_000.0)  # must not raise
                skips = [e for e in read_events(tmp)
                         if e["event"] == "entry_skip_latency"]
                self.assertEqual(len(skips), 1)
                self.assertTrue(skips[0]["shadow"])

        asyncio.run(run())

    def test_status_carries_rtt_fields(self):
        with tempfile.TemporaryDirectory() as tmp:
            reporter = Reporter(tmp)
            reporter.tick_status(
                cash=None, position=None, window_end_ts=None,
                latency={"median_ms": 123.4, "p95_ms": 987.6, "count": 7,
                         "last_ms": 100.0})
            with open(os.path.join(tmp, "status.json"),
                      encoding="utf-8") as fh:
                status = json.load(fh)
            self.assertAlmostEqual(status["api_rtt_median_ms"], 123.4)
            self.assertAlmostEqual(status["api_rtt_p95_ms"], 987.6)


class _FakePortfolio:
    def __init__(self, payload=None, exc=None):
        self._payload = payload
        self._exc = exc

    def positions(self, params):
        if self._exc is not None:
            raise self._exc
        return self._payload


class _FakeAccount:
    def balances(self):
        return {"balances": [{"currency": "USD",
                              "buyingPower": {"value": "123.45"}}]}


class TestUSAdapterPositionsSurface(unittest.TestCase):
    """The live adapter's get_market_position (venue truth for the
    gateway) + latency recording, against a fake SDK client."""

    def _adapter(self, portfolio):
        from execution import PolymarketUSAdapter
        cfg = Config()
        cfg.us_api_key_id = "test-key-id"
        cfg.us_secret_key = "test-secret"

        class _Client:
            pass

        client = _Client()
        client.portfolio = portfolio
        client.account = _FakeAccount()
        return PolymarketUSAdapter(cfg, client=client)

    def test_positions_parsed_and_timed(self):
        async def run():
            payload = {"positions": {"k1": {
                "marketMetadata": {"slug": "cpc-btc-updown-15m-x"},
                "qtyBoughtDecimal": "100.5", "qtySoldDecimal": "150.25",
                "netPositionDecimal": "-49.75",
                "avgPx": {"value": "0.60"}, "cost": {"value": "-29.85"},
                "realized": {"value": "3.25"}}}}
            adapter = self._adapter(_FakePortfolio(payload))
            pos = await adapter.get_market_position("cpc-btc-updown-15m-x")
            self.assertAlmostEqual(pos["net"], -49.75)
            self.assertAlmostEqual(pos["avg_px"], 0.60)
            self.assertAlmostEqual(pos["cost"], -29.85)
            # Timing: the positions call landed in the latency tracker.
            self.assertIsNotNone(adapter.latency.stats("positions"))
            # Balances also timed (and parsed from buyingPower only).
            self.assertAlmostEqual(await adapter.get_available_balance(),
                                   123.45)
            self.assertIsNotNone(adapter.latency.stats("balances"))

        asyncio.run(run())

    def test_positions_absent_slug_is_zero_not_none(self):
        async def run():
            adapter = self._adapter(_FakePortfolio({"positions": {}}))
            pos = await adapter.get_market_position("cpc-btc-updown-15m-x")
            self.assertIsNotNone(pos)
            self.assertEqual(pos["net"], 0.0)

        asyncio.run(run())

    def test_positions_failure_is_none_fail_closed(self):
        async def run():
            adapter = self._adapter(
                _FakePortfolio(exc=RuntimeError("venue down")))
            self.assertIsNone(
                await adapter.get_market_position("cpc-btc-updown-15m-x"))

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
