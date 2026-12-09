"""Regression tests for the 2026-12-07 live double-fill fix.

Incident (2026-12-08 0630z window, LIVE): entry order
E6MVSJPG15P1 (BUY DOWN) read-back failed, engaging the gateway
entry lock; its TTL cancel at 06:39:43 revealed a 23.06 sh fill
@ 0.71. In the same second, a still-looping evaluation placed a
SECOND BUY DOWN (E6VTXC015P8, 22.29 sh @ 0.74) — PR #6's pacing
guard had serialized the orders correctly, but once the first
order resolved, nothing stopped the second: MAX_POSITION_SIZE_USDC
was enforced only as a per-order sizing cap in Strategy, the
gateway's aggregate envelope is the $500 LIVE_CAPITAL_CAP, and
same-leg adds were explicitly permitted. Combined position:
45.35 sh @ avg 0.732 = $33.19 vs the $25 cap; stopped out at 0.16
for -$25.94.

Fix (gateway.py): a leg with a CONFIRMED BUY fill this window —
however reconciled (place read-back, TTL / window-roll cancel
read, venue adoption) — is closed to further entries while its
position cycle is open (kind=leg_already_filled), and every BUY
is checked against the AGGREGATE position cost for the leg
(accumulated fills / venue-synced cost + working commitments +
new order) vs MAX_POSITION_SIZE_USDC (kind=position_cap).

All mocked/offline — no network, no real orders.
"""

import asyncio
import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Config
from execution import OrderResult
from gateway import ExecutionGateway, GatewayBlocked

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
EMPTY_VENUE = {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
               "avg_px": 0.0, "cost": 0.0, "realized": 0.0}
PKW = dict(window=None, label="DOWN", instrument_id=DOWN, side="BUY",
           limit_price=0.72, shares=23.06)


def filled(order_id, shares, price, confirmed=True):
    return OrderResult(order_id=order_id, status="filled",
                       filled_shares=shares, avg_price=price,
                       confirmed=confirmed)


class PlaceStub:
    def __init__(self, results):
        self._results = list(results)
        self.placed = []

    async def place_limit_order(self, **kwargs):
        self.placed.append(kwargs)
        return self._results.pop(0)


def make_gateway(cap=25.0) -> ExecutionGateway:
    cfg = Config()
    cfg.dry_run = False
    cfg.max_position_size_usdc = cap
    gw = ExecutionGateway(cfg)
    gw.begin_window("slug", dict(EMPTY_VENUE))
    return gw


async def place_buy(gw, adapter, token=DOWN, label="DOWN", usd=16.60,
                    shares=23.06, limit=0.72):
    return await gw.place(
        adapter, key=gw.next_key("slug"), side="BUY", label=label,
        current=None, additional_usd=usd, override_fired=False,
        place_kwargs=dict(PKW, side="BUY", label=label,
                          instrument_id=token, shares=shares,
                          limit_price=limit),
        token_id=token)


class TestReconciledFillClosesLeg(unittest.TestCase):
    def test_ttl_cancel_reconciled_fill_blocks_second_entry(self):
        """Tonight's exact sequence: read-back failure -> lock ->
        TTL cancel reveals the fill -> the next evaluation must NOT
        produce another entry for the leg."""
        async def run():
            gw = make_gateway()
            adapter = PlaceStub([OrderResult(
                order_id="E6MVSJPG15P1", status="open",
                filled_shares=0.0, confirmed=False,
                message="read-back failed; TTL cancel will reconcile")])
            key1 = gw.next_key("slug")
            await gw.place(
                adapter, key=key1, side="BUY", label="DOWN",
                current=None, additional_usd=16.60,
                override_fired=False,
                place_kwargs=dict(PKW), token_id=DOWN)
            self.assertTrue(gw.lock_engaged())
            # The TTL cancel read resolves the order WITH its fill
            # (bot._gateway_confirm_cancel -> gateway.confirm).
            gw.confirm(key1, OrderResult(
                order_id="E6MVSJPG15P1", status="cancelled",
                filled_shares=23.06, avg_price=0.71, confirmed=True))
            self.assertFalse(gw.lock_engaged())
            # Second evaluation (the one that stacked E6VTXC015P8)
            # is refused before any venue call.
            with self.assertRaises(GatewayBlocked) as ctx:
                await place_buy(gw, adapter, usd=16.49, shares=22.29,
                                limit=0.74)
            self.assertEqual(ctx.exception.kind, "leg_already_filled")
            self.assertEqual(len(adapter.placed), 1)
        asyncio.run(run())

    def test_readback_confirmed_fill_closes_leg(self):
        async def run():
            gw = make_gateway()
            adapter = PlaceStub([filled("a", 20.0, 0.75)])
            await place_buy(gw, adapter, usd=15.0, shares=20.0,
                            limit=0.75)
            with self.assertRaises(GatewayBlocked) as ctx:
                await place_buy(gw, adapter, usd=5.0, shares=6.0,
                                limit=0.75)
            self.assertEqual(ctx.exception.kind, "leg_already_filled")
            self.assertEqual(len(adapter.placed), 1)
        asyncio.run(run())

    def test_partial_fill_then_cancel_read_closes_leg(self):
        async def run():
            gw = make_gateway()
            adapter = PlaceStub([OrderResult(
                order_id="p1", status="partial", filled_shares=10.0,
                avg_price=0.70, confirmed=True)])
            key = gw.next_key("slug")
            await gw.place(
                adapter, key=key, side="BUY", label="DOWN",
                current=None, additional_usd=16.60,
                override_fired=False,
                place_kwargs=dict(PKW), token_id=DOWN)
            # TTL cancel resolves the working order, fills stand.
            gw.confirm(key, OrderResult(
                order_id="p1", status="cancelled", filled_shares=10.0,
                avg_price=0.70, confirmed=True))
            with self.assertRaises(GatewayBlocked) as ctx:
                await place_buy(gw, adapter, usd=5.0, shares=6.0,
                                limit=0.75)
            self.assertEqual(ctx.exception.kind, "leg_already_filled")
            self.assertEqual(len(adapter.placed), 1)
        asyncio.run(run())

    def test_adopted_venue_position_closes_leg(self):
        """A fill discovered by venue adoption (no order through
        this gateway instance) closes the leg too."""
        gw = make_gateway()
        venue = {"qty_bought": 23.06, "qty_sold": 0.0, "net": -23.06,
                 "avg_px": 0.724, "cost": 16.703, "realized": 0.0}
        pos = gw.adopt(venue, up_token_id=UP, down_token_id=DOWN,
                       entry_spot=47585.88, now=1796711983.0)
        self.assertIsNotNone(pos)
        with self.assertRaises(GatewayBlocked) as ctx:
            gw.assert_can_enter(side="BUY", label="DOWN", current=pos,
                                additional_usd=16.49,
                                override_fired=False, token_id=DOWN)
        self.assertEqual(ctx.exception.kind, "leg_already_filled")

    def test_exit_never_blocked_by_leg_closure(self):
        async def run():
            gw = make_gateway()
            adapter = PlaceStub([filled("a", 20.0, 0.75),
                                 filled("x", 20.0, 0.60)])
            await place_buy(gw, adapter, usd=15.0, shares=20.0,
                            limit=0.75)
            result = await gw.place(
                adapter, key=gw.next_key("slug"), side="SELL",
                label="DOWN", current=None, additional_usd=0.0,
                override_fired=False,
                place_kwargs=dict(PKW, side="SELL", label="DOWN"),
                token_id=DOWN)
            self.assertEqual(result.status, "filled")
        asyncio.run(run())

    def test_reentry_allowed_after_confirmed_flatten(self):
        """Leg closure lasts only while the position cycle is open:
        a venue sync showing flat completes the round trip and a
        fresh entry is allowed again."""
        async def run():
            gw = make_gateway()
            adapter = PlaceStub([filled("a", 20.0, 0.75),
                                 filled("b", 20.0, 0.75)])
            await place_buy(gw, adapter, usd=15.0, shares=20.0,
                            limit=0.75)
            gw.sync_venue(dict(EMPTY_VENUE))
            result = await place_buy(gw, adapter, usd=15.0,
                                     shares=20.0, limit=0.75)
            self.assertEqual(result.status, "filled")
        asyncio.run(run())


class TestAggregatePositionCap(unittest.TestCase):
    def test_synced_position_cost_counts_against_cap(self):
        """Position cost synced from the venue (begin_window
        baseline, no fill through this gateway) + a new entry that
        would push the total over MAX_POSITION_SIZE_USDC is refused;
        a small enough add is not the cap's business."""
        gw = make_gateway()
        venue = {"qty_bought": 30.0, "qty_sold": 0.0, "net": -30.0,
                 "avg_px": 0.667, "cost": 20.0, "realized": 0.0}
        gw.begin_window("slug", venue)
        with self.assertRaises(GatewayBlocked) as ctx:
            gw.assert_can_enter(side="BUY", label="DOWN", current=None,
                                additional_usd=10.0,
                                override_fired=False, token_id=DOWN)
        self.assertEqual(ctx.exception.kind, "position_cap")
        # $20 + $4 = $24 <= $25: the cap check itself passes (other
        # invariants are not this test's subject).
        self.assertIsNone(gw.check_position_cap(DOWN, 4.0))

    def test_first_entry_at_cap_passes(self):
        gw = make_gateway()
        self.assertIsNone(gw.check_position_cap(DOWN, 25.0))
        blocked = gw.check_position_cap(DOWN, 25.01)
        self.assertIsNotNone(blocked)


if __name__ == "__main__":
    unittest.main()
