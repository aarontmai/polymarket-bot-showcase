"""PolymarketUSAdapter create-RECONCILIATION tests (mocked SDK client,
no network, no real credentials, no orders near the venue).

Motivating incident (2026-10-17): the bot's first live orders.create
raised "Request timed out" (SDK default timeout 30 s vs ~18 s API
latency through this VM's proxy). A create timeout is ambiguous — the
order may have landed. These tests pin the required behavior:

  * timeout-then-landed  -> the order is ADOPTED via orders.list and
    flows through the normal result/TTL-cancel path;
  * timeout-then-absent  -> rejected, only after absence is confirmed,
    and the create was called EXACTLY ONCE (never blind-retried);
  * a non-matching open order is NOT adopted;
  * a definitive 4xx rejection is NOT reconciled (nothing landed);
  * a create response with no order id is treated as ambiguous too;
  * the production SDK client is constructed with timeout=60 s;
  * get_available_balance uses ONLY the USD row's buyingPower.
"""

import asyncio
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import httpx
from polymarket_us import APITimeoutError, BadRequestError

from config import Config
from discovery import MarketWindow
from execution import PolymarketUSAdapter

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"
US_SLUG = "cpc-btc-updown-15m-2026-10-17-1830z"


def make_window() -> MarketWindow:
    start = datetime(2026, 10, 17, 18, 30, tzinfo=timezone.utc)
    return MarketWindow(
        slug="btc-updown-15m-1792261800", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start,
        window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )


def landed_order(**overrides) -> dict:
    """An open-orders-list entry matching a BUY DOWN 129.89 sh @ leg
    0.45 create: BUY_SHORT intent, YES-side price 0.55, created now."""
    order = {
        "id": "ord-landed",
        "marketSlug": US_SLUG,
        "intent": "ORDER_INTENT_BUY_SHORT",
        "price": {"value": "0.55", "currency": "USD"},
        "quantity": 129.89,
        "cumQuantity": 0,
        "state": "ORDER_STATE_NEW",
        "createTime": datetime.now(timezone.utc).isoformat(),
    }
    order.update(overrides)
    return order


def timeout_error() -> APITimeoutError:
    req = httpx.Request("POST", "https://api.polymarket.us/v1/orders")
    return APITimeoutError(request=req)


class FakeOrders:
    def __init__(self, parent):
        self.parent = parent

    def create(self, params):
        self.parent.created.append(params)
        if self.parent.create_exc is not None:
            raise self.parent.create_exc
        return self.parent.create_resp

    def list(self, params=None):
        self.parent.list_calls.append(params)
        if self.parent.list_script:
            return {"orders": self.parent.list_script.pop(0)}
        return {"orders": list(self.parent.open_orders)}

    def retrieve(self, order_id):
        return {"order": self.parent.order_state}

    def cancel(self, order_id, params):
        self.parent.cancelled.append((order_id, params))
        return None


class FakeAccount:
    def __init__(self, parent):
        self.parent = parent

    def balances(self):
        return {"balances": self.parent.balances}


class FakeClient:
    def __init__(self):
        self.created: list[dict] = []
        self.cancelled: list[tuple] = []
        self.list_calls: list = []
        self.create_exc: Exception | None = None
        self.create_resp: dict = {"id": "ord-1", "executions": []}
        self.list_script: list[list[dict]] = []
        self.open_orders: list[dict] = []
        self.order_state = {
            "id": "ord-landed", "state": "ORDER_STATE_CANCELED",
            "cumQuantity": 0,
        }
        self.balances = [
            {"currency": "USD", "buyingPower": 1000.00,
             "assetAvailable": 100.0, "currentBalance": 1060.00},
        ]
        self.orders = FakeOrders(self)
        self.account = FakeAccount(self)


def make_cfg() -> Config:
    cfg = Config()
    cfg.us_api_key_id = "test-key-id"          # dummy values, never leave
    cfg.us_secret_key = "test-secret-key"      # the test process
    return cfg


def make_adapter(client) -> PolymarketUSAdapter:
    adapter = PolymarketUSAdapter(make_cfg(), client=client)
    # Shrink reconciliation so tests run in well under a second.
    adapter.reconcile_window_seconds = 0.6
    adapter.reconcile_poll_seconds = 0.05
    return adapter


class TestCreateReconciliation(unittest.TestCase):
    def test_timeout_then_landed_is_adopted(self):
        async def run():
            client = FakeClient()
            client.create_exc = timeout_error()
            # First poll: nothing yet. Second poll: the order landed.
            client.list_script = [[], [landed_order()]]
            adapter = make_adapter(client)
            result = await adapter.place_limit_order(
                window=make_window(), label="DOWN", instrument_id=DOWN,
                side="BUY", limit_price=0.45, shares=129.89)
            self.assertEqual(result.order_id, "ord-landed")
            self.assertEqual(result.status, "open")
            self.assertEqual(result.filled_shares, 0.0)
            self.assertIn("adopted", result.message)
            # NEVER blind-retry: exactly one create was attempted.
            self.assertEqual(len(client.created), 1)
            # The adopted order is tracked, so the bot's TTL-cancel
            # flow can manage it end-to-end.
            self.assertIn("ord-landed", adapter._orders)
            final = await adapter.cancel_order("ord-landed")
            self.assertEqual(client.cancelled,
                             [("ord-landed", {"marketSlug": US_SLUG})])
            self.assertEqual(final.status, "cancelled")

        asyncio.run(run())

    def test_timeout_then_landed_partial_fill_converts_price(self):
        async def run():
            client = FakeClient()
            client.create_exc = timeout_error()
            # DOWN leg partially filled: venue avgPx is YES-side 0.66,
            # which is the Down leg at 0.34.
            client.open_orders = [landed_order(
                id="ord-p", intent="ORDER_INTENT_BUY_SHORT",
                price={"value": "0.66", "currency": "USD"},
                quantity=100.0, cumQuantity=40,
                state="ORDER_STATE_PARTIALLY_FILLED",
                avgPx={"value": "0.66", "currency": "USD"},
                commissionNotionalTotalCollected={"value": "0.05",
                                                  "currency": "USD"})]
            adapter = make_adapter(client)
            result = await adapter.place_limit_order(
                window=make_window(), label="DOWN", instrument_id=DOWN,
                side="BUY", limit_price=0.34, shares=100.0)
            self.assertEqual(result.order_id, "ord-p")
            self.assertEqual(result.status, "partial")
            self.assertEqual(result.filled_shares, 40.0)
            self.assertAlmostEqual(result.avg_price, 0.34)
            self.assertAlmostEqual(result.fee_paid, 0.05)

        asyncio.run(run())

    def test_timeout_then_absent_is_rejected_create_called_once(self):
        async def run():
            client = FakeClient()
            client.create_exc = timeout_error()
            client.open_orders = []  # nothing ever appears
            adapter = make_adapter(client)
            result = await adapter.place_limit_order(
                window=make_window(), label="DOWN", instrument_id=DOWN,
                side="BUY", limit_price=0.45, shares=129.89)
            self.assertEqual(result.status, "rejected")
            self.assertIn("confirmed absent", result.message)
            self.assertEqual(len(client.created), 1)   # no blind retry
            self.assertGreaterEqual(len(client.list_calls), 2)

        asyncio.run(run())

    def test_nonmatching_open_order_is_not_adopted(self):
        async def run():
            client = FakeClient()
            client.create_exc = timeout_error()
            # Same market, wrong intent/price: someone else's order.
            client.open_orders = [landed_order(
                id="ord-other", intent="ORDER_INTENT_BUY_LONG",
                price={"value": "0.45", "currency": "USD"})]
            adapter = make_adapter(client)
            result = await adapter.place_limit_order(
                window=make_window(), label="DOWN", instrument_id=DOWN,
                side="BUY", limit_price=0.45, shares=129.89)
            self.assertEqual(result.status, "rejected")
            self.assertNotIn("ord-other", adapter._orders)

        asyncio.run(run())

    def test_stale_open_order_is_not_adopted(self):
        async def run():
            client = FakeClient()
            client.create_exc = timeout_error()
            old = (datetime.now(timezone.utc)
                   - timedelta(minutes=10)).isoformat()
            client.open_orders = [landed_order(createTime=old)]
            adapter = make_adapter(client)
            result = await adapter.place_limit_order(
                window=make_window(), label="DOWN", instrument_id=DOWN,
                side="BUY", limit_price=0.45, shares=129.89)
            self.assertEqual(result.status, "rejected")

        asyncio.run(run())

    def test_missing_order_id_response_is_reconciled(self):
        async def run():
            client = FakeClient()
            client.create_resp = {"executions": []}  # no id — ambiguous
            client.open_orders = [landed_order()]
            adapter = make_adapter(client)
            result = await adapter.place_limit_order(
                window=make_window(), label="DOWN", instrument_id=DOWN,
                side="BUY", limit_price=0.45, shares=129.89)
            self.assertEqual(result.order_id, "ord-landed")
            self.assertEqual(result.status, "open")

        asyncio.run(run())

    def test_definitive_rejection_is_not_reconciled(self):
        async def run():
            client = FakeClient()
            req = httpx.Request("POST", "https://api.polymarket.us/v1/orders")
            resp = httpx.Response(400, request=req)
            client.create_exc = BadRequestError(
                "bad order", response=resp, body=None)
            adapter = make_adapter(client)
            result = await adapter.place_limit_order(
                window=make_window(), label="DOWN", instrument_id=DOWN,
                side="BUY", limit_price=0.45, shares=129.89)
            self.assertEqual(result.status, "rejected")
            self.assertEqual(client.list_calls, [])  # no reconciliation

        asyncio.run(run())


class TestSdkConstruction(unittest.TestCase):
    def test_production_client_uses_60s_timeout(self):
        recorded = {}

        class Recorder:
            def __init__(self, **kwargs):
                recorded.update(kwargs)

        with patch("polymarket_us.PolymarketUS", Recorder):
            PolymarketUSAdapter(make_cfg())  # client=None -> real path
        self.assertEqual(recorded.get("timeout"), 60.0)
        self.assertEqual(PolymarketUSAdapter.SDK_TIMEOUT_SECONDS, 60.0)


class TestBalanceSemantics(unittest.TestCase):
    def test_uses_buying_power_not_other_fields(self):
        async def run():
            client = FakeClient()  # buyingPower 1000.00 < currentBalance
            adapter = make_adapter(client)
            self.assertAlmostEqual(
                await adapter.get_available_balance(), 1000.00)

        asyncio.run(run())

    def test_missing_buying_power_fails_closed(self):
        async def run():
            client = FakeClient()
            client.balances = [
                {"currency": "USD", "assetAvailable": 500.0,
                 "currentBalance": 1060.00},  # no buyingPower at all
            ]
            adapter = make_adapter(client)
            self.assertEqual(await adapter.get_available_balance(), 0.0)

        asyncio.run(run())

    def test_no_usd_row_fails_closed(self):
        async def run():
            client = FakeClient()
            client.balances = [{"currency": "EUR", "buyingPower": 500.0}]
            adapter = make_adapter(client)
            self.assertEqual(await adapter.get_available_balance(), 0.0)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
