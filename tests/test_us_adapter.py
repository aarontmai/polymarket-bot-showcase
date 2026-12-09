"""PolymarketUSAdapter tests with a MOCKED SDK client (no network, no
real credentials, no orders anywhere near the venue).

Verifies the venue translation layer:
  * intent mapping for all four (side, leg) combinations,
  * the YES-side price rule (Down leg prices are sent as 1 - p),
  * fill read-back (cumQuantity / avgPx converted back to the leg,
    commission -> fee_paid, state mapping),
  * cancel flow (slug supplied, final fills read from the order object),
  * balance selection (buyingPower of the USD row),
  * constructor credential guard + LIVE_IMPLEMENTED flag.
"""

import asyncio
import os
import sys
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from config import Config
from discovery import MarketWindow
from execution import PolymarketUSAdapter, _intent_and_yes_price, us_market_slug

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


US_SLUG = "cpc-btc-updown-15m-2026-10-17-1830z"


def make_window() -> MarketWindow:
    # Fixed window start so the derived US market slug is deterministic:
    # 2026-10-17 18:30 UTC -> cpc-btc-updown-15m-2026-10-17-1830z
    start = datetime(2026, 10, 17, 18, 30, tzinfo=timezone.utc)
    return MarketWindow(
        slug="btc-updown-15m-1792261800", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=start,
        window_end=start + timedelta(seconds=900),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )


class FakeOrders:
    def __init__(self, parent):
        self.parent = parent

    def create(self, params):
        self.parent.created.append(params)
        return {"id": "ord-1", "executions": []}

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
        self.order_state = {
            "id": "ord-1", "state": "ORDER_STATE_FILLED",
            "cumQuantity": 100, "avgPx": {"value": "0.40", "currency": "USD"},
            "commissionNotionalTotalCollected": {"value": "0.1234",
                                                 "currency": "USD"},
        }
        self.balances = [
            {"currency": "USD", "buyingPower": 250.5,
             "assetAvailable": 240.0, "currentBalance": 300.0},
        ]
        self.orders = FakeOrders(self)
        self.account = FakeAccount(self)


def make_cfg() -> Config:
    cfg = Config()
    cfg.us_api_key_id = "test-key-id"          # dummy values, never leave
    cfg.us_secret_key = "test-secret-key"      # the test process
    return cfg


class TestUsMarketSlug(unittest.TestCase):
    def test_slug_format(self):
        # Verified against the US public API 2026-10-17: market slug is
        # the US event slug (UTC date + HHMM + 'z') prefixed with 'cpc-'.
        self.assertEqual(us_market_slug(make_window()), US_SLUG)


class TestIntentAndPrice(unittest.TestCase):
    def test_all_intents_and_yes_price_rule(self):
        self.assertEqual(_intent_and_yes_price("BUY", "UP", 0.40, 0.01),
                         ("ORDER_INTENT_BUY_LONG", "0.40"))
        self.assertEqual(_intent_and_yes_price("SELL", "UP", 0.40, 0.01),
                         ("ORDER_INTENT_SELL_LONG", "0.40"))
        # Down leg: YES price is the complement — THE critical US rule.
        self.assertEqual(_intent_and_yes_price("BUY", "DOWN", 0.34, 0.01),
                         ("ORDER_INTENT_BUY_SHORT", "0.66"))
        self.assertEqual(_intent_and_yes_price("SELL", "DOWN", 0.34, 0.01),
                         ("ORDER_INTENT_SELL_SHORT", "0.66"))


class TestAdapterWithMockSDK(unittest.TestCase):
    def test_buy_up_create_and_fill_readback(self):
        async def run():
            client = FakeClient()
            adapter = PolymarketUSAdapter(make_cfg(), client=client)
            result = await adapter.place_limit_order(
                window=make_window(), label="UP", instrument_id=UP,
                side="BUY", limit_price=0.41, shares=100.0)
            sent = client.created[0]
            self.assertEqual(sent["marketSlug"], US_SLUG)
            self.assertEqual(sent["intent"], "ORDER_INTENT_BUY_LONG")
            self.assertEqual(sent["price"], {"value": "0.41", "currency": "USD"})
            self.assertEqual(sent["tif"], "TIME_IN_FORCE_GOOD_TILL_CANCEL")
            self.assertEqual(result.status, "filled")
            self.assertEqual(result.filled_shares, 100.0)
            self.assertAlmostEqual(result.avg_price, 0.40)
            self.assertAlmostEqual(result.fee_paid, 0.1234)

        asyncio.run(run())

    def test_buy_down_sends_complement_yes_price(self):
        async def run():
            client = FakeClient()
            # Venue reports avgPx on the YES side: 0.66 == Down filled @ 0.34.
            client.order_state = {
                "id": "ord-1", "state": "ORDER_STATE_PARTIALLY_FILLED",
                "cumQuantity": 40, "avgPx": {"value": "0.66", "currency": "USD"},
            }
            adapter = PolymarketUSAdapter(make_cfg(), client=client)
            result = await adapter.place_limit_order(
                window=make_window(), label="DOWN", instrument_id=DOWN,
                side="BUY", limit_price=0.34, shares=100.0)
            sent = client.created[0]
            self.assertEqual(sent["intent"], "ORDER_INTENT_BUY_SHORT")
            self.assertEqual(sent["price"]["value"], "0.66")
            self.assertEqual(result.status, "partial")
            self.assertEqual(result.filled_shares, 40.0)
            self.assertAlmostEqual(result.avg_price, 0.34)

        asyncio.run(run())

    def test_cancel_supplies_slug_and_reads_final_fills(self):
        async def run():
            client = FakeClient()
            adapter = PolymarketUSAdapter(make_cfg(), client=client)
            await adapter.place_limit_order(
                window=make_window(), label="UP", instrument_id=UP,
                side="BUY", limit_price=0.41, shares=100.0)
            client.order_state = {
                "id": "ord-1", "state": "ORDER_STATE_CANCELED",
                "cumQuantity": 25, "avgPx": {"value": "0.40", "currency": "USD"},
            }
            result = await adapter.cancel_order("ord-1")
            self.assertEqual(client.cancelled,
                             [("ord-1", {"marketSlug": US_SLUG})])
            self.assertEqual(result.status, "partial")  # cancelled w/ fills
            self.assertEqual(result.filled_shares, 25.0)

        asyncio.run(run())

    def test_balance_uses_usd_buying_power(self):
        async def run():
            client = FakeClient()
            adapter = PolymarketUSAdapter(make_cfg(), client=client)
            self.assertAlmostEqual(await adapter.get_available_balance(), 250.5)

        asyncio.run(run())

    def test_missing_credentials_rejected(self):
        with self.assertRaises(ValueError):
            PolymarketUSAdapter(Config(), client=FakeClient())

    def test_live_implemented_flag(self):
        self.assertTrue(PolymarketUSAdapter.LIVE_IMPLEMENTED)


if __name__ == "__main__":
    unittest.main()
