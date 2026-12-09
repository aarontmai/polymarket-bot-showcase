"""Offline integration test: book cache -> strategy signal -> dry-run fill
-> take-profit exit -> dry-run sell. No network, deterministic.

Exercises the same code path the live loop uses (Strategy.evaluate +
DryRunAdapter against BookCache), with fabricated but realistic inputs.
"""

import asyncio
import os
import sys
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from book import BookCache
from config import Config
from discovery import MarketWindow
from execution import DryRunAdapter
from greed import GreedScaler
from strategy import Strategy

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


def make_window() -> MarketWindow:
    now = datetime.now(timezone.utc)
    return MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=now - timedelta(seconds=300),
        window_end=now + timedelta(seconds=600),
        tick_size=0.001, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test",
    )


def seed_books(cache: BookCache, up_bid: float, up_ask: float) -> None:
    cache.handle_message({
        "event_type": "book", "asset_id": UP,
        "bids": [{"price": str(up_bid), "size": "500"}],
        "asks": [{"price": str(up_ask), "size": "500"}],
    })
    cache.handle_message({
        "event_type": "book", "asset_id": DOWN,
        "bids": [{"price": str(round(1 - up_ask - 0.01, 3)), "size": "500"}],
        "asks": [{"price": str(round(1 - up_bid + 0.01, 3)), "size": "500"}],
    })


class TestDryRunRoundTrip(unittest.TestCase):
    def test_buy_then_take_profit_sell(self):
        async def run():
            cfg = Config()  # defaults: balance via adapter, cap $100, kelly 1.1
            cfg.paper_fill_model = "legacy"  # round-trip plumbing test pins the legacy fill model (Phase 1)
            # This round-trip scenario exits via the fair-value
            # take-profit, DISABLED by default since the 2026-10-20
            # optimal-hold change — opt the kept path back in, and
            # pin calibration off (the scenario's fair ~0.79 is a raw
            # model value; see the spot comment below).
            cfg.take_profit_enabled = True
            cfg.fair_calibration_lambda = 1.0
            cache = BookCache()
            cache.register(UP)
            cache.register(DOWN)
            seed_books(cache, up_bid=0.39, up_ask=0.40)
            scaler = GreedScaler(cfg)
            strategy = Strategy(cfg, scaler)
            adapter = DryRunAdapter(cfg, cache)
            window = make_window()

            # Spot 0.4% above strike with 600s left -> fair_up ~= 0.79,
            # far above the 0.40 ask -> strong BUY on the UP leg.
            # (Spot raised from 100_300/fair~0.73: entries now require
            # fair >= MIN_ENTRY_FAIR_VALUE (0.75) — the operator's confidence
            # floor — so the scenario must clear it.)
            signal = strategy.evaluate(
                now_ts=time.time(), window=window,
                up_book=cache.get(UP), down_book=cache.get(DOWN),
                spot=100_400.0, sigma_per_sec=0.0002, momentum_z=0.0,
                balance_usdc=await adapter.get_available_balance(),
            )
            self.assertIsNotNone(signal)
            self.assertEqual(signal.kind, "BUY")
            self.assertEqual(signal.label, "UP")
            self.assertGreater(signal.edge_cents, 2.0)
            # Kelly sizing was applied and capped by MAX_POSITION_SIZE_USDC.
            self.assertIsNotNone(signal.size)
            self.assertGreater(signal.size.raw_kelly, 0.0)
            self.assertLessEqual(signal.usdc, cfg.max_position_size_usdc + 1e-9)

            result = await adapter.place_limit_order(
                window=window, label=signal.label, instrument_id=signal.token_id,
                side="BUY", limit_price=signal.limit_price, shares=signal.shares,
            )
            self.assertEqual(result.status, "filled")
            self.assertAlmostEqual(result.avg_price, 0.40, places=6)
            strategy.apply_buy_fill(signal.token_id, signal.label,
                                    result.filled_shares, result.avg_price,
                                    100_300.0, time.time())
            cash_after_buy = adapter.cash
            self.assertLess(cash_after_buy, cfg.dry_run_starting_balance_usdc)

            # Book moves: best bid now ABOVE model fair -> take-profit exit.
            seed_books(cache, up_bid=0.74, up_ask=0.75)
            exit_signal = strategy.evaluate(
                now_ts=time.time(), window=window,
                up_book=cache.get(UP), down_book=cache.get(DOWN),
                spot=100_300.0, sigma_per_sec=0.0002, momentum_z=0.0,
                balance_usdc=await adapter.get_available_balance(),
            )
            self.assertIsNotNone(exit_signal)
            self.assertEqual(exit_signal.kind, "SELL")
            self.assertIn("take-profit", exit_signal.reason)

            sell_result = await adapter.place_limit_order(
                window=window, label=exit_signal.label,
                instrument_id=exit_signal.token_id, side="SELL",
                limit_price=exit_signal.limit_price, shares=exit_signal.shares,
            )
            self.assertEqual(sell_result.status, "filled")
            closed = strategy.apply_sell_fill(sell_result.filled_shares)
            self.assertTrue(closed)
            self.assertIsNone(strategy.position)
            # Round trip: bought @0.40, sold @0.74 -> profit, no fees configured.
            self.assertGreater(adapter.cash, cfg.dry_run_starting_balance_usdc)

        asyncio.run(run())


if __name__ == "__main__":
    unittest.main()
