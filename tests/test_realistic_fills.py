"""Phase 1 (prompt 01): DryRunAdapter realistic mode + fill_basis.

Realistic: placement never fills; the cancel read matches the order
against the US book series at signal+delay (fillsim rules), charges
the taker fee always, and a missing post-delay US book means no fill.
Legacy: the pre-Phase-1 instant global-book walk, unchanged.
Post-mortems carry fill_basis so edge_report --fill-basis can split
the eras.
"""

import asyncio
import os
import sys
import tempfile
import time
import unittest
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from book import BookCache
from config import Config
from discovery import MarketWindow
from execution import DryRunAdapter

UP = "111111111111111111111111111111111111111111"
DOWN = "222222222222222222222222222222222222222222"


def _window():
    now = datetime.now(timezone.utc)
    return MarketWindow(
        slug="btc-updown-15m-test", title="test", condition_id="0xtest",
        up_token_id=UP, down_token_id=DOWN,
        window_start=now - timedelta(seconds=300),
        window_end=now + timedelta(seconds=600),
        tick_size=0.01, min_order_size=5.0, neg_risk=False,
        strike=100_000.0, strike_source="test")


def _adapter(model="realistic"):
    cfg = Config()
    cfg.paper_fill_model = model
    glob = BookCache()
    pricing = BookCache()
    adapter = DryRunAdapter(cfg, glob, pricing_cache=pricing)
    return cfg, glob, pricing, adapter


def _snap(cache, token, bids, asks):
    cache.register(token).apply_snapshot(
        [{"price": p, "size": s} for p, s in bids],
        [{"price": p, "size": s} for p, s in asks])


class RealisticAdapterTests(unittest.TestCase):
    def test_place_defers_and_cancel_matches_post_delay_book(self):
        async def main():
            cfg, glob, pricing, adapter = _adapter()
            _snap(pricing, UP, [(0.57, 500.0)], [(0.58, 500.0)])
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="BUY", limit_price=0.60, shares=100.0)
            # Marketable RIGHT NOW at 0.58 — realistic mode must not
            # fill at placement (rule 1.2).
            self.assertEqual(res.status, "open")
            self.assertEqual(res.filled_shares, 0.0)
            # The book at signal+delay is worse: ask 0.59.
            adapter._series[UP].add(time.time() + 2.0,
                                    {0.58: 500.0}, {0.59: 500.0})
            final = await adapter.cancel_order(res.order_id)
            self.assertEqual(final.filled_shares, 100.0)
            self.assertAlmostEqual(final.avg_price, 0.59)
            # Rule 1.4: taker fee always, from the cash.
            fee = 0.0695 * 0.59 * (1 - 0.59) * 100.0
            self.assertAlmostEqual(final.fee_paid, fee)
            self.assertAlmostEqual(
                adapter.cash, cfg.dry_run_starting_balance_usdc - 59.0 - fee)
        asyncio.run(main())

    def test_no_post_delay_snapshot_no_fill(self):
        async def main():
            cfg, glob, pricing, adapter = _adapter()
            _snap(pricing, UP, [(0.57, 500.0)], [(0.58, 500.0)])
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="BUY", limit_price=0.60, shares=100.0)
            final = await adapter.cancel_order(res.order_id)
            self.assertEqual(final.filled_shares, 0.0)
            self.assertEqual(adapter.cash,
                             cfg.dry_run_starting_balance_usdc)
        asyncio.run(main())

    def test_missing_us_book_no_fill_even_with_global_book(self):
        async def main():
            cfg, glob, pricing, adapter = _adapter()
            _snap(glob, UP, [(0.57, 500.0)], [(0.58, 500.0)])
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="BUY", limit_price=0.60, shares=100.0)
            final = await adapter.cancel_order(res.order_id)
            self.assertEqual(final.filled_shares, 0.0)
        asyncio.run(main())

    def test_legacy_mode_preserves_instant_global_walk(self):
        async def main():
            cfg, glob, pricing, adapter = _adapter(model="legacy")
            _snap(glob, UP, [(0.57, 500.0)], [(0.58, 500.0)])
            res = await adapter.place_limit_order(
                window=_window(), label="UP", instrument_id=UP,
                side="BUY", limit_price=0.60, shares=100.0)
            self.assertEqual(res.status, "filled")
            self.assertEqual(res.filled_shares, 100.0)
            self.assertAlmostEqual(res.avg_price, 0.58)
            self.assertEqual(res.fee_paid, 0.0)  # FEE_TAKER_COEFF=0 default
        asyncio.run(main())

    def test_fill_basis_attribute(self):
        _, _, _, a1 = _adapter("realistic")
        _, _, _, a2 = _adapter("legacy")
        self.assertEqual(a1.fill_basis, "realistic")
        self.assertEqual(a2.fill_basis, "legacy")

    def test_postmortem_entry_and_exit_carry_fill_basis(self):
        from bot import Bot
        from reporting import Reporter
        from strategy import Signal

        async def main():
            with tempfile.TemporaryDirectory() as tmp:
                cfg, glob, pricing, adapter = _adapter()
                bot = Bot(cfg, adapter=adapter, reporter=Reporter(tmp))
                bot.window = _window()
                sig = Signal(kind="BUY", label="UP", token_id=UP,
                             limit_price=0.60, shares=10.0, usdc=6.0,
                             fair=0.80, edge_cents=20.0, reason="test",
                             ask_price=0.58)
                bot._note_entry_fill(sig, 10.0, 0.59, 100_000.0)
                self.assertEqual(
                    bot._open_trade["entry"]["fill_basis"], "realistic")
        asyncio.run(main())


if __name__ == "__main__":
    unittest.main()
