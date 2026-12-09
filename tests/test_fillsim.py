"""Phase 1 (prompt 01): the realistic fill simulator, rule by rule.

1.1 fills walk the US book series; stale/missing book = no fill.
1.2 matching happens at the first snapshot at/after signal + delay.
1.3 resting limits need a later cross-THROUGH; size capped at
    displayed crossed size x PAPER_QUEUE_FRACTION.
1.4 taker fee 0.0695 x p x (1-p) x shares on every fill.
1.5 a stop SELL walks the post-delay book, however far it fell.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from fillsim import BookSeries, simulate_fill

FEE = 0.0695


def series(*snaps):
    s = BookSeries()
    for ts, bids, asks in snaps:
        s.add(ts, bids, asks)
    return s


def sim(s, **kw):
    args = dict(side="BUY", limit_price=0.60, shares=100.0, signal_ts=1000.0,
                delay_seconds=1.5, stale_seconds=12.0, queue_fraction=0.5,
                fee_coeff=FEE, until_ts=1010.0)
    args.update(kw)
    return simulate_fill(s, **args)


class FillSimTests(unittest.TestCase):
    def test_matches_post_delay_snapshot_not_signal_book(self):
        # At signal time the ask is 0.58; by match time (signal+1.5s)
        # it has risen to 0.61 — above the 0.60 limit, so NO taker
        # fill. Legacy would have filled at 0.58 instantly.
        s = series(
            (1000.0, {0.57: 500.0}, {0.58: 500.0}),
            (1001.5, {0.60: 500.0}, {0.61: 500.0}),
        )
        r = sim(s)
        self.assertEqual(r.filled_shares, 0.0)
        self.assertEqual(r.match_ts, 1001.5)

    def test_taker_walk_consumes_levels_in_order(self):
        s = series(
            (1001.5, {0.58: 500.0}, {0.59: 30.0, 0.60: 100.0, 0.61: 900.0}),
        )
        r = sim(s, shares=80.0)
        self.assertEqual(r.filled_shares, 80.0)
        # 30 @ 0.59 + 50 @ 0.60
        self.assertAlmostEqual(r.vwap, (30 * 0.59 + 50 * 0.60) / 80.0)
        self.assertEqual(r.taker_shares, 80.0)
        self.assertEqual(r.reason, "filled")

    def test_stale_book_at_match_time_no_fill(self):
        # First snapshot at/after target arrives 20s after target —
        # beyond the 12s staleness bound: rule 1.1, no fill at all.
        s = series((1021.5, {0.58: 500.0}, {0.59: 500.0}))
        r = sim(s)
        self.assertEqual(r.filled_shares, 0.0)
        self.assertEqual(r.reason, "stale_book")

    def test_missing_book_no_fill(self):
        r = sim(series())
        self.assertEqual(r.filled_shares, 0.0)
        self.assertEqual(r.reason, "no_snapshot")

    def test_resting_buy_needs_cross_through_not_touch(self):
        # Limit 0.60 rests (match book ask 0.62). A later ask AT 0.60
        # is a touch, not a cross: no fill. Ask at 0.59 crosses.
        s = series(
            (1001.5, {0.61: 500.0}, {0.62: 500.0}),
            (1003.0, {0.59: 500.0}, {0.60: 500.0}),
        )
        r = sim(s)
        self.assertEqual(r.filled_shares, 0.0)
        s2 = series(
            (1001.5, {0.61: 500.0}, {0.62: 500.0}),
            (1003.0, {0.58: 500.0}, {0.59: 40.0}),
        )
        r2 = sim(s2)
        # Crossed displayed size 40 x fraction 0.5 = 20 sh at the limit.
        self.assertEqual(r2.resting_shares, 20.0)
        self.assertAlmostEqual(r2.vwap, 0.60)

    def test_resting_sell_needs_bid_through_limit(self):
        s = series(
            (1001.5, {0.38: 500.0}, {0.39: 500.0}),
            (1004.0, {0.41: 60.0}, {0.42: 500.0}),
        )
        r = sim(s, side="SELL", limit_price=0.40)
        self.assertEqual(r.resting_shares, 30.0)  # 60 x 0.5

    def test_fees_on_every_fill(self):
        s = series((1001.5, {0.49: 500.0}, {0.50: 500.0}))
        r = sim(s, limit_price=0.50, shares=100.0)
        self.assertEqual(r.filled_shares, 100.0)
        self.assertAlmostEqual(r.fee, FEE * 0.50 * 0.50 * 100.0)

    def test_stop_sell_walks_post_delay_book_down(self):
        # Stop signaled with bid 0.45 (its limit re-priced deep, as
        # the bot's stop fallback does); after the delay the bid has
        # collapsed — the fill walks the post-delay 0.30/0.28 levels,
        # never the first-signal price (rule 1.5).
        s = series(
            (1000.0, {0.45: 500.0}, {0.46: 500.0}),
            (1001.5, {0.28: 40.0, 0.30: 100.0}, {0.31: 500.0}),
        )
        r = sim(s, side="SELL", limit_price=0.25, shares=120.0)
        self.assertEqual(r.filled_shares, 120.0)
        self.assertAlmostEqual(r.vwap, (100 * 0.30 + 20 * 0.28) / 120.0)

    def test_partial_taker_then_resting_remainder(self):
        s = series(
            (1001.5, {0.58: 500.0}, {0.59: 30.0, 0.62: 500.0}),
            (1003.0, {0.58: 500.0}, {0.59: 200.0}),
        )
        r = sim(s, shares=100.0)
        self.assertEqual(r.taker_shares, 30.0)
        # Crossed size at 0.59 later = 200 -> cap 100, remainder 70.
        self.assertEqual(r.resting_shares, 70.0)
        self.assertEqual(r.filled_shares, 100.0)

    def test_dark_gap_stops_resting_scan(self):
        # A > stale_seconds gap between snapshots means the book went
        # dark; a cross after the gap does not count.
        s = series(
            (1001.5, {0.61: 500.0}, {0.62: 500.0}),
            (1020.0, {0.58: 500.0}, {0.59: 500.0}),
        )
        r = sim(s, until_ts=1030.0)
        self.assertEqual(r.filled_shares, 0.0)


if __name__ == "__main__":
    unittest.main()
