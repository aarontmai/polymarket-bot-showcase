"""Unit tests for the fair-value probability function (strategy.fair_prob_up).

Run from the project root:  python -m unittest discover -s tests -v
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from strategy import fair_prob_up

SIGMA = 0.0002  # per sqrt(second), plausible BTC value


class TestFairProbUp(unittest.TestCase):
    def test_spot_far_above_strike_is_near_one(self):
        p = fair_prob_up(spot=110_000, strike=100_000, sigma_per_sec=SIGMA, tau_seconds=600)
        self.assertGreater(p, 0.99)

    def test_spot_far_below_strike_is_near_zero(self):
        p = fair_prob_up(spot=90_000, strike=100_000, sigma_per_sec=SIGMA, tau_seconds=600)
        self.assertLess(p, 0.01)

    def test_spot_equals_strike_is_fifty_fifty(self):
        p = fair_prob_up(spot=100_000, strike=100_000, sigma_per_sec=SIGMA, tau_seconds=600)
        self.assertAlmostEqual(p, 0.5, places=9)

    def test_tau_to_zero_converges_to_step(self):
        self.assertEqual(fair_prob_up(100_001, 100_000, SIGMA, 0.0), 1.0)
        self.assertEqual(fair_prob_up(99_999, 100_000, SIGMA, 0.0), 0.0)
        # Tiny tau: essentially decided unless spot is right at the strike.
        self.assertGreater(fair_prob_up(100_050, 100_000, SIGMA, 1.0), 0.99)
        self.assertLess(fair_prob_up(99_950, 100_000, SIGMA, 1.0), 0.01)

    def test_monotonic_in_spot(self):
        probs = [
            fair_prob_up(100_000 * (1 + d), 100_000, SIGMA, 300)
            for d in (-0.01, -0.003, 0.0, 0.003, 0.01)
        ]
        self.assertEqual(probs, sorted(probs))

    def test_more_time_flattens_probability(self):
        # Same spot edge, more time remaining -> closer to 0.5.
        p_short = fair_prob_up(100_100, 100_000, SIGMA, 30)
        p_long = fair_prob_up(100_100, 100_000, SIGMA, 900)
        self.assertGreater(p_short, p_long)
        self.assertGreater(p_long, 0.5)


if __name__ == "__main__":
    unittest.main()
