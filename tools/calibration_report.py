#!/usr/bin/env python3
"""calibration_report.py — which probability bands actually make money?

For each probability band (on the probability the bot USED, entry.
fair_value — the lambda-calibrated fair), prints:
  n, mean predicted prob, realized win rate, calibration gap (pts),
  avg entry price paid, realized edge (win rate - avg price),
  realized PnL net of fees, ROI on cost, and band Brier score.

Also prints overall Brier score and log loss for the raw model
probability vs the lambda-calibrated one, and a reliability table
(band / predicted / realized) — the data behind a reliability curve.

Usage:
  python tools/calibration_report.py [--path reports/learning.jsonl] [--json]
"""
from __future__ import annotations

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from calibration import DEFAULT_BANDS  # noqa: E402
from calibration_common import band_stats, brier, load_trades, log_loss  # noqa: E402


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--path", default="reports/learning.jsonl")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)

    rows = load_trades(a.path)
    result = {
        "n": len(rows),
        "bands_on_used_probability": band_stats(rows, "p_old", DEFAULT_BANDS),
        "bands_on_raw_probability": band_stats(rows, "p_raw", DEFAULT_BANDS),
        "overall": {
            "brier_raw": round(brier([r["p_raw"] for r in rows],
                                     [r["won"] for r in rows]), 4),
            "brier_used": round(brier([r["p_old"] for r in rows],
                                      [r["won"] for r in rows]), 4),
            "logloss_raw": round(log_loss([r["p_raw"] for r in rows],
                                          [r["won"] for r in rows]), 4),
            "logloss_used": round(log_loss([r["p_old"] for r in rows],
                                           [r["won"] for r in rows]), 4),
        },
    }
    if a.json:
        print(json.dumps(result, indent=2))
        return 0
    print(f"Resolved trades: {result['n']}  (fees netted; penny fills excluded)")
    print(f"Overall Brier  raw {result['overall']['brier_raw']:.4f}   "
          f"used(lambda) {result['overall']['brier_used']:.4f}")
    print(f"Overall logloss raw {result['overall']['logloss_raw']:.4f}   "
          f"used(lambda) {result['overall']['logloss_used']:.4f}")
    for title, key in (("Bands on USED probability (lambda fair)", "bands_on_used_probability"),
                       ("Bands on RAW probability", "bands_on_raw_probability")):
        print(f"\n{title}:")
        print(f"  {'band':10s} {'n':>5s} {'pred':>6s} {'win':>6s} {'gap':>6s} "
              f"{'avgPx':>6s} {'edge':>6s} {'PnL$':>10s} {'ROI':>7s} {'brier':>6s}")
        for b in result[key]:
            if not b["n"]:
                print(f"  {b['band']:10s}     0")
                continue
            print(f"  {b['band']:10s} {b['n']:5d} {b['pred']:6.3f} {b['win']:6.3f} "
                  f"{b['gap_pts']:+6.1f} {b['avg_price']:6.3f} "
                  f"{b['edge_win_minus_price']:+6.3f} {b['realized_net']:+10.2f} "
                  f"{b['roi']:+7.3f} {b['brier']:6.4f}")
    print("\nReliability (used probability): pred -> realized win rate is the "
          "curve; the diagonal is perfect calibration.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
