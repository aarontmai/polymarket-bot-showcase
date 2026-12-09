#!/usr/bin/env python3
"""fit_calibration.py — offline fit of the calibration artifact.

Pipeline (all chronological, NO shuffling, NO lookahead):
  1. Load resolved trades (tools/calibration_common.py conventions).
  2. Time split: first 60% FIT, next 15% TUNE, last 25% TEST (held out;
     used only to REPORT out-of-sample quality, never to fit).
  3. Fit isotonic regression (PAVA) on FIT mapping p_raw -> win.
     Platt scaling is fit alongside and used instead if the isotonic
     fit is degenerate (fewer than 3 blocks) or FIT has < 200 trades.
  4. Tune the market-shrinkage weight w on TUNE only (grid 0..1 step
     0.05, minimizing log loss of w*p_cal + (1-w)*ask). The TEST slice
     never influences w.
  5. Band gates from FIT+TUNE (all pre-test data): a band on the
     CALIBRATED probability is disabled iff realized edge
     (win rate - avg price paid) <= 0 with >= MIN_BAND_SAMPLES trades.
  6. Write the artifact JSON (calibration.CalibrationArtifact).

Rolling refit: this script is the refit tool. On a schedule it would be
run (e.g. weekly, offline) and the new artifact reviewed before the bot
picks it up — the bot only reads the artifact at Strategy construction.
Example (NOT installed by this change):
  15 9 * * 1  cd ~/workspace/polymarket-bot && \
    .venv/bin/python tools/fit_calibration.py --out calibration_artifact.json

Usage:
  python tools/fit_calibration.py [--path reports/learning.jsonl]
                                  [--out calibration_artifact.json]
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from calibration import (  # noqa: E402
    DEFAULT_BANDS, MIN_BAND_SAMPLES, CalibrationArtifact, compute_band_gates,
    fit_isotonic, fit_platt,
)
from calibration_common import (  # noqa: E402
    band_stats, brier, load_trades, log_loss, time_split,
)


def tune_w(cal, tune_rows):
    """Grid-search w on the tune slice by log loss. Returns (w, ll)."""
    best = (1.0, float("inf"))
    for i in range(21):
        w = i / 20.0
        ps = [cal.final(r["p_raw"], r["ask"], w) for r in tune_rows]
        ll = log_loss(ps, [r["won"] for r in tune_rows])
        if ll < best[1]:
            best = (w, ll)
    return best


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--path", default="reports/learning.jsonl")
    ap.add_argument("--out", default="calibration_artifact.json")
    a = ap.parse_args(argv)

    rows = load_trades(a.path)
    fit, tune, test = time_split(rows)
    if len(fit) < 50:
        print(f"only {len(fit)} fit trades — refusing to fit", file=sys.stderr)
        return 2

    blocks = fit_isotonic([r["p_raw"] for r in fit], [r["won"] for r in fit])
    platt = fit_platt([r["p_raw"] for r in fit], [r["won"] for r in fit])
    method = "isotonic"
    if len(blocks) < 3 or len(fit) < 200:
        method = "platt"

    def span(rs):
        return {"n": len(rs),
                "ts_lo": datetime.fromtimestamp(rs[0]["ts"], timezone.utc).isoformat(),
                "ts_hi": datetime.fromtimestamp(rs[-1]["ts"], timezone.utc).isoformat()}

    art = CalibrationArtifact(
        method=method,
        shrinkage_w=1.0,
        isotonic_blocks=blocks,
        platt=platt,
        created_utc=datetime.now(timezone.utc).isoformat(),
        train=span(fit), tune=span(tune),
    )
    w, tune_ll = tune_w(art, tune)
    art.shrinkage_w = w

    pre = fit + tune
    for r in pre:
        r["p_cal"] = art.calibrate(r["p_raw"])
    art.bands = compute_band_gates(pre, DEFAULT_BANDS, MIN_BAND_SAMPLES)

    art.save(a.out)

    # Out-of-sample report (test slice — reported, never fitted on).
    for r in test:
        r["p_cal"] = art.calibrate(r["p_raw"])
        r["p_final"] = art.final(r["p_raw"], r["ask"])
    rep = {
        "artifact": a.out, "method": method, "shrinkage_w": w,
        "tune_logloss_at_w": round(tune_ll, 4),
        "fit": art.train, "tune": art.tune,
        "test_n": len(test),
        "test_brier_old": round(brier([r["p_old"] for r in test],
                                      [r["won"] for r in test]), 4),
        "test_brier_new": round(brier([r["p_final"] for r in test],
                                      [r["won"] for r in test]), 4),
        "test_logloss_old": round(log_loss([r["p_old"] for r in test],
                                           [r["won"] for r in test]), 4),
        "test_logloss_new": round(log_loss([r["p_final"] for r in test],
                                           [r["won"] for r in test]), 4),
        "test_bands_new": band_stats(test, "p_final", DEFAULT_BANDS),
        "bands_gates": [g.to_dict() for g in art.bands],
    }
    print(json.dumps(rep, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
