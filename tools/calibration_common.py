"""calibration_common.py — shared data loading for the calibration tools.

One definition of a usable resolved trade, shared by the calibration
report, the fitter, and the backtest so the three can never drift:

  * source: reports/learning.jsonl trade_postmortem records
  * dedup: last record wins per (window_slug, leg, entry.ts) — same as
    tools/edge_report.py
  * penny fills (entry price < 0.10) excluded — stale-book artifact
    (incidents.md class 4), same as edge_report.py
  * a resolved outcome (counterfactuals.window_outcome) is required
  * p_raw = entry.fair_value_raw when present, else entry.fair_value
    (records before the 2026-10-20 lambda recalibration carry no raw
    field; their fair_value IS the raw model probability)
  * p_old = entry.fair_value (the lambda-calibrated probability the
    live pipeline actually used for edge/sizing)
  * realized/held PnL are NET of the venue taker fee
    (coeff * p * (1-p) * shares on entry, and on exit unless settled),
    matching edge_report.py's convention. Recorded PnL is pre-fee.

Fill basis caveat: most history is LEGACY fills (UNVERIFIED); the
realistic-fill era is stamped per record in `fill_basis`.
"""
from __future__ import annotations

import json
import math

FEE_COEFF = 0.0695


def fee(price, shares, coeff=FEE_COEFF):
    if price is None or shares is None or not (0.0 < price < 1.0):
        return 0.0
    return coeff * price * (1.0 - price) * shares


def load_trades(path):
    recs = {}
    with open(path, encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                r = json.loads(line)
            except json.JSONDecodeError:
                continue
            if r.get("record") != "trade_postmortem":
                continue
            e = r.get("entry") or {}
            recs[(r.get("window_slug"), r.get("leg"), e.get("ts"))] = r
    rows = []
    for r in recs.values():
        e = r.get("entry") or {}
        x = r.get("exit") or {}
        cf = r.get("counterfactuals") or {}
        shares, price = e.get("shares"), e.get("price")
        if not shares or price is None or price < 0.10:
            continue
        outcome = cf.get("window_outcome")
        if outcome is None:
            continue
        rule = x.get("exit_rule") or x.get("reason") or "unknown"
        entry_fee = fee(price, shares)
        exit_fee = 0.0 if rule == "settlement" else fee(x.get("price"), shares)
        realized = x.get("realized_pnl_usdc")
        held = cf.get("pnl_if_held_to_settlement_usdc")
        p_raw = e.get("fair_value_raw")
        rows.append({
            "ts": e.get("ts"),
            "slug": r.get("window_slug"),
            "leg": r.get("leg"),
            "won": 1.0 if r.get("leg") == outcome else 0.0,
            "p_raw": p_raw if p_raw is not None else e.get("fair_value"),
            "p_old": e.get("fair_value"),
            "ask": e.get("ask_at_signal"),
            "price": price,
            "shares": shares,
            "cost": price * shares,
            "realized_net": None if realized is None
            else realized - entry_fee - exit_fee,
            "held_net": None if held is None else held - entry_fee,
            "fill_basis": e.get("fill_basis") or "legacy",
            "exit_rule": rule,
        })
    rows = [r for r in rows if r["ts"] is not None and r["ask"] is not None]
    rows.sort(key=lambda r: r["ts"])
    return rows


def time_split(rows, fit_frac=0.60, tune_frac=0.15):
    """Chronological fit/tune/test split. NO shuffling: the test slice
    is strictly later than everything the calibrator and w ever see."""
    n = len(rows)
    i1 = int(n * fit_frac)
    i2 = int(n * (fit_frac + tune_frac))
    return rows[:i1], rows[i1:i2], rows[i2:]


def brier(ps, ys):
    return sum((p - y) ** 2 for p, y in zip(ps, ys)) / len(ys) if ys else float("nan")


def log_loss(ps, ys):
    if not ys:
        return float("nan")
    tot = 0.0
    for p, y in zip(ps, ys):
        p = min(1.0 - 1e-6, max(1e-6, p))
        tot += y * math.log(p) + (1.0 - y) * math.log(1.0 - p)
    return -tot / len(ys)


def band_stats(rows, pkey, bands):
    """Per-band stats for a probability column: rows need won/price/cost
    and realized_net. Returns list of dicts."""
    out = []
    for lo, hi in bands:
        b = [r for r in rows if r[pkey] is not None and lo <= r[pkey] < hi]
        if not b:
            out.append({"band": f"{lo:.2f}-{min(hi, 1.0):.2f}", "n": 0})
            continue
        n = len(b)
        pred = sum(r[pkey] for r in b) / n
        wr = sum(r["won"] for r in b) / n
        ap = sum(r["price"] for r in b) / n
        pnl = sum(r["realized_net"] for r in b if r["realized_net"] is not None)
        cost = sum(r["cost"] for r in b)
        out.append({
            "band": f"{lo:.2f}-{min(hi, 1.0):.2f}", "n": n,
            "pred": round(pred, 3), "win": round(wr, 3),
            "avg_price": round(ap, 3),
            "edge_win_minus_price": round(wr - ap, 3),
            "gap_pts": round((wr - pred) * 100, 1),
            "realized_net": round(pnl, 2),
            "roi": round(pnl / cost, 4) if cost else None,
            "brier": round(brier([r[pkey] for r in b],
                                 [r["won"] for r in b]), 4),
        })
    return out
