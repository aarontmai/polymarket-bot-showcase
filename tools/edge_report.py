#!/usr/bin/env python3
"""edge_report.py — the scoreboard. Is there an edge, and where does P/L come from?

Reads reports/learning.jsonl (trade post-mortems) and prints, for a date range:
  * per-trade EV after fees, AS-EXITED and HELD-TO-SETTLEMENT, with bootstrap 95% CIs
  * exit-rule attribution (realized minus held, per rule)
  * calibration: predicted fair vs realized win rate by fair-value bucket
  * breakdowns by time-left bucket and by fill basis (if records carry one)

Usage:
  python tools/edge_report.py                       # all data
  python tools/edge_report.py --since 2026-10-21    # window starts on/after (UTC date)
  python tools/edge_report.py --holdout-days 7      # split: fit-period vs last 7 days
  python tools/edge_report.py --json                # machine-readable, for agents

Conventions (keep stable — agents compare runs over time):
  * Dedup: last record wins per (window_slug, leg, entry.ts).
  * Penny fills (entry price < 0.10) are EXCLUDED by default (stale-book artifact,
    incidents.md class 4). --include-penny to keep them.
  * Fees: Polymarket US formula fee  coeff * p * (1-p) * shares  on entry, and on
    the exit fill unless the trade settled. Recorded P/L is pre-fee, so fees are
    applied here. --fee-coeff 0 to disable.
  * Records with no outcome (settled-unknown) are dropped from held/calibration.
"""
from __future__ import annotations

import argparse
import json
import math
import random
import sys
from collections import defaultdict
from datetime import datetime, timedelta, timezone

DEFAULT_PATH = "reports/learning.jsonl"
FEE_COEFF = 0.0695
CAL_BUCKETS = [(0.0, 0.75), (0.75, 0.80), (0.80, 0.85), (0.85, 0.90), (0.90, 1.01)]
TAU_BUCKETS = [(0, 240), (240, 300), (300, 600), (600, 901)]


def fee(price, shares, coeff):
    if price is None or shares is None or not (0.0 < price < 1.0):
        return 0.0
    return coeff * price * (1.0 - price) * shares


def window_epoch(slug):
    try:
        return int(str(slug).rsplit("-", 1)[-1])
    except (ValueError, TypeError):
        return None


def load(path):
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
    return list(recs.values())


def normalize(r, coeff):
    """Flatten one post-mortem into the fields the report needs. None = unusable."""
    e = r.get("entry") or {}
    x = r.get("exit") or {}
    cf = r.get("counterfactuals") or {}
    shares, price = e.get("shares"), e.get("price")
    if not shares or price is None:
        return None
    outcome = cf.get("window_outcome")
    rule = x.get("exit_rule") or x.get("reason") or "unknown"
    settled = rule == "settlement"
    entry_fee = fee(price, shares, coeff)
    exit_fee = 0.0 if settled else fee(x.get("price"), shares, coeff)
    realized = x.get("realized_pnl_usdc")
    held = cf.get("pnl_if_held_to_settlement_usdc")
    ts = window_epoch(r.get("window_slug")) or r.get("epoch")
    return {
        "ts": ts,
        "leg": r.get("leg"),
        "price": price,
        "shares": shares,
        "cost": price * shares,
        "fair": e.get("fair_value"),
        "fair_raw": e.get("fair_value_raw"),
        "tau": e.get("tau_seconds"),
        "rule": rule,
        "won": None if outcome is None else (r.get("leg") == outcome),
        "realized_net": None if realized is None else realized - entry_fee - exit_fee,
        "held_net": None if held is None else held - entry_fee,
        "fill_basis": e.get("fill_basis") or r.get("fill_basis") or "legacy",
    }


def boot_ci(xs, n_boot=2000, seed=7):
    if len(xs) < 2:
        return (float("nan"), float("nan"))
    rng = random.Random(seed)
    means = sorted(sum(rng.choices(xs, k=len(xs))) / len(xs) for _ in range(n_boot))
    return (means[int(0.025 * n_boot)], means[int(0.975 * n_boot) - 1])


def summarize(rows):
    out = {"n": len(rows)}
    for key in ("realized_net", "held_net"):
        xs = [r[key] for r in rows if r[key] is not None]
        lo, hi = boot_ci(xs)
        out[key] = {
            "n": len(xs),
            "total": round(sum(xs), 2),
            "per_trade": round(sum(xs) / len(xs), 3) if xs else None,
            "ci95": [round(lo, 3), round(hi, 3)],
            "edge": bool(xs) and lo > 0,
        }
    cost = sum(r["cost"] for r in rows)
    out["roi_on_cost_realized"] = (round(out["realized_net"]["total"] / cost, 4)
                                   if cost else None)
    # Exit-rule attribution: what each rule added vs holding.
    attr = defaultdict(lambda: {"n": 0, "realized": 0.0, "held": 0.0})
    for r in rows:
        if r["realized_net"] is None or r["held_net"] is None:
            continue
        a = attr[r["rule"]]
        a["n"] += 1
        a["realized"] += r["realized_net"]
        a["held"] += r["held_net"]
    out["exit_attribution"] = {
        k: {"n": v["n"], "realized": round(v["realized"], 2),
            "held": round(v["held"], 2),
            "delta_vs_held": round(v["realized"] - v["held"], 2)}
        for k, v in sorted(attr.items())}
    # Calibration.
    cal = []
    for lo, hi in CAL_BUCKETS:
        b = [r for r in rows if r["fair"] is not None and r["won"] is not None
             and lo <= r["fair"] < hi]
        if b:
            pred = sum(r["fair"] for r in b) / len(b)
            real = sum(1 for r in b if r["won"]) / len(b)
            paid = sum(r["price"] for r in b) / len(b)
            cal.append({"bucket": f"{lo:.2f}-{min(hi, 1.0):.2f}", "n": len(b),
                        "pred": round(pred, 3), "realized": round(real, 3),
                        "avg_price_paid": round(paid, 3),
                        "gap_pts": round((real - pred) * 100, 1),
                        "win_minus_price_pts": round((real - paid) * 100, 1)})
    out["calibration"] = cal
    # By time left at entry.
    tb = []
    for lo, hi in TAU_BUCKETS:
        b = [r for r in rows if r["tau"] is not None and lo <= r["tau"] < hi]
        if b:
            rs = [r["realized_net"] for r in b if r["realized_net"] is not None]
            hs = [r["held_net"] for r in b if r["held_net"] is not None]
            tb.append({"tau": f"{lo}-{hi}s", "n": len(b),
                       "realized": round(sum(rs), 2), "held": round(sum(hs), 2)})
    out["by_tau"] = tb
    fb = defaultdict(list)
    for r in rows:
        if r["realized_net"] is not None:
            fb[r["fill_basis"]].append(r["realized_net"])
    out["by_fill_basis"] = {k: {"n": len(v), "realized": round(sum(v), 2)}
                            for k, v in fb.items()}
    return out


def fmt_money(x):
    return "n/a" if x is None else f"{'+' if x >= 0 else '-'}${abs(x):,.2f}"


def print_summary(title, s):
    print(f"\n=== {title} (n={s['n']}) ===")
    for key, label in (("realized_net", "As exited"), ("held_net", "Held to settle")):
        m = s[key]
        verdict = "EDGE" if m["edge"] else "no edge (CI includes <= 0)"
        print(f"{label:15s} total {fmt_money(m['total']):>11s}  per trade "
              f"{fmt_money(m['per_trade']):>8s}  95% CI [{m['ci95'][0]:+.2f}, "
              f"{m['ci95'][1]:+.2f}]  -> {verdict}")
    print("Exit rules (delta = what the rule added vs holding):")
    for k, v in s["exit_attribution"].items():
        print(f"  {k:18s} n={v['n']:4d}  delta {fmt_money(v['delta_vs_held'])}")
    print("Calibration (realized - price paid is the real edge per $1 share):")
    for c in s["calibration"]:
        print(f"  fair {c['bucket']}  n={c['n']:4d}  pred {c['pred']:.3f}  won "
              f"{c['realized']:.3f}  paid {c['avg_price_paid']:.3f}  "
              f"won-paid {c['win_minus_price_pts']:+.1f} pts")
    print("By time left at entry:")
    for t in s["by_tau"]:
        print(f"  {t['tau']:10s} n={t['n']:4d}  realized {fmt_money(t['realized'])}"
              f"  held {fmt_money(t['held'])}")
    if len(s["by_fill_basis"]) > 1 or "legacy" not in s["by_fill_basis"]:
        print("By fill basis:", s["by_fill_basis"])


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--path", default=DEFAULT_PATH)
    ap.add_argument("--since", help="UTC date YYYY-MM-DD (window start)")
    ap.add_argument("--until", help="UTC date YYYY-MM-DD, exclusive")
    ap.add_argument("--holdout-days", type=int, default=0)
    ap.add_argument("--include-penny", action="store_true")
    ap.add_argument("--fee-coeff", type=float, default=FEE_COEFF)
    ap.add_argument("--fill-basis", help="only records with this fill_basis")
    ap.add_argument("--json", action="store_true")
    a = ap.parse_args(argv)

    try:
        raw = load(a.path)
    except FileNotFoundError:
        print(f"no data at {a.path}", file=sys.stderr)
        return 2
    rows = [n for n in (normalize(r, a.fee_coeff) for r in raw) if n]

    def day(s):
        return datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()

    if a.since:
        rows = [r for r in rows if r["ts"] and r["ts"] >= day(a.since)]
    if a.until:
        rows = [r for r in rows if r["ts"] and r["ts"] < day(a.until)]
    if not a.include_penny:
        rows = [r for r in rows if r["price"] >= 0.10]
    if a.fill_basis:
        rows = [r for r in rows if r["fill_basis"] == a.fill_basis]

    result = {"filters": vars(a), "all": summarize(rows)}
    if a.holdout_days and rows:
        cut = max(r["ts"] for r in rows if r["ts"]) - a.holdout_days * 86400
        result["fit"] = summarize([r for r in rows if r["ts"] < cut])
        result["holdout"] = summarize([r for r in rows if r["ts"] >= cut])
        result["holdout_starts_utc"] = datetime.fromtimestamp(
            cut, timezone.utc).isoformat()

    if a.json:
        print(json.dumps(result, indent=2, default=str))
    else:
        print_summary("ALL", result["all"])
        if "fit" in result:
            print_summary("FIT PERIOD", result["fit"])
            print_summary(f"HOLDOUT (from {result['holdout_starts_utc']})",
                          result["holdout"])
    return 0


if __name__ == "__main__":
    sys.exit(main())
