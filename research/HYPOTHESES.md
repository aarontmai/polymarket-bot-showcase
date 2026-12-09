# Hypothesis registry

Append-only. Register BEFORE testing (see `.claude/agents/quant-researcher.md`).
Statuses: queued → registered → testing → offline-pass | rejected | inconclusive
→ shadow → paper → live-micro.

Template:
```
## H-YYYYMMDD-n — <short name>   [status]
Mechanism: <who loses money to us, and why>
Change: <exact code/param change, flag name>
Metric & threshold: <e.g. holdout per-trade EV after fees, lower 95% CI > 0>
Split: fit <dates> / holdout <dates>
Variants planned (k): <n, list>
Kill criterion: <what result ends it>
Result: <filled in after the test, with basis>
```

---

## H-20261108-1 — Measurement honesty: realistic paper fills   [queued]
Mechanism: not an edge; paper fills at stale/global prices overstate P/L,
especially stop-loss exits. Everything else depends on this.
Change: prompts/01_fix_measurement_and_safety.md, Phases 0–2.
Metric & threshold: replay of the same days, legacy vs realistic; report the
gap per exit rule. No pass threshold — this is a measurement fix.
Kill criterion: n/a.

## H-20261108-2 — Fitted calibration map   [queued]
Mechanism: the raw lognormal model underestimates tail moves (vol estimated
from sparse ticks, Coinbase strike vs Chainlink settlement), so favorites are
overrated.
Change: FAIR_CALIBRATION_MODE=fitted (prompt 01, item 3.3).
Metric & threshold: holdout log-loss improves vs lambda mode AND |gap| < 4 pts
in every bucket with n ≥ 50.
Kill criterion: no log-loss improvement on holdout.

## H-20261108-3 — Underdog leg   [queued]
Mechanism: favorites bought near 0.73–0.75 won ~68%; if the market
systematically overprices favorites, the opposite leg is underpriced.
Change: opposite-leg shadow (prompt 01, item 4.1).
Metric & threshold: forward shadow, held to settlement, realistic fills and
fees, n ≥ 150, lower 95% CI of per-trade EV > 0.
Kill criterion: per-trade EV ≤ 0 after fees at n ≥ 150.

## H-20261108-4 — Stop-loss as the actual edge   [queued]
Mechanism: short-horizon momentum: once fair drops 10c and stays down, it
keeps going more often than it reverts.
Change: stop-variant shadow (prompt 01, item 4.2), realistic fills only.
Metric & threshold: stop delta-vs-held > 0 with lower 95% CI > 0 on realistic
fills, holdout.
Kill criterion: delta ≤ 0 on realistic fills.
