# Polymarket BTC Trading Bot — Showcase Edition

An automated trading system for the 15-minute Bitcoin Up/Down markets on
**Polymarket US** (the CFTC-regulated US venue). It watches the market,
prices each window with a calibrated probability model, decides whether an
edge exists, places and manages limit orders, reconciles everything against
the venue's own records, and runs a disciplined research loop that develops
its strategy. It operated unattended, around the clock.

This repository is a **sanitized snapshot** of the production system,
shared for portfolio review: no credentials, no account identifiers, and no
live trading results (live dollar figures in the reports are illustrative;
paper-era figures are shown as reported).

## The system at a glance

![System architecture](visuals/system-architecture.svg)

## How a trade is decided

![Decision tree for one 15-minute window](visuals/decision-tree.svg)

## How the strategy improves

![Research loop](visuals/research-loop.svg)

## Start here

- **[SHOWCASE.md](SHOWCASE.md)** — a guided tour of the code: where to look
  and what each part demonstrates.
- **[reports/](reports/)** — the five most recent end-of-day reports
  (executive format: verdict, exit quality, calibration, evidence quality,
  full per-window log).
- **[LEARNINGS.md](LEARNINGS.md)** — the project's findings in condensed
  form: calibration, settlement mechanics, market microstructure, and the
  operational lessons.
- **[TECHNICAL.md](TECHNICAL.md)** — the full technical README: architecture,
  configuration, safety rules, and operations in depth.

### Sample — a report's headline strip

From the Dec 8 end-of-day report (live figures illustrative in this
edition). Click for the full rendered report:

[![Headline KPIs from the Dec 8 EOD report](visuals/sample-report.svg)](https://aarontmai.github.io/polymarket-bot-showcase/reports/eod-snapshot-2026-12-08.html)

### Sample — from the learnings

> The model overstates its edge exactly where it trades. Raw Gaussian fair
> values ran ~13 points overconfident on selected entries — a selection
> effect, not a distribution-shape problem. An empirical table of realized
> win rates beat the formula: holdout log-loss 0.62 → 0.54.
>
> Settlement is a 60-second average of the CF Benchmarks BRTI index, and
> the strike is one too. Over 191 windows, a spot-based outcome disagreed
> with the venue's own outcome 29–40% of the time in close windows — any
> edge smaller than the measurement noise is fictional.

### Sample — from the technical notes

> If the field is missing, the adapter returns 0.0 (fail-closed: no
> balance, no buys) rather than falling back to a field with the wrong
> semantics. The $500 `LIVE_CAPITAL_CAP_USDC` cap binds below
> `buyingPower` regardless.
>
> — TECHNICAL.md, *Live-capital safety*

### Sample — from the code

The entry gate, running on calibrated values only; every skip is journaled
with its reason (`strategy.py`):

```python
if edge_cents < self.cfg.calibration_min_edge_cents:
    self.last_calibration_skip = {
        "slug": window.slug, "leg": label,
        "p_calibrated": round(p_cal, 4),
        "p_final": round(p_final, 4),
        "edge_cents": round(edge_cents, 2),
        "min_edge_cents": self.cfg.calibration_min_edge_cents,
    }
    self.last_skip_reason = (
        f"calibration min edge: final edge {edge_cents:.2f}c "
        f"< {self.cfg.calibration_min_edge_cents:.2f}c"
    )
    return None
```

## What this demonstrates

- **Quantitative research with honest evidence bars** — pre-registered
  hypotheses, holdout evaluation, realistic fill simulation, and
  confidence intervals on every claim; results labeled verified or
  unverified.
- **Production reliability** — continuous reconciliation against venue
  truth, idempotent order placement, a self-restarting supervisor,
  deployment/rollback tooling, and chaos drills.
- **Risk discipline** — hard position and capital caps, a live-loss budget
  stop, and a fail-closed rule: missing data means no trading.
- **End-to-end ownership** — market data, modeling, execution, operations,
  reporting, and the research process, in one codebase with 429 tests
  (428 passing; one known date-sensitive recorder test).

## Stack

Python (asyncio) · WebSocket market data · Polymarket US API (Ed25519 auth)
· systemd / launchd supervision · pytest
