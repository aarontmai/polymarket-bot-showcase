# Polymarket BTC Trading Bot — Showcase Edition

[![tests](https://github.com/aarontmai/polymarket-bot-showcase/actions/workflows/tests.yml/badge.svg)](https://github.com/aarontmai/polymarket-bot-showcase/actions/workflows/tests.yml)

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

**TL;DR** — Solo-built and solo-operated: market data, probability
modeling, execution, risk controls, production supervision, and a governed
research loop, in one system that ran unattended around the clock.

| **96** | **28,700+** | **429** | **627 MB** | **30 s** |
|---|---|---|---|---|
| 15-min markets evaluated daily | lines of Python (88 files) | automated tests | market data recorded for replay | venue reconciliation cycle |

**Skills:** Python · asyncio · WebSocket market data · REST API
integration · probability calibration · backtesting & replay · risk
management · production operations (systemd / launchd) · pytest · Git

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
  reporting, and the research process, in one codebase with 429 tests,
  all passing and verified in CI on every push.

## Hard problems solved

**The fill that didn't exist — locally.** A position appeared at the venue
with no corresponding entry in the bot's own log: the order's read-backs
had failed silently. Diagnosis meant going to the raw order stream rather
than the event log. The fix: a pre-entry venue-position check and a
reconstruction path that reads both trade legs, so local state can never
drift from the venue unnoticed again.

**The double-fill that broke the cap.** One position reached ~$33 against
a $25 per-position cap when an order filled twice. Order placement is now
journaled and fsynced before submission, with pacing guards, and the cap
is enforced on venue-acknowledged state rather than local intent.

**The labels that lied.** An audit found 6.8% of historical training
labels disagreed with the venue's final resolutions — 40% in the
closest-margin band. Conclusions drawn on them couldn't be trusted. All
refits now use venue-final labels only, and results from the earlier era
are permanently labeled UNVERIFIED.

## Running it in production

- **Supervision** — self-restarting service (systemd / launchd) with
  starts aligned to market-window boundaries; a watchdog tracks feed,
  window, and loop health.
- **Feed-blindness ladder** — each feed fails differently, so detection
  and response are per-feed: verify, at most one bounded restart, and
  never restart a live bot blind.
- **Continuous reconciliation** — positions and balances checked against
  the venue every 30 seconds; reconcilable divergence is adopted and
  reported, unreconcilable divergence halts trading.
- **Change safety** — release deploy/rollback tooling, and chaos drills
  (feed-kill, book-freeze, corrupted read-backs) run against the recovery
  paths before they are needed.
- **Reporting** — a postmortem for every window and an end-of-day report
  every night, generated from venue-final records.

## Stack

Python (asyncio) · WebSocket market data · Polymarket US API (Ed25519 auth)
· systemd / launchd supervision · pytest
