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
