# Showcase Edition — Read This First

This is a **sanitized snapshot** of a production automated trading system built
for **Polymarket US** (the CFTC-regulated US venue): a bot that trades the
15-minute BTC Up/Down markets autonomously — market data ingestion, fair-value
modeling, calibration, order placement, exit management, venue reconciliation,
and self-supervision — plus the hypothesis-driven research loop that develops
its strategy.

It is shared for portfolio/recruiting review. Credentials, API keys, account
identifiers, infrastructure addresses, and live balances/P&L have been removed
or replaced with illustrative figures (`.env.example` shows the configuration
shape with empty values). The code is otherwise the production code, and the
test suite passes: **428 of 429 tests** (the one failure is a known
date-sensitive recorder test, documented in the repo).

## Where to look

| Area | Files | What it shows |
|---|---|---|
| Strategy & pricing | `strategy.py`, `calibration.py` | Gaussian fair-value model, isotonic/Platt calibration with shrinkage, an empirical probability table (z × time-to-close buckets) that supersedes the raw model |
| Execution & truth | `execution.py`, `reconcile.py`, `resolutions.py` | Limit-order execution against the venue API; continuous reconciliation against venue-final records, with divergence adoption/quarantine rules |
| Data | `tape.py`, `recorder.py`, `replay.py` | Full market-data capture (book + trade tape + settlement-feed series), crash-durable recording, deterministic replay for research |
| Risk | `gateway.py`, `budget.py`, `callbudget.py` | Pre-trade risk gateway, hard position/capital caps, a live-loss budget stop, API call budgeting |
| Operations | `watchdog.py`, `deploy/`, `run_bot.sh`, `run_bot_mac.sh` | Self-restarting supervision (systemd/launchd), boundary-aligned starts, release deploy/rollback tooling |
| Research process | `RESEARCH_LOOP.md`, `research/HARNESS.md`, `prompts/` | Pre-registered hypotheses with kill criteria, holdout evaluation, realistic-fill simulation, verified/unverified result labeling |
| Tests | `tests/` | 429 tests: strategy, calibration, execution, reconciliation, recorder durability, chaos drills |

## Design principles visible in the code

- **Venue truth over local books.** Every position and result is reconciled
  against the venue's own records; local state is a cache, never the truth.
- **Measurement before promotion.** Strategy changes run in shadow first and
  are promoted only against pre-registered statistical bars (per-trade EV
  after fees, holdout, confidence intervals) — see `RESEARCH_LOOP.md`.
- **Fail closed.** Missing balance data means no trading; unreconcilable
  divergence means halt and report, never guess.
- **Everything is recorded.** The recorder exists so any trading day can be
  replayed and any result re-derived from raw inputs.

## Running it

Defaults to `DRY_RUN=true` (full pipeline, simulated orders against the live
book). See `TECHNICAL.md` for the full architecture and operations notes, and
`.env.example` for configuration.
