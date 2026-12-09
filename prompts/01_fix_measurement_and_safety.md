# Prompt: fix measurement, live-safety gates, and the model

Paste this into Claude Code from the repo root (or run
`claude -p "$(cat prompts/01_fix_measurement_and_safety.md)"`).

---

You are a senior quant developer on a Polymarket US 15-minute BTC Up/Down bot.
Read `CLAUDE.md` first and obey it. Then read `README.md`, `strategy.py`,
`execution.py`, `bot.py` (`_books_for_window`, window setup around the strike
snapshot, `_finalize_learning`), `usbook.py`, `config.py`, and QUANT_NOTES.md
Entries #18–#19.

## Why this work exists
A review on 2026-11-08 found that the paper P/L does not prove an edge:
- Oct 21–Nov 2: +$1,400 as-exited, but −$1,200 if every entry had been held to
  settlement. Entries lose money and the stop-loss is producing the profit.
- Calibration since the Oct 20 recalibration (n≈592): predicted 0.804, realized
  0.704. In the 0.75–0.80 bucket the realized win rate (~0.68) is BELOW the
  average price paid. Holding those entries to settlement loses money.
- Paper fills are not realistic: BUYs walk the global book (`execution.py`
  `_fill_book`), SELLs hit a US book snapshot up to 12 s old, and both fill at the
  instant of the signal with no delay. The stop-loss "saves" may be partly this
  artifact (live evidence: Nov 2, 21:15 PST, a stop filled 123 sh at 0.03).

The goal is NOT to make paper P/L look better. The goal is that paper P/L
predicts live P/L, and that the bot cannot trade on bad inputs.

The operator authorizes the default changes listed under each phase below. Everything
else follows CLAUDE.md (flags, defaults preserved, tests).

## Ground rules
- Branch `fix/measurement-and-safety` off `main`. One commit per numbered item.
- Keep `DRY_RUN=true`. Do not touch `.env`. Do not touch the running process.
- `python -m pytest -q` green before every commit. Add tests for every item;
  each test must fail on the old code and pass on the new code.
- Record `fill_basis` on every entry/exit post-mortem (`"realistic"` or
  `"legacy"`) so `tools/edge_report.py --fill-basis` can separate the eras.
- When something is ambiguous, pick the more conservative option (fewer
  trades, worse fills) and note it in the commit message.

## Phase 0 — Record the data so research can be replayed (foundation)
0.1 `recorder.py`: append-only capture to `data/YYYY-MM-DD/*.jsonl.gz` of
   (a) every US book snapshot both legs (full depth, receive timestamp, venue
   `transactTime`), (b) every spot tick (Coinbase + Binance), (c) the Chainlink
   BTC/USD value if obtainable (see 3.1), (d) window metadata incl. strike and
   strike_source, (e) every order the bot WOULD send (signal, limit, size).
   Runs inside the bot as a non-blocking task; never slows the eval loop
   (bounded queue, drop-and-count on overflow). Default ON (authorized).
0.2 `replay.py`: deterministic event-time replay of a `data/` day through the
   real `Strategy` + a fill simulator (Phase 1 rules), producing
   learning.jsonl-shaped records into a separate file. Same code path as
   live where possible. Test: replaying a recorded fixture twice yields
   byte-identical output.

## Phase 1 — Realistic paper fills (authorized as new default; legacy behind
`PAPER_FILL_MODEL=legacy`)
1.1 Both BUY and SELL paper fills walk the US venue book for the traded slug.
   If the US book is stale (> `US_BOOK_STALE_SECONDS`) or missing, the paper
   order does NOT fill.
1.2 Latency: a paper order is matched against the first book snapshot received
   at or after `signal_ts + simulated_delay`, where delay = live p95 create RTT
   if known, else `PAPER_FILL_DELAY_MS` (default 1500).
1.3 Queue/adverse selection: a resting limit only fills if a LATER snapshot
   shows the opposite side trading through the limit price (crossed), never
   just touching it. Fill size is limited to the displayed size at that
   level times `PAPER_QUEUE_FRACTION` (default 0.5).
1.4 Fees: taker formula fee coeff 0.0695 on every paper fill, always.
1.5 Stops: a stop SELL walks the book as it is after the delay; if depth is
   thin it walks down (no "fill at first-signal price" assumptions).
Acceptance: unit tests per rule; a replay of a recorded day shows legacy vs
realistic side by side via `edge_report.py --fill-basis`.

## Phase 2 — Live safety gates (authorized as new defaults)
2.1 `bot.py` `_books_for_window`: in LIVE mode, if the source is not `"us"` for
   BOTH legs, return no entry books (block entries; exits still allowed on the
   freshest US data, and force-close still runs). Emit `entry_skip_book_source`.
   Dry-run mirrors this so paper and live behave the same.
2.2 Block entries for a window whose `strike_source` is `spot_snapshot_late`
   unless an authoritative strike (metadata / Chainlink) is available. Emit
   `entry_skip_strike`.
2.3 Block entries when the US book's age exceeds `ENTRY_MAX_BOOK_AGE_SECONDS`
   (default 3.0), separately from the 12 s staleness used for display/exits.
2.4 Raise US book polling to the fastest rate the API tolerates (measure;
   target ≤ 1 s) with backoff on 429.
2.5 Exit limit prices round to `window.tick_size`, not a hardcoded 0.001.
2.6 Resolve the doc/code contradiction: README says hold-to-settlement is the
   default, but `FORCE_CLOSE_SECONDS=10` sells before settlement. Add
   `FORCE_CLOSE_ENABLED` (default true = current), log the per-window cost of
   force-closing winners vs settling, and document the choice. Do not flip it.

## Phase 3 — Model honesty
3.1 Strike and settlement reference: find the Chainlink BTC/USD stream the
   venue settles on (market metadata, docs.polymarket.us, Chainlink Data
   Streams / on-chain aggregator). If obtainable, use it for the strike and
   record it; measure the Coinbase–Chainlink basis per window. If not, record
   that it is unavailable and keep the gate from 2.2.
3.2 Volatility: compare the current 300 s realized-vol estimator against
   (a) EWMA vol, (b) vol from 1 s-sampled returns with a jump/fat-tail
   adjustment, (c) a Student-t (df fitted) instead of the normal CDF. Choose by
   out-of-sample log-loss on recorded windows, not by P/L.
3.3 Calibration: replace the single λ with a fitted calibration map
   (isotonic or logistic on [z, tau_fraction, vol_regime]) trained on the
   OLDER 70% of post-mortems and evaluated on the newest 30%. Ship behind
   `FAIR_CALIBRATION_MODE=lambda|fitted` (default lambda). Report Brier,
   log-loss and the bucket table for both on the holdout.
3.4 Do NOT change the confidence floor, Kelly multiplier or caps. If the
   fitted calibration would block most entries, that is a finding — report
   it; do not tune the floor to keep trade count up.

## Phase 4 — Shadow experiments (log only, never trade)
4.1 Opposite-leg shadow: every time an entry fires, record a shadow trade on
   the other leg at its realistic ask (Phase 1 rules, fees), held to
   settlement. Tag `shadow: "opposite_leg"`.
4.2 Stop-loss variants shadow: for each real position, simulate exits under
   persistence ∈ {0, 6, 12, 24}s and stop distance ∈ {5, 10, 15}c with
   realistic fills; record all.
4.3 No-trade baseline: log a random-entry control (same tau/size
   distribution, random leg) so we can tell skill from market drift.

## Phase 5 — Mac mini deployment
5.1 Replace hardcoded `/home/<user>/...` paths with the repo's own directory.
5.2 Add `deploy/macos/com.example.polymarket-bot.plist` (launchd: KeepAlive,
   RunAtLoad, logs to `~/Library/Logs/polymarket-bot/`) and an install script
   that copies it to `~/Library/LaunchAgents` and loads it. Keep the systemd
   files for Linux.
5.3 `netutil.py` proxy hacks must be no-ops when no proxy env is present.
5.4 `deploy/macos/README.md`: disable sleep (`sudo pmset -a sleep 0
   disablesleep 1`), auto-restart after power loss (`sudo pmset -a
   autorestart 1`), NTP check, how to check logs/status.

## Deliverable
Open a PR from `fix/measurement-and-safety` (do not merge). The PR body has:
what changed per item, test count before/after, and the output of
`python tools/edge_report.py --since 2026-10-21 --holdout-days 7` plus a
replay of at least one recorded day under legacy vs realistic fills. State
plainly whether the as-exited edge survives realistic fills. If it does not,
say so in the first line.
