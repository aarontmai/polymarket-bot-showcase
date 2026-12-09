# Learnings — Condensed

The distilled findings from building and researching this system, roughly in
the order they were earned. Dollar figures from live trading are omitted by
design; paper-era results are labeled as such.

## Measurement comes first

- **Venue truth over local books.** Every position, fill, and result is
  reconciled against the venue's own records. Twice, the bot's books and the
  venue disagreed on share counts (identical numbers both times — 18.52 vs
  31.46 shares at the same price); the fix was to read *both* trade legs at
  reconstruction and adopt venue state, never to force-book local state.
- **Label hygiene decides conclusions.** An audit found 6.8% of historical
  training labels disagreed with the venue's final resolutions — and in the
  closest-margin band (≤2 bps), 40% disagreed. All model refits now use
  venue-final labels only.
- **Realistic fills or it doesn't count.** Early paper results ran on
  optimistic fill assumptions and are labeled UNVERIFIED to this day. The
  pipeline-era record (realistic fills) is kept strictly separate.
- **Check the raw order stream, not just the event log.** A trade can exist
  at the venue with no local entry event (a "secret fill" whose read-backs
  failed). The pre-entry venue-position check is what catches it.

## Calibration is the whole game

- **The model overstates its edge exactly where it trades.** Raw Gaussian
  fair values ran ~13 points overconfident on selected entries (n≈850),
  worst in the 0.85–0.90 band. Unconditionally the same model is
  *under*confident — the gap is a **selection effect** (winner's curse on
  chosen entries), not a distribution-shape problem. Fat-tailed
  replacements (Student-t) failed for exactly this reason.
- **An empirical table beat the formula.** A hierarchical-Beta table of
  realized win rates by (momentum z × time-to-close), with backoff, cut the
  holdout calibration gap in the traded bands from roughly −14/−12 points
  to about +2/+2 and log-loss from 0.62 to 0.54. The Gaussian survives as a
  coordinate system and prior; production authority moved to the table.
- **The worst cell is specific:** high momentum + late entry (z ≥ 1.85,
  τ > 780s) predicted 0.93 and realized 0.67. Early sharp moves revert;
  a trailing-vol σ is too calm right after them.

## The oracle is a mechanism, not a price

- **Settlement is a 60-second average of the CF Benchmarks BRTI index** —
  not a spot print, and not the feed we originally assumed (a paid
  Chainlink subscription would have bought the wrong index entirely).
  The strike is also a 60-second BRTI average, published by the venue.
- **Strike measurement noise is material.** Over 191 windows, a spot-based
  strike vs the venue's published strike was zero-mean but σ ≈ 5.5 bps;
  the spot-based outcome disagreed with the venue's own outcome 5% of the
  time overall — and 29–40% of the time in close windows. Any edge smaller
  than the measurement noise is fictional.
- **Scheduled jumps are scheduled.** Volatility in CPI/FOMC/NFP release
  windows ran ~3.5× control windows, and every tier-1 release lands exactly
  on a window boundary. The response is a shadow flag, not a gate — jumps
  retrace in-window, so the risk is whipsaw, not direction.

## Microstructure observations

- **The book runs on a metronome.** The dominant quoter refreshes roughly
  every 30 seconds; the winning side's ask disappears a median ~90 seconds
  before the close (absent in the final 30s in 82% of windows), earlier the
  wider the margin.
- **Stale quotes are mostly a mirage.** A shadow study showed +6–8¢/share
  of apparent value in lifting stale quotes; live probing filled ~17% of
  attempts and netted ~zero. The displayed quote is almost never liftable
  at the matching engine. Killed by experiment, not by opinion.
- **Exits were never the problem.** Across the paper era, the exit system
  (take-profit at 0.97, 10¢/12s stop) added value vs holding to settlement
  — stops alone contributed the majority. Losses concentrated in *entries*:
  specific price bands and the late-entry cohort.

## Operations lessons

- **Idempotency is a money feature.** A double-fill once put a position at
  ~$33 against a $25 cap. Order placement is now journaled and fsynced
  before submission, with pacing guards, and the cap is enforced on
  venue-acknowledged state.
- **Divergence policy: adopt and report, don't halt.** Halting on every
  book/venue mismatch cost more than it saved; reconcilable divergence is
  adopted loudly, unreconcilable divergence halts.
- **Feed blindness needs a ladder.** Feeds fail in distinguishable ways
  (spot vs book vs venue book vs discovery). Each has its own detection and
  a bounded response — verify, restart at a window boundary at most once,
  never restart a live bot blind.
- **Supervision must survive the host.** The bot runs under a
  self-restarting supervisor aligned to window boundaries, with deployment
  and rollback tooling, chaos drills (feed-kill, book-freeze, corrupted
  read-backs), and a written ops playbook.

## Research discipline

- **Pre-register or it didn't happen.** Every hypothesis declares its
  compass line (oracle reading vs participant monitoring), mechanism,
  pass bar, and kill criterion *before* the run. Verdicts cite per-trade
  EV after fees on holdout with a 95% CI; promotion requires the CI bottom
  above zero plus forward shadow evidence.
- **Dead ends stay dead.** Vol rescaling (it is recalibration in disguise),
  mean-reversion overlays (real but 3–5× too small), smoothing, book-shape
  features, and settlement-lock strategies were all tested and closed with
  the evidence on file.
- **More data sharpens measurement; it doesn't fix a negative-EV rule.**
  The correct response to a bad entry rule is a better gate, not more runs.
