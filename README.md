> **Showcase edition:** this is a sanitized snapshot shared for review.
> Start with [SHOWCASE.md](SHOWCASE.md) for a guided tour.

# Polymarket US — 15-Minute BTC Up/Down Scalping Bot

A production-structured, asyncio Python bot that scalps Polymarket's
15-minute Bitcoin Up/Down markets: it streams the live order book and a
fast BTC spot feed, prices each window with a lognormal fair-value model,
sizes positions with an aggressive modified-Kelly rule, dynamically scales
its risk/reward with a "greed scaler", and enforces hard risk guards
(position cap, slippage cap, order TTL, final-60-seconds no-trade rule,
stop-loss).

**Default mode is DRY-RUN** (`DRY_RUN=true`): the full pipeline runs
against live market data, but orders are simulated against the live book
— no credentials needed, no money moves. Live execution targets
**Polymarket US** (the operator's venue) behind a clean adapter interface; the
US adapter is **implemented** against the official docs + SDK and its
auth was verified read-only on 2026-10-17 — live trading remains OFF
until the operator explicitly flips `DRY_RUN=false` (see "Going live" below).

> **Do 15-minute BTC Up/Down markets exist on Polymarket US? YES.**
> Verified during this build: Polymarket US launched 15-minute Bitcoin
> Up/Down markets on **September 22, 2026** (5-minute markets exist since
> February 2026, and a 60-minute variant launched alongside). They run
> 24/7, BTC only in this format, settle on the **Chainlink BTC/USD**
> feed against a "price to beat" set at each window's start, and settle
> automatically. If the 15-minute product were ever unavailable, the
> nearest equivalents the same strategy could target are the US 5-minute
> and 60-minute BTC Up/Down markets (change `WINDOW_SECONDS`/discovery)
> or the identical 15-minute series on global Polymarket (not the operator's
> venue — different accounts, balances, and rules).

---

## Architecture

| File | Role |
|---|---|
| `main.py` | Entry point, CLI flags, live-mode guards (refuses to start live without credentials / with an incomplete adapter). |
| `config.py` | All parameters from `.env` (credentials, trading params, Kelly, greed scaler, fees). |
| `netutil.py` | Proxy-env hygiene: strips the IPv6 entries from `NO_PROXY` that make httpx fail on this VM (see "Network resilience"). |
| `discovery.py` | Finds the active 15m window via Polymarket's Gamma API (`btc-updown-15m-<epoch>`), extracts Up/Down token ids, tick size, min order size; strike from metadata if ever provided. |
| `book.py` | Streaming L2 order-book cache (global CLOB market WebSocket — public reference book for dry-run; see US note below), auto-reconnect + PING heartbeat, REST `/book` polling fallback. |
| `feed.py` | Fast BTC spot feed: Coinbase WebSocket ticker (Binance via `SPOT_FEED`), REST ticker polling fallback. Rolling realized-vol estimator + momentum z-score. |
| `strategy.py` | Fair-value model, Kelly sizing, entry/exit logic, hard guards. |
| `greed.py` | Dynamic risk-reward scaling ("greed scaler"). |
| `execution.py` | `ExecutionAdapter` interface, fully working `DryRunAdapter`, and the implemented `PolymarketUSAdapter` (official `polymarket-us` SDK). |
| `reporting.py` | Machine-readable reporting: `reports/events.jsonl` event stream + `reports/status.json` live status (see "Reporting & tracking"). |
| `state.py` | Restart persistence: accounting + open position → `reports/state.json`, restored at startup. |
| `bot.py` | Orchestration: window lifecycle, strike snapshot, signal→order→TTL-cancel flow, fill bookkeeping, settlement at window end, structured summary logs. |
| `tests/` | Unit tests (fair value, Kelly, greed scaler, US adapter with mocked SDK, bot fill regression, reporting) + an offline dry-run round-trip integration test. |

Data flow each evaluation tick (default every 0.25 s):

```
Gamma discovery ──► current window (tokens, strike)
CLOB WS ──────────► L2 book cache (best bid/ask both legs)
Coinbase WS ──────► spot ticks ──► realized vol sigma, momentum z
                         │
              fair value P(Up) = N( ln(S/K) / (sigma*sqrt(tau)) )
                         │
        greed scaler (edge, time left, momentum, vol regime)
                         │
     entry if best ask < fair − effective margin  (either leg)
     size  = modified Kelly × greed multiplier, hard-capped
                         │
     adapter places limit order ──► TTL cancel after 5 s
     exits: hold-unless-thesis-breaks (see Exit redesign):
            persisted stop-loss / thesis-break | full-value capture |
            take-profit / early take-profit (below the confidence
            floor only, never at a loss) | force-close
```

---

## Setup

```bash
cd polymarket-bot
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env        # defaults are already dry-run safe
python main.py              # DRY-RUN
```

Run the tests any time:

```bash
python -m unittest discover -s tests -v
```

### Dry-run

Dry-run needs **no credentials and no `.env` edits** — just run
`python main.py`. You'll see structured logs: window discovery, strike
snapshot, 5-second tick summaries (spot, strike, time remaining, model
fair value, best asks, sigma, momentum, balance, position, skip reason),
greed-state changes, and every simulated order/fill/cancel with its
sizing inputs (fair p, price, raw Kelly, multiplier, adjusted Kelly,
final size). The simulated balance starts at
`DRY_RUN_STARTING_BALANCE_USDC` (default $1,000) and books simulated
payouts at window settlement, so multi-window P&L is meaningful.

Simulation fidelity notes: marketable orders fill by walking the visible
book (VWAP); resting size is assumed NOT to fill during the 5-second TTL
(conservative); the book is the **global** venue's public book standing
in for the US book (see below); fees are simulated with
`FEE_TAKER_COEFF` — set to **0.0695**, the taker coefficient the US venue
itself publishes for this market (see "Fees").

### Network resilience (this VM)

Two quirks of the operator's VM network are handled inside the bot:

1. **httpx vs `NO_PROXY`:** the VM exports a `NO_PROXY` list containing
   bracketed/bare IPv6 entries (`[::1]`, `fd8b:...`). httpx parses each
   entry as a URL pattern and raised `Invalid port: ':1]'` for *every*
   request, breaking Gamma discovery while plain `curl` worked fine.
   `netutil.py` sanitizes the list in-process at startup (drops the
   IPv6 entries; the working HTTP(S)_PROXY egress is untouched).
2. **WebSocket upgrades are corrupted** by the egress proxy
   (`InvalidUpgrade: invalid Connection header: close`), so neither the
   Coinbase nor the CLOB WebSocket can connect here. Both feeds now
   fall back automatically: after **3 consecutive WS failures with no
   data**, the spot feed polls the Coinbase REST ticker (~1 s) and the
   book cache polls the CLOB REST `/book` endpoint (~1 s per token) for
   120 s, then retries the WebSocket (which remains the primary source
   wherever it works). Fallback engagement is logged and reported
   (`feed_status` events). Verified live on this VM 2026-10-17: full
   windows discovered, traded, and rolled over on REST fallbacks alone.

---

## Reporting & tracking

The bot emits a machine-readable stream that the Muse side watches and
relays to the operator (implemented in `reporting.py`):

- **`reports/events.jsonl`** — append-only, one JSON object per line:
  `{"ts", "epoch", "event", ...payload}`. Event types:
  - `window_open` — slug, strike (+ source), window start/end, tick, min size
  - `window_close` — result (`settlement_win|settlement_loss|win|loss|flat`),
    window P/L, cumulative P/L
  - `entry` — leg, fill price, shares, fair value, edge (cents), Kelly
    fraction + multiplier used, and the greed scaler state (margin
    factor, effective margin, effective Kelly multiplier, TP premium)
  - `exit` — reason (`take_profit|stop_loss|force_close|settlement`),
    price, shares, P/L
  - `order_cancel` — order id, final filled shares, context (TTL / roll)
  - `feed_status` — spot/book transitions: `ws`, `rest-fallback`, `ws-retry`
  - `discovery_status` — Gamma discovery ok / failing transitions
  - `auth_check` — US auth verification result (success/failure + shape
    only; **never** credential material)
  - `error` — execution/TTL-cancel failures
  - `daily_summary` — per-UTC-day windows traded, wins, day P/L,
    cumulative P/L (emitted at startup and at each UTC date rollover)
- **`reports/status.json`** — overwritten atomically on every change:
  mode, adapter status, current window (slug, strike, seconds
  remaining), open position, simulated cash, cumulative dry-run P/L,
  windows traded, win count, feed mode per feed, last event timestamp.

Rotation: `events.jsonl` is not rotated yet — at dry-run verbosity it
grows a few MB per week; add size-based rotation before any long live
run (see roadmap).

- **`reports/learning.jsonl`** — one post-mortem record per closed
  trade / settled position, written at window close when the outcome
  is known: full entry context (fair value, edge, Kelly inputs, greed
  state, spot vs strike, tau, ask at signal, entry slippage vs ask),
  exit context (reason, price, realized P/L), and counterfactuals —
  P/L if held to settlement, P/L if exited at the model's first exit
  signal, and `fair_on_right_side` (was the model's fair value on the
  correct side of 0.5 given the outcome). This is the calibration
  dataset for the model work in the roadmap.

  Post-mortem integrity note (2026-10-17): the entry record behind
  each post-mortem is created at FILL-APPLICATION time
  (`Bot._note_entry_fill`, called from `_apply_fill_delta`), not in
  `_execute`. On Polymarket US the common live path is place →
  read-back pending/failed → `filled=0` at place time → the fill
  surfaces at the TTL cancel read; when creation lived in `_execute`,
  those trades got no entry record and therefore no post-mortem at
  all (an audit found 2 `trade_postmortem` records against 44
  `venue_divergence` notes, only 1 with populated counterfactuals).
  Both fill paths now produce fully populated post-mortems; partial
  fills and add-on buys accumulate shares/VWAP into the one record.
  (Records for positions the venue attributes to merged/external
  flow — adopted with no bot-signaled entry — remain
  `venue_divergence` notes by design: there is no bot entry context
  to post-mortem.)
- **`reports/state.json`** — restart persistence (see below).

### Live-capital safety: the $500 cap and the risk-reward override

- **Hard cap:** in live mode the bot's effective bankroll is
  `min(real balance, LIVE_CAPITAL_CAP_USDC=$500) − committed`, and a
  second guard in the execution path refuses any buy that would push
  total committed capital above the cap. The bot cannot commit more
  than $500 across positions regardless of account size (buying power
  was $1,000.00 at the 2026-10-17 live check — see the balance note
  below; the $500 cap binds well below it either way).
  `MAX_POSITION_SIZE_USDC=$100` per position still applies on top.
- **Risk-reward override (the operator's rule, definition confirmed
  2026-10-17):** for a contemplated entry with expected return
  `ER = (fair_value − ask) / ask > 0.80`, the effective cap for THAT
  entry rises to `min(account balance, RR_OVERRIDE_CAP_USDC=$1,000)`
  and the signal is re-sized against it. The per-position $100 cap is
  **not** lifted. Enabled via `RR_OVERRIDE_ENABLED=true`; every
  evaluation (fired or not) is logged and recorded on the entry event
  (`rr_override` field). **Since the latency round below, the
  override keys off the LATENCY-ADJUSTED expected return** (the entry
  the bot will actually get after network delay and adverse drift —
  see "Latency-aware entries"), not the raw signal-time figure; the
  raw figure is still recorded (`expected_return_raw`, `er_basis`).
  This only makes the override stricter.

### Live balance semantics — what "balance" means here

All live sizing keys off ONE field: the USD row's **`buyingPower`**
from `account.balances()` (`PolymarketUSAdapter.get_available_balance`).
That is the venue's figure for capital deployable into new orders,
already net of reservations and holds. The sibling fields must not be
used for sizing — the 2026-10-17 live snapshot shows why:

| Field | Value | Note |
|---|---|---|
| `currentBalance` | $1,060.00 | headline total — includes held money |
| `buyingPower` | **$1,000.00** | ← the field sizing uses |
| `depositReservation` | $725.00 | much of the "cash" was a pending-deposit hold |
| `bonusReservation` | $275.00 | promotional/bonus funds under reservation |
| `bonusHold` | $380.00 | bonus amount on hold |
| `availableToWithdraw` | $0.00 | nothing withdrawable at that moment |

Sizing off `currentBalance` would have treated held money as
tradeable; `assetAvailable` likewise ignores order reservations that
`buyingPower` already nets out. If the USD row or its `buyingPower`
is missing, the adapter returns 0.0 (fail-closed: no balance, no
buys) rather than falling back to a field with the wrong semantics.
The $500 `LIVE_CAPITAL_CAP_USDC` cap binds below `buyingPower`
regardless.

### Live order safety: timeouts and create reconciliation

API latency through this VM's egress proxy is high (a read-only
balances call took ~18 s end-to-end on 2026-10-17), and the bot's
first live `orders.create` died with the SDK's "Request timed out"
at the 30 s default — the order had in fact never landed, but a
timeout alone cannot prove that. The adapter therefore:

- builds the SDK client with **`timeout=60` s** and logs the
  round-trip duration of every `orders.create`;
- treats a create failure as **ambiguous** when it is a timeout /
  connection error / 5xx — or when the response carries no order id —
  and **never blind-retries it** (a retry could double the position);
- **reconciles** instead: it polls `orders.list` for the market slug
  over ~30 s, matching slug + intent + YES-side price + quantity +
  creation recency. A match is *adopted* — tracked like a clean
  create, its status/fills read through the normal path, and the
  bot's 5-second TTL-cancel flow manages it. Only when no match
  appears (and at least one poll actually succeeded, so absence was
  observed rather than assumed) does the create get reported as
  rejected. A definitive 4xx rejection skips reconciliation entirely.
- Known limitation: `orders.list` returns *open* orders, so an order
  that filled completely and left the book before the first poll
  would not be adoptable; it would surface via balance/positions at
  window close instead. Mocked-SDK tests
  (`tests/test_us_reconcile.py`) cover adopt / absent / mismatch /
  stale / missing-id / definitive-rejection cases.

### Execution gateway + venue-truth adoption (2026-10-17 incident fix)

The bot's first live window exposed a structural flaw, reconstructed
fill-by-fill in **`reports/forensics-2026-10-17.md`** (generated by
`tools/forensics.py` from the venue's own activity feed): when a live
order's read-back failed or returned zero fills, the fills were never
applied to the strategy's local position, so the strategy re-signaled
and STACKED orders — the bot traded 1,420.53 shares bought / 1,456.33
sold in a single 15-minute window on a $500 bankroll (it happened to
end +$65.00; the risk, not the result, is the problem). It was NOT
manual trading: The operator only opened the app. The venue nets positions
per market per account, so local-only accounting on a shared account
is unsafe by construction.

The systemic fix is in the right modules, not in patches to the
symptom sites:

- **`gateway.py` — the single choke point for ALL live placement.**
  Every live order goes through `ExecutionGateway.place()`, which
  enforces, in order: **(i) entry lock** — no new order while any
  prior order this window is unconfirmed (create in flight, read-back
  failed, reconciliation inconclusive, TTL unresolved); fills must be
  KNOWN (create read-back, cancel read, or venue position delta)
  before the next entry; **(ii) window capital envelope** — cumulative
  committed capital this window, measured from the ADOPTED venue
  position cost, never exceeds the applicable cap ($500, or $1,000
  for an entry whose RR override fired); **(iii) single-position
  invariant** — entries only add to or reduce the adopted net
  position; a direction flip must first flatten (confirmed).
  Refusals emit a `gateway_block` event with the kind and reason.
- **Venue-truth adoption (the operator's directive: "keep the buy and bot
  sells merged").** At window setup, before every entry decision,
  and at window close, the bot reads `portfolio.positions()` for the
  target US slug and ADOPTS the venue's net position + `avgPx` as the
  strategy's working position. `state.json` is a cache, never the
  authority. Divergence → venue wins + `error` event +
  `venue_position_adopted` event + a `venue_divergence` learning
  record. A failed positions read fails CLOSED (window blocked at
  setup; entry aborted pre-entry) — unknown is never treated as flat.
  Window-close reconciliation compares bot-expected vs venue-actual
  before settlement accounting, so settlement books venue truth.
- **Anti-churn limits (same gateway, entries only).** The envelope
  caps CONCURRENT exposure, but the rebuilt bot still churned inside
  it — flatten → re-enter cycles, each legal, bleeding fees/spread
  (the 13:00 PT window on 2026-10-17 traded ~2,100 shares bought /
  ~1,960 sold across 80 fills and lost $85.00 without ever breaching
  the $500 envelope). The gateway now also enforces, per window:
  **(iv) cumulative turnover cap** — the sum of every entry's
  CONFIRMED filled cost (re-entries after flats count in full)
  blocks new entries at `WINDOW_TURNOVER_CAP_USDC` (default $1,000;
  the RR override does NOT lift it — it exists to stop fee bleed);
  **(v) re-entry cooldown** — no new entries for
  `REENTRY_COOLDOWN_SECONDS` (default 30) after any exit/flatten
  fill; **(vi) round-trip cap** — no new entries after
  `MAX_ROUND_TRIPS_PER_WINDOW` (default 3) completed entry→flatten
  cycles (a cycle completes when a venue adoption finds the market
  flat after one was open). Fill accounting is delta-based per order
  and counts confirmed fills only — an unconfirmed fill is not
  turnover until a cancel read or venue delta confirms it, the same
  discipline as the entry lock. Refusals emit `gateway_block` with
  kinds `turnover_cap` / `reentry_cooldown` / `round_trip_cap`.
  Exits are NEVER blocked by the anti-churn checks: a position can
  always be flattened.

### Latency-aware entries (telemetry, connection, adjusted-ER gate)

- **Telemetry (`latency.py`).** Every SDK call the US adapter makes
  (create, retrieve, list, cancel, balances, positions) is timed into
  a rolling tracker (last `LATENCY_STATS_WINDOW=50` calls, overall
  and per-method). `reports/status.json` carries `api_rtt_median_ms`
  / `api_rtt_p95_ms`; a background ping (read-only balances call)
  fires every `LATENCY_PING_SECONDS=30` when no call has been timed
  recently, keeping stats fresh and the connection warm.
- **Connection handling.** The SDK builds its own `httpx` client —
  one shared instance, so keep-alive pooling is inherent; there is NO
  supported option to inject a client or tune pool limits (httpx's
  default 5 s keep-alive expiry stands). Within the supported
  surface the bot: passes `timeout=60` and `max_retries=2`
  explicitly (the SDK auto-retries ONLY idempotent methods —
  GET/HEAD/OPTIONS/DELETE — on transient failures; POST creates are
  never auto-retried, by design), pre-warms the connection with a
  real balances call at startup, and keeps it warm via the ping.
  All SDK calls run via `asyncio.to_thread`, so a hung call occupies
  a worker thread, never the strategy loop.
- **Latency-adjusted entry gate.** Before any live entry (after the
  gateway checks), the bot estimates the entry it will ACTUALLY get:
  expected delay = rolling **p95 RTT** of `orders.create` (fallback:
  overall p95, then `LATENCY_DEFAULT_RTT_MS=20000`); adverse token
  drift over that delay comes from the same diffusion as the fair
  model — with z = ln(S/K)/(σ√τ), token delta is φ(z)/(σ√τ) and
  spot's log-move over the delay has std σ√delay, so **drift =
  φ(z)·√(delay/τ)** (σ cancels; max at the money, capped at 0.50).
  Adjusted ER = (fair − (ask + drift)) / (ask + drift). The entry is
  SKIPPED when the adjusted edge in cents falls below
  `LIVE_LATENCY_MARGIN_FRACTION` (default 1.0) × the greed scaler's
  effective margin for that entry, emitting `entry_skip_latency`
  with all inputs. In dry-run the gate runs in SHADOW mode (annotated
  events, never blocks) so live and simulated behavior can be
  compared. The RR override (above) keys off this adjusted ER.

### Confidence floor (the operator's tuning, 2026-10-17)

The bot only takes positions it is confident in: an entry leg must
have model fair value ≥ `MIN_ENTRY_FAIR_VALUE` (default **0.75** —
The operator's "doesn't take positions under 70-80 percent"). The floor is
enforced inside `Strategy.evaluate`, where the entry candidates are
gathered, BEFORE the best-candidate pick, the greed scaler, the
margin check, and Kelly sizing — for dry-run and live alike. Because
the RR override and the latency gate only ever see signals that
`evaluate` returns, neither can admit a sub-floor entry, and the
greed scaler has no path to lower the floor. Exits (stop-loss,
take-profit, force-close, settlement) are evaluated before the entry
path and are completely unaffected.

When every candidate leg is below the floor, the evaluation is a
skip: the strategy records the best-edge blocked candidate in
`Strategy.last_confidence_skip`, sets the tick-summary skip reason
(`confidence floor: fair X < floor 0.75 (LEG)`), and the bot emits an
**`entry_skip_confidence`** event (slug, leg, fair value, floor,
would-be ask and edge) — deduped per (slug, leg, 30 s bucket) so the
skips stay countable without flooding the event stream at the 4 Hz
evaluation rate.

**Epsilon policy.** The floor comparison is strict on the computed
double: `fair >= floor` passes, `fair < floor` blocks, with **no
tolerance band**. This is deliberate. Floating-point noise in the
fair computation is ~1e-12, so an epsilon would buy nothing
numerically — and any band wide enough to matter (say 1e-3) would
quietly turn the 0.75 floor into a 0.749 floor. The boundary tests
(`tests/test_confidence_floor.py`) are built by inverting the model
at a pinned tau and prove behavior at bit-exact equality (passes)
and one float ulp above the floor (blocks).

**Model-risk note.** In practice the line is soft anyway: fair value
is an estimate whose dominant error is sigma. The feed's realized-vol
estimator (trailing 300 s of ~1 s returns, n ≈ 300) carries a
relative standard error of ~1/sqrt(2n) ≈ 4%, and dFair/dsigma at the
floor (z = 0.674, phi(z) = 0.318) turns that into a **±0.009
one-sigma band on fair at 0.75** — a displayed 0.75 is a true
probability of roughly 0.74–0.76 before counting TWAP-settlement and
spot-staleness effects. Treat the floor as a confidence *regime*
boundary, not a knife edge; entries just above it are not materially
safer than entries just below it.

### Early take-profit (the operator's tuning, 2026-10-17)

Alongside the fair-value take-profit, a position may bank early once
it is up at least `TAKE_PROFIT_MIN_RETURN` (default **0.25** = +25%
over its entry cost basis — the venue-adopted avgPx basis for live
positions, since venue adoption sets `Position.entry_price`) — but
only when the calculation calls for it: the exit (reason
**`take_profit_early`**) fires when the position is eligible AND its
remaining edge (model fair value − current bid) has fallen below the
greed scaler's current effective margin, i.e. the position no longer
clears the bar we would require to enter or hold. A fat remaining edge
keeps the position open. Stop-loss precedence, the final-60s
force-close, and the gateway's exits-are-never-blocked rule are
unchanged. The `take_profit_early` exit event and the post-mortem's
exit context carry `return_at_exit` and `remaining_edge_cents` — the
two figures that justified banking — for meta-cognition.

### Exit redesign: hold-unless-thesis-breaks (the operator-approved, 2026-10-17)

The confidence floor fixed entry quality — and the post-mortems then
showed the **exits** systematically destroying the value those
entries created. In the paper run after the floor landed, window
after window the held-to-settlement counterfactual beat the realized
exits: +$240.00 available vs +$10.00 realized on one window's legs,
+$55.00 vs +$10.00 in the next (take-profits firing seconds after
entry), +$35.00 vs −$1.00 in another — where two "take-profit" exits
actually locked in *losses* on a window that finished UP. Stop-losses
whipsawed out on one-tick fair dips that reversed seconds later. The
redesign (all in `Strategy._evaluate_exit`, evaluated in this order):

1. **Stop-loss, persisted.** The legacy condition (fair ≤ entry −
   `STOP_LOSS_CENTS`) must now hold **continuously for
   `EXIT_PERSISTENCE_SECONDS` (12)** before it fires.
2. **Thesis-break (new, persisted).** Fair below `THESIS_BREAK_FAIR`
   (**0.50**) sustained for the same 12 s exits with reason
   **`thesis_break`**: the held side is now more likely wrong than
   right. In the final `LATE_WINDOW_SECONDS` (**90**) the threshold
   tightens to `THESIS_BREAK_FAIR_LATE` (**0.35**) — the exit bar
   *rises* as settlement nears, because by then the settlement TWAP
   is mostly printed and a high-confidence position is nearly
   riskless to hold.
3. **Full-value capture.** A bid ≥ `FULL_VALUE_CAPTURE_BID` (**0.97**)
   sells regardless of confidence state (reason `take_profit`): the
   remaining ≤ 3¢ of upside against gap risk is convergence, not
   impatience.
4. **Fair-value take-profit** and 5. **early take-profit** —
   **disabled while the held leg's fair ≥ `MIN_ENTRY_FAIR_VALUE`**:
   a token the model believes pays $1 with ≥ 75% probability has its
   value converge upward as the window runs down, and selling at
   "fair" mid-window forfeits that convergence and pays spread +
   fees again. When fair has decayed below the floor (but the thesis
   hasn't broken) they behave as before, with one hard guard: **a
   profit exit may only fire when the exit's net proceeds per share
   (bid − formula fee) exceed the entry price** — a take-profit
   never realizes a loss again.
6. **Force-close** in the final `FORCE_CLOSE_SECONDS` — unchanged,
   as is the rule that gateway anti-churn never blocks exits.

> **"Hold" needs one qualification.** The hold language in this
> section (and "optimal hold" elsewhere) refers to the *discretionary*
> exits — fair-value and early take-profit are disabled, so a position
> is not sold mid-window merely for being up. It does **not** mean
> every position rides to settlement: by default the force-close
> still flattens any open position in the final `FORCE_CLOSE_SECONDS`
> (10 s). Setting `FORCE_CLOSE_ENABLED=false` turns that off and
> positions genuinely ride to settlement. The default stays `true`
> (the behavior the bot has always run); each window's force-close
> cost — realized vs the held-to-settlement counterfactual — is
> logged as a `force_close_cost` event so the choice has a price tag.

Persistence is tracked per open position (keyed by token + opened
timestamp): a condition's clock starts at the first evaluation where
it holds and resets the moment it stops holding, the position
changes, or the position closes — a new position (hence any window
roll) starts fresh clocks. Every exit event and post-mortem exit
context now carries the audit trail: `exit_rule`, `fair_at_exit`,
`persistence_seconds`, `threshold_used`, `bid_at_exit`,
`entry_price`.

**Pass/fail metric.** The learning post-mortems already compute, for
every exited trade, the P/L *if held to settlement*. Before the
redesign that held-vs-realized delta was persistently negative
(exits subtracting value). The redesign passes if, over the paper
validation run, the delta **centers at ≥ 0** — exits should add (or
at worst not subtract) value versus simply riding positions to
settlement. It is validated in paper first and only promotes to live
on the operator's say-so.

### Entry discipline: capture / post-stop re-entry guards + late-window cutoff (2026-10-18)

The exit redesign fixed the sell side; the post-mortems then
isolated two **entry-side** leaks, both now guarded at the execution
gateway (invariants vii–ix in `gateway.py`), with the state fed by
exit fills as `bot.py` applies them — the single fill-application
point, so place-time fills, TTL cancel-read fills, and window-roll
fills all register, in live (venue-adopted) and dry-run modes alike.
Unlike the live-only placement invariants, these guards are
**enforced in both modes** (dry-run consults the same gateway
`check_*` methods before simulated placement). Refusals are
`gateway_block` events — kinds `capture_reentry`,
`post_stop_reentry`, `late_window` — reported **once per (window,
kind, leg)** (a refusal is deterministic for the rest of the window;
the strategy re-signals every tick), each with a matching
`entry_discipline_block` record in `learning.jsonl`, so blocks are
countable without flooding the stream. Exits are never blocked.

1. **Capture re-entry guard.** After a full-value capture exit
   (bid ≥ `FULL_VALUE_CAPTURE_BID`; the signal carries
   `exit_is_capture`), that leg is **closed for the rest of the
   window**. Evidence: windows on 2026-10-17/18 churned
   capture → re-enter at 0.95–0.978 → capture again (~25 entries in
   one window), each cycle risking ~97¢ to make ≤ 3¢, repeatedly
   locking small losses and forfeiting +$15–60 per window versus
   holding. The capture itself is *not* the problem — on the
   2026-10-18 16:15 UTC window it banked +$25.00 where holding to
   settlement would have been −$100.00 (a +$125.00 save) — only the
   re-entry loop is. The opposite leg stays open.
2. **Post-stop re-entry guard.** After a `stop_loss` or
   `thesis_break` exit on a leg, that leg is **closed for the rest
   of the window**: a thesis that broke does not un-break minutes
   later inside the same 15 minutes. Ordinary take-profit exits do
   **not** trigger this (capture has guard 1; TP re-entry stays
   governed by the anti-churn cooldown / round-trip rules).
3. **Late-window entry cutoff.** No **new** entries when fewer than
   `LATE_ENTRY_CUTOFF_SECONDS` (**90**) remain. Evidence: the
   −$145.00 window of 2026-10-18 — after a stop-out and a small
   take-profit, the bot re-bought **196 sh at 0.51 with ~63 s left**,
   fair barely at the 0.75 floor and momentum negative, straight to
   a −$100 settlement loss. A position opened that late has no time
   to be right in a way that pays for its spread and fees. This
   widens the strategy's 60 s final guard at the gateway/bot layer,
   where refusals are counted instead of silently skipped.

Both leg closures reset at the window roll (`begin_window`), as do
the reporting dedupe keys.

### Restart persistence

Accounting survives restarts (`state.py` → `reports/state.json`,
written atomically on every change): dry-run cash, cumulative P/L,
windows traded/wins, the current UTC day's P/L and counters (so
`daily_summary` reflects the full day across restarts), any open
position with its entry context, and closed trades awaiting their
learning record. On startup the bot restores all of it; a persisted
position whose window is still live is resumed, and one whose window
ended while the bot was down is marked `settlement_unknown_bot_down`
(learning record with unknown outcome + an `error` event) rather than
silently dropped.

### Venue-anchored ledger (live P/L)

Live P/L is **derived from venue truth, never from local fill
math**. The bot's own fill accounting proved untrustworthy (the
2026-10-17 state file printed −$1,750 cumulative / −$1,375 day while
venue truth for the day was ≈ −$20 at that point), so the live
ledger is a set of per-market FINALS booked from the venue, persisted
in `state.json` as `booked_windows` (venue slug → `{pnl, date,
source}`); cum/day P/L and the windows/wins counters are sums over
that dict, recomputed on every booking. `reports/status.json`
carries `ledger_source: "venue"` so consumers know the figures are
the venue's.

- **Booking at window close.** From the closing market's
  `portfolio.positions()` row:
  `final = realized + |net| × payout_leg − cost` — the venue's
  closed-flow `realized`, plus the settlement adjustment on the
  residual (residual shares × 1.0 if the position's leg won else
  0.0, minus the residual's venue cost basis). This reproduces the
  venue's own post-settlement `realized` to the cent on every
  settled 2026-10-17 market (1915z +66.71, 2000z −87.46, 2015z
  −51.49). The one approximation is the outcome: the bot compares
  final spot vs strike, the venue settles on a Chainlink TWAP — a
  photo-finish window could disagree, and a booked slug is never
  re-booked, so such a disagreement would persist (it would be
  visible in the window's learning records).
- **Booking at startup (reconcile).** Every live start pages the
  venue's `ACTIVITY_TYPE_POSITION_RESOLUTION` activities
  (`PolymarketUSAdapter.get_market_finals()`; a resolution's
  `afterPosition.realized` is the market's total realized including
  settlement) and books any settled bot market not yet booked —
  windows whose close-time booking was impossible (bot down, or the
  close read failed). Exactly-once per slug, across restarts.
- **Re-anchor.** A legacy state has no anchor marker
  (`ledger_anchor` in `state.json`): its stored cum/day figures are
  discarded at restore — NEVER restored — and the first startup
  reconcile seeds the baseline from today's settled bot markets,
  writes the marker, and emits a `ledger_reanchored` event with the
  discarded figures and the new baseline. Attribution scope: only
  `btc-updown-15m` markets count (the account's other flow — e.g.
  The operator's pre-bot combo, −$235.00 — is not the bot's), and before
  the anchor exists only today's markets seed (after anchoring,
  finals dated on/after the anchor date book, so a market that
  settled across a UTC midnight while the bot was down still lands,
  attributed to its slug date).
- **Fail-closed.** If the finals read fails at startup, the ledger
  continues from the last anchored state, an `error` event is
  emitted, and the anchor stays unwritten so the next start retries.
  One known gap: a market the bot exited FLAT before expiry posts
  no resolution activity (nothing to settle) and its positions row
  disappears — if its close-time booking also failed, no venue
  final exists to reconcile from; the window simply never books
  (its fills remain in `events.jsonl` for forensics). The scan is
  bounded (15 pages ≈ 1,500 activities); markets resolved beyond
  that depth while the bot was down are likewise missed.

---

## The fair-value model

The market pays $1 on "Up" if BTC ends the window at/above the strike
K (the Chainlink "price to beat" at window start). Modeling spot S as a
driftless lognormal diffusion over the remaining τ seconds:

```
P(Up) = N(z),   z = ln(S / K) / (sigma * sqrt(tau))
```

- `sigma` = per-√second volatility from the spot feed's rolling realized
  vol (stdev of ~1 s log returns over `VOL_WINDOW_SECONDS`).
- The textbook −½σ²τ drift term is omitted: at τ ≤ 900 s and σ ≈ 1e-4 it
  moves the probability by <0.01% — far below traded edges.
- As τ → 0, P collapses to a step at S = K. Sanity-checked in
  `tests/test_fair_value.py` (S≫K → ~1, S=K → 0.5, S≪K → ~0, τ→0 step,
  monotonicity, time-flattening).
- **Settlement nuance:** both venues settle on a Chainlink BTC/USD
  **60-second TWAP** around the window endpoints vs the start price —
  not a single spot print. The spot-based model is therefore an
  approximation (TWAP smoothing narrows the true distribution slightly
  near the strike). The strike itself is Chainlink's start-of-window
  price; Gamma exposes no machine-readable strike today (verified), so
  the bot snapshots the spot feed at window start as a proxy and logs a
  warning when that snapshot is late. Coinbase spot vs Chainlink basis
  is normally a few bps — another reason the strategy demands a minimum
  edge instead of trading every model/book gap.

---

## Position sizing — modified Kelly (aggressive)

For a binary bought at price `a` with model probability `p` (q = 1−p),
net odds b = (1−a)/a, and Kelly fraction:

```
f* = (p*b − q) / b  =  (p − a) / (1 − a)
```

The operator explicitly chose an aggressive tilt: the bot trades
**`KELLY_MULTIPLIER` × f\*** with `KELLY_MULTIPLIER = 1.1` by default —
10% more than standard Kelly — and the greed scaler can move the
effective multiplier within [1.0, 1.3] (below). Rules:

- f* ≤ 0 → no edge → no trade.
- f* is clamped to ≤ 1.0 of balance after multiplication (never leveraged).
- Final size = min(adjusted Kelly × available balance,
  `MAX_POSITION_SIZE_USDC`, available balance) — hard caps always win.
- If the resulting size is below the venue minimum (5 shares), no trade.
- Every order log line includes p, price, raw Kelly, multiplier,
  adjusted Kelly, and final size. Sizing applies identically in dry-run
  and live.

Worked example: p = 0.60, a = 0.50 → f* = 0.20 → ×1.1 = 0.22 of balance,
then capped by `MAX_POSITION_SIZE_USDC`.

⚠️ Over-Kelly sizing (anything > 1.0×) increases variance and drawdown
severity versus standard Kelly and versus fractional Kelly; 1.1× is a
deliberate, documented choice here, not a default we'd recommend
blindly. The hard caps are the real risk control.

---

## Dynamic risk-reward scaling (greed-leaning)

The greed scaler (`greed.py`) recomputes three effective parameters on
every evaluation from live inputs — edge magnitude (cents), fraction of
window remaining, momentum aligned to the side being evaluated (z-score
of recent spot drift, squashed to [−1, 1]), and volatility regime
(current realized vol ÷ its trailing ~30-min median baseline):

| Output | Formula (bounded) | Behavior |
|---|---|---|
| Effective `MIN_PROFIT_MARGIN_CENTS` | base × clamp(1 − 0.40·edge_strength·τ_frac + 0.35·(1−τ_frac)² + 0.25·vol_excess, **0.6**, **1.5**) | Strong edge + plenty of time → accept edges down to 0.6× base (trade more). Late window or chaotic vol → demand up to 1.5× base. |
| Effective `KELLY_MULTIPLIER` | clamp(1.1 + 0.20·edge_strength·max(0, momentum) − 0.10·(1−edge_strength) − 0.10·vol_excess, **1.0**, **1.3**) | Large edge + confirming momentum → up to 1.3×. Thin edge or extreme vol → down to 1.0×. |
| Take-profit premium | `GREED_PREMIUM_CENTS` × clamp(momentum, 0, 1) | Exit target = fair value + premium when momentum runs in our favor (let winners run). Momentum ≤ 0 → premium 0 → exit at fair value, as in the base strategy. |

where edge_strength = edge_cents / `GREED_EDGE_REF_CENTS` clamped to
[0, 1], and vol_excess = clamp(vol_ratio − 1, 0, 2).

**Hard limits never scale away:** `MAX_POSITION_SIZE_USDC`,
`MAX_SLIPPAGE`, the final-60-seconds no-open guard, force-close, and
the stop-loss (`STOP_LOSS_CENTS` below entry, evaluated on fair value)
bind regardless of greed state. The scaler state (inputs + all three
effective values) is logged whenever it changes materially and with
every order. It behaves identically in dry-run and live.

### Parameter table

| Config | Default | Meaning |
|---|---|---|
| `KELLY_MULTIPLIER` | 1.1 | Base aggressive Kelly multiplier |
| `GREED_MARGIN_MIN_FACTOR` | 0.6 | Floor for effective margin scaling |
| `GREED_MARGIN_MAX_FACTOR` | 1.5 | Ceiling for effective margin scaling |
| `GREED_EDGE_REF_CENTS` | 6.0 | Edge (cents) treated as a "strong" signal |
| `GREED_KELLY_MIN` | 1.0 | Greed-adjusted Kelly multiplier floor |
| `GREED_KELLY_MAX` | 1.3 | Greed-adjusted Kelly multiplier ceiling |
| `GREED_PREMIUM_CENTS` | 1.0 | Max take-profit premium over fair value |
| `MIN_PROFIT_MARGIN_CENTS` | 2.0 | Base entry margin the scaler scales |
| `MIN_ENTRY_FAIR_VALUE` | 0.75 | Confidence floor: ENTER only legs with model fair value ≥ this (hard, pre-greed; see below) |
| `MAX_POSITION_SIZE_USDC` | 100 | Hard per-position cap (never scaled) |
| `MAX_SLIPPAGE` | 0.01 | Hard limit-price distance from best quote |
| `ORDER_TTL_SECONDS` | 5 | Cancel resting orders after this |
| `NO_TRADE_FINAL_SECONDS` | 60 | No new entries in the final 60 s |
| `STOP_LOSS_CENTS` | 10 | Exit if fair value drops this far below entry |
| `TAKE_PROFIT_MIN_RETURN` | 0.25 | Early take-profit return threshold over entry basis (see below) |
| `THESIS_BREAK_FAIR` | 0.50 | Thesis-break exit: fair below this, sustained, exits |
| `THESIS_BREAK_FAIR_LATE` | 0.35 | Tighter thesis threshold in the final `LATE_WINDOW_SECONDS` |
| `LATE_WINDOW_SECONDS` | 90 | "Late window" starts this many seconds before window end |
| `EXIT_PERSISTENCE_SECONDS` | 12 | Stop-loss / thesis-break conditions must hold continuously this long |
| `FULL_VALUE_CAPTURE_BID` | 0.97 | Bid at/above this sells regardless of confidence state |
| `FEE_TAKER_COEFF` | 0 | US fee simulation (see Fees) |
| `WINDOW_TURNOVER_CAP_USDC` | 1000 | Cumulative confirmed entry cost per window (anti-churn; RR override does not lift) |
| `REENTRY_COOLDOWN_SECONDS` | 30 | Entry block after any exit/flatten fill |
| `MAX_ROUND_TRIPS_PER_WINDOW` | 3 | Completed entry→flatten cycles per window |
| `LATE_ENTRY_CUTOFF_SECONDS` | 90 | No new entries with fewer seconds than this remaining (entry discipline; see above) |

---

## Polymarket US vs global CLOB — what changed

The operator trades on **Polymarket US**, so the live path targets that venue.
The original draft spec assumed the global venue; differences that
mattered:

| Aspect | Global Polymarket (original spec) | Polymarket US (this build) |
|---|---|---|
| Venue | CLOB on Polygon, offshore | CFTC-regulated US exchange (QCX) |
| Auth | Polygon wallet private key → derived HMAC API creds | **Ed25519 keypair** from the developer portal (Key ID + Secret Key) — no wallet key |
| Client | `py-clob-client` | Official **`polymarket-us`** Python SDK (raw REST: `X-PM-Access-Key` / `X-PM-Timestamp` / `X-PM-Signature` headers) |
| Base URL | clob.polymarket.com | **api.polymarket.us** |
| Identifiers | Token ids (huge integers) | Trades by **market slug** — for this series `cpc-btc-updown-15m-<YYYY-MM-DD>-<HHMM>z` (UTC; verified read-only 2026-10-17). Orders priced off the YES side: buying NO/Down = `ORDER_INTENT_BUY_SHORT` with YES price = 1 − p |
| Docs | docs.polymarket.com | **docs.polymarket.us** |
| Fees | (venue-specific) | Formula fees — reported taker coefficient Θ ≈ 0.0695, maker rebate Θ ≈ 0.0125 (Sept 2026) — confirm current schedule in US docs |
| 15m BTC markets | Yes | **Yes — launched Sept 22, 2026** |

**What stayed the same:** the whole strategy stack — Gamma-style window
discovery (the US public API has its own Markets/Events/Series groups;
the bot's discovery currently reads the global Gamma series, whose
windows mirror the same product and settlement design, as the dry-run
data reference), the dual-feed design, the fair-value model, Kelly 1.1×
sizing, the greed scaler, all hard risk guards, dry-run-first operation,
and structured logging. The book feed likewise streams the global public
book as the dry-run reference; the US venue publishes its own market
WebSocket (`wss://api.polymarket.us/v1/ws/markets`) — point `book.py`
at it (it is slug-keyed) when finishing the live adapter so the traded
book and the modeled book are the same book.

### What the operator must do (US app / portal) vs what the bot handles

**The operator, in the Polymarket US app / developer portal:**
1. Complete identity verification in the Polymarket US app (required
   before trading or API access).
2. Fund the Polymarket US account (in-app deposit).
3. Go to **polymarket.us/developer**, create an API keypair — you'll
   get a **Key ID** and a **Secret Key** (Ed25519 private key, shown
   once). Put them in `.env` as `POLYMARKET_US_API_KEY_ID` and
   `POLYMARKET_US_ED25519_PRIVATE_KEY`. **Never paste them into chat,
   email, or git.** (Env names follow this build's spec; the portal
   labels them "Key ID" / "Secret Key" — confirm exact labels at
   docs.polymarket.us when generating.)
4. Decide the live bankroll and set `MAX_POSITION_SIZE_USDC` /
   `DRY_RUN=false` deliberately — live refuses to start otherwise.

**The bot / developer, to finish live mode — DONE 2026-10-17:**
1. ✅ Official SDK installed (`polymarket-us` 2.4.1, in
   `requirements.txt`); `PolymarketUSAdapter` implemented: US slug
   mapping (`us_market_slug()`), YES-side intent/price conversion in
   exactly one place, GTC + client-side TTL cancel, final-fill reads
   from the order object (`cumQuantity`/`avgPx`/state), balance from
   `account.balances()` buying power. Mocked-SDK unit tests cover all
   four intents, the 1−p price rule, cancel, and balance selection.
2. ✅ Fee schedule confirmed from the venue's own market metadata:
   `feeCoefficient = 0.0695` (taker Θ); `FEE_TAKER_COEFF` set to match.
3. ✅ US minimums confirmed read-only: `minimumTradeQty = 0.01`
   (fractional shares fine), tick `0.01`.
4. ✅ Read-only **auth smoke test PASSED** with the real credentials
   (2026-10-17): SDK balances endpoint returned the account's USD
   balance row (buying power resolvable, balance positive) and the
   positions endpoint responded — no orders placed. An `auth_check`
   event is recorded in `reports/events.jsonl`.
5. ⬜ Still open: point the *book feed* at the US venue's own market
   WebSocket (slug-keyed) instead of the global stand-in book, and have
   discovery read US event metadata (the US event exposes no strike
   either, so the spot-snapshot approach stays).

**What remains before live trading — only:**
- **the operator's explicit go-live decision** (`DRY_RUN=false` in `.env` /
  `--live`). Nothing else. The adapter is finished, auth is verified,
  the US account balance was confirmed funded (buying power $1,000.00
  at the 2026-10-17 live check — see "Live balance semantics" above
  for the full composition; the operator states $1,000 cash), the $500
  hard live cap + confirmed risk-reward override are implemented and
  tested, and accounting/learning now persist across restarts. First
  live session should still be supervised.

**What stays the same either way:** dry-run works today with zero
credentials; strategy, sizing, greed scaling, guards, and logs are
venue-independent.

---

## Fees

Polymarket US charges formula-based trading fees (fee ∝ Θ · p · (1−p)
per share, Θ = published coefficient). **Confirmed 2026-10-17 from the
US venue's own market metadata: `feeCoefficient = 0.0695`** for the 15m
BTC market (maker rebate Θ ≈ 0.0125 per earlier reporting). The bot's
`MIN_PROFIT_MARGIN_CENTS` must comfortably exceed expected fees or the
"edge" is fictional. `FEE_TAKER_COEFF` is set to 0.0695 in `.env`, so
dry-run fills now charge the real taker formula; the live adapter
reports the venue's actual collected commission
(`commissionNotionalTotalCollected`) on every fill.

---

## Where reality differed from the original draft spec

Kept honest, for the record:

1. **Package name:** the real global client is `py-clob-client`, not
   `py-polymarket-clob` — moot now: the US venue uses the official
   `polymarket-us` SDK instead. Neither is needed for dry-run.
2. **"Yes/No tokens" → actually Up/Down.** The strategy treats Up as
   the YES-equivalent leg and Down as its complement (fair_down =
   1 − fair_up) and checks **both** legs for entries.
3. **Settlement is a Chainlink TWAP vs the start-of-window price**, not
   "spot at close vs strike" — modeled as documented above.
4. **No strike in the API:** Gamma provides no price-to-beat field
   (verified live); the bot snapshots spot at window start (late
   snapshots are flagged in logs).
5. **5-second TTL is client-side.** Native expiring orders aren't a fit
   at this timescale on either venue (global GTD expirations have a
   minimum lead time far beyond 5 s), so the bot places GTC-style limits
   and cancels after `ORDER_TTL_SECONDS`, reading final fills from the
   cancel/order state.
6. **Tick size is dynamic:** Gamma reported `orderPriceMinTickSize`
   0.001 on one window and 0.010 on another during this build — the bot
   always reads it per-window instead of assuming. Minimum order size
   (5 shares) likewise comes from the market metadata.
7. **US identifiers/fees/auth** differ from global as tabulated above;
   anything not confirmable from public docs was a marked TODO in the
   adapter rather than an invented endpoint (all resolved 2026-10-17 —
   see "Going live").

## Verification performed

- `python -m compileall` — clean.
- `python -m unittest discover -s tests` — **90 tests, all passing**:
  fair-value properties, Kelly math + caps + 1.1× multiplier, greed
  scaler bounds/behavior, an offline dry-run round trip (signal →
  simulated fill → take-profit exit → profit), bot-level fill
  regression tests, reporting schema tests, Polymarket US adapter
  tests against a mocked SDK client, live-readiness tests ($500 cap
  binding + execution guard, RR-override trigger/resize, state
  save/reload with day P/L surviving a restart, orphaned-position
  reconciliation, learning-record counterfactuals), create
  reconciliation tests, the gateway/latency suite
  (`tests/test_gateway_latency.py`: RTT stats math, drift/adjusted-ER
  math, entry lock, venue-cost envelope, venue adoption, flip
  flatten-first, live gate block/pass, override on adjusted ER,
  dry-run shadow mode, adapter positions surface), and the
  anti-churn + venue-ledger suite (`tests/test_antichurn_ledger.py`:
  turnover cap incl. override non-lift and exits-never-blocked,
  unconfirmed-fill accounting, re-entry cooldown, round-trip
  counting/cap/reset, window-close booking from the venue row,
  re-anchor discarding legacy figures + baseline seeding,
  fail-closed reconcile with retry, adapter market-finals paging).
- Market discovery exercised **live** against the Gamma API (real
  current window, token ids, tick/min-size parsed) — after the
  `netutil` NO_PROXY fix (see "Network resilience").
- **Dry-run verified live on this VM** (2026-10-17): with WebSockets
  blocked by the egress proxy, the REST fallbacks carried full windows
  end-to-end — discovery, strike snapshot, spot/book updates, strategy
  entries/exits with fills applied, and a clean 18:45 UTC window
  rollover with `window_close` P/L booked in `reports/events.jsonl`.
  (A real bug was found and fixed in the process: executed fills were
  never applied to the strategy position, causing repeat entries every
  tick — see `tests/test_bot_fill.py`.)
- **Polymarket US adapter verified read-only** (2026-10-17): official
  SDK + real credentials → balances and positions endpoints answered;
  US market metadata (slug format, min qty 0.01, tick 0.01, fee
  coefficient 0.0695) read from the venue's public API. Live trading
  followed the same day under the operator's direct authorization; its first
  windows exposed the fill-accounting failure reconstructed in
  `reports/forensics-2026-10-17.md` and fixed by the execution
  gateway + venue-truth adoption (above).

## Further development (SME roadmap)

Concrete next improvements, roughly in value order:

1. **Model calibration tracking.** Log every entry's model probability
   vs the window's realized outcome (the reporting stream already has
   the inputs) and score the model (Brier score / reliability buckets)
   per day. If predicted 0.60s realize at 0.52, the Kelly inputs are
   lying and sizing must shrink — this is the single highest-value
   addition before real capital.
2. **TWAP-aware fair value.** Settlement uses a Chainlink 60-second
   TWAP at both window endpoints; near the strike and near expiry the
   TWAP smoothing materially narrows the outcome distribution vs the
   spot-print model. Model the trailing 60 s average explicitly in the
   final minutes.
3. **Trade the venue's own book.** Point discovery + book feed at the
   Polymarket US public API/WebSocket (slug-keyed) so the modeled book
   is the traded book; keep the global book only as a cross-check and
   alert on divergence. (Also removes the dry-run/live book mismatch.)
4. **Latency work.** The eval loop is 0.25 s and REST fallbacks poll at
   ~1 s; on a network where WebSockets work, measure tick-to-order
   latency end-to-end, consider the US private WS for fill updates
   instead of read-backs, and co-locate if live results justify it.
5. **Fee/edge accounting per trade.** Fees are now modeled at the
   confirmed Θ = 0.0695; extend reporting to per-trade net-edge
   (gross edge − fees − realized slippage) so the daily summary shows
   whether the strategy clears its costs, and auto-flag when
   `MIN_PROFIT_MARGIN_CENTS` is too thin for the current fee schedule.
6. **Strike source upgrade.** If Chainlink's BTC/USD stream becomes
   accessible (or the US API publishes the price-to-beat), replace the
   spot snapshot with the true strike and log the snapshot error
   distribution in the meantime.
7. **Robustness:** size-based rotation for `reports/events.jsonl`;
   a watchdog that restarts the bot on crash and alerts via the event
   stream; clock-skew check against venue time (US auth needs
   timestamps within 30 s); pre-window liquidity screen so dead windows
   are skipped instead of traded into.
8. **Backtesting harness.** Replay recorded book/spot data (start
   recording now, while dry-running) through the strategy offline to
   tune margin/Kelly/greed parameters on hundreds of windows before
   changing them live.

## Risk notes

This is a high-frequency strategy on 15-minute binary markets: model
error (spot-vs-Chainlink basis, TWAP smoothing), latency, thin books
near window boundaries, and fees can each erase the theoretical edge.
Kelly sizing above 1.0× is aggressive by design here. Dry-run it for a
meaningful sample (hundreds of windows) before considering live
capital, and treat `MAX_POSITION_SIZE_USDC` as the real risk dial.
