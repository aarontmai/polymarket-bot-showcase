"""
config.py — Configuration & credentials for the Polymarket **US**
15-minute BTC Up/Down scalping bot.

The operator trades on Polymarket US (the CFTC-regulated US exchange), NOT the
global Polygon CLOB. Consequences for credentials:

  * No Polygon wallet private key, no py-clob-client, no HMAC CLOB creds.
  * Polymarket US authenticates with an **Ed25519 keypair** generated in
    the Polymarket US developer portal (polymarket.us/developer) after
    in-app identity verification. You get a Key ID and a Secret Key
    (the Ed25519 private key, shown once — store it in .env, never chat).
  * Env var names below follow the task spec; the portal labels them
    "Key ID" and "Secret Key" — confirm the exact labels against
    docs.polymarket.us when generating yours (see README).

Everything is loaded from `.env` (see `.env.example`). Secrets are never
hard-coded and must never be pasted into chat.
"""

from __future__ import annotations

import difflib
import logging
import os
import re
from dataclasses import dataclass

log = logging.getLogger(__name__)


def _load_dotenv(path: str = ".env") -> None:
    """Load .env via python-dotenv when available; tiny fallback parser so
    the bot still runs if the package is missing."""
    try:
        from dotenv import load_dotenv

        load_dotenv(path)
        return
    except Exception:
        pass
    if os.path.exists(path):
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.startswith("#") or "=" not in line:
                    continue
                key, _, val = line.partition("=")
                os.environ.setdefault(key.strip(), val.strip().strip('"').strip("'"))


def _get(name: str, default: str = "") -> str:
    val = os.environ.get(name, default)
    return val.strip() if isinstance(val, str) else val


def _get_float(name: str, default: float) -> float:
    raw = _get(name, "")
    try:
        return float(raw) if raw != "" else default
    except ValueError:
        return default


def _get_int(name: str, default: int) -> int:
    raw = _get(name, "")
    try:
        return int(float(raw)) if raw != "" else default
    except ValueError:
        return default


def _get_bool(name: str, default: bool) -> bool:
    raw = _get(name, "").lower()
    if raw in ("true", "1", "yes", "y", "on"):
        return True
    if raw in ("false", "0", "no", "n", "off"):
        return False
    return default


# ------------------------------------------------------- .env key validation
# Typed config validation (2026-12-08 fixpack): a misspelled key in
# .env used to fail SILENTLY — the setting fell back to its default
# and the bot ran with different behavior than the operator believed
# was configured (the class of surprise behind the venue-day halt
# semantics). from_env now validates every key present in the .env
# FILE against KNOWN_ENV_KEYS before loading:
#   * a key that looks like a typo of a real setting (difflib close
#     match) raises ValueError naming the likely intended setting;
#   * any other unknown key also raises — fail loud at startup is
#     cheaper than a silently-wrong live bot;
#   * LEGACY_ENV_KEYS (documented below) are tolerated with a warning:
#     they are read by tooling around the bot, or were valid in older
#     config versions, and may legitimately sit in a long-lived .env.
# KNOWN_ENV_KEYS is pinned by a unit test that scans from_env's body
# for every _get*("NAME") it performs, so the list cannot drift from
# the code that reads the environment.
KNOWN_ENV_KEYS = frozenset({
    'BUDGET_DRIFT_CHECK_SECONDS', 'BUDGET_DRIFT_THRESHOLD_USDC',
    'C1_MAX_HOLD_SECONDS', 'C1_MAX_SIZE_USDC', 'C1_MAX_TAU_SECONDS',
    'C1_MIN_TAU_SECONDS', 'C1_MODE', 'C1_MOVE_BPS', 'C1_SPACING_SECONDS',
    'CALIBRATION_ARTIFACT_PATH', 'CALIBRATION_MIN_EDGE_CENTS',
    'CALIBRATION_PIPELINE_ENABLED', 'CALIBRATION_SMOOTHING_ENABLED',
    'CALL_BUDGET_CAPACITY', 'CALL_BUDGET_ENABLED',
    'CALL_BUDGET_REFILL_PER_SEC', 'CALL_BUDGET_RESERVE_TOKENS',
    'CANCEL_VERIFY_DELAY_SECONDS', 'CANCEL_VERIFY_RETRIES',
    'CLOCK_DRIFT_THRESHOLD_SECONDS', 'CROSSCHECK_BLOCK_ENTRIES',
    'CROSSCHECK_ENABLED', 'CROSSCHECK_POLL_SECONDS',
    'CROSSCHECK_SUSTAIN_SECONDS', 'CROSSCHECK_THRESHOLD_BPS',
    'DAILY_LOSS_HALT_USDC', 'DEPTH_BAND_CENTS', 'DEPTH_CAP_ENABLED',
    'DRY_RUN', 'DRY_RUN_STARTING_BALANCE_USDC',
    'ENTRY_MAX_BOOK_AGE_SECONDS', 'EVAL_INTERVAL_SECONDS',
    'EXIT_LADDER_CROSS_TICKS', 'EXIT_LADDER_MARKETABLE_SECONDS',
    'EXIT_LADDER_SWEEP_SECONDS', 'EXIT_LADDER_SWEEP_TICKS',
    'EXIT_PERSISTENCE_SECONDS', 'EXIT_UNCONFIRMED_REALERT_SECONDS',
    'FAIR_CALIBRATION_LAMBDA', 'FALLBACK_SIGMA_PER_SEC',
    'FEE_AWARE_MARGIN_ENABLED', 'FEE_TAKER_COEFF', 'FORCE_CLOSE_ENABLED',
    'FORCE_CLOSE_SECONDS', 'FULL_VALUE_CAPTURE_BID',
    'FUSE_ON_POSITION_DIVERGENCE', 'GREED_EDGE_REF_CENTS',
    'GREED_KELLY_MAX', 'GREED_KELLY_MIN', 'GREED_MARGIN_MAX_FACTOR',
    'GREED_MARGIN_MIN_FACTOR', 'GREED_PREMIUM_CENTS', 'KELLY_FRACTION_FINAL',
    'KELLY_MULTIPLIER', 'LATENCY_DEFAULT_RTT_MS', 'LATENCY_PING_SECONDS',
    'LATENCY_STATS_WINDOW', 'LATE_ENTRY_CUTOFF_SECONDS',
    'LATE_WINDOW_SECONDS', 'LEARNING_VENUE_OUTCOME_ONLY',
    'LIVE_BUDGET_ANCHOR_BALANCE_USDC', 'LIVE_BUDGET_ANCHOR_TS',
    'LIVE_BUDGET_STOP_ENABLED', 'LIVE_BUDGET_STOP_USDC',
    'LIVE_CAPITAL_CAP_USDC', 'LIVE_LATENCY_GATE_ENABLED',
    'LIVE_LATENCY_MARGIN_FRACTION', 'LOG_LEVEL', 'MAKER_FIRST_ENABLED',
    'MARKET_SHRINKAGE_W', 'MAX_POSITION_SIZE_USDC',
    'MAX_ROUND_TRIPS_PER_WINDOW', 'MAX_SLIPPAGE', 'MIN_ENTRY_FAIR_VALUE',
    'MIN_ORDER_SHARES', 'MIN_PROFIT_MARGIN_CENTS',
    'MOMENTUM_LOOKBACK_SECONDS', 'NO_TRADE_FINAL_SECONDS',
    'ORDER_TTL_SECONDS', 'PAPER_FILL_DELAY_MS', 'PAPER_FILL_MODEL',
    'PAPER_QUEUE_FRACTION', 'PER_TRADE_BANKROLL_CAP_PCT',
    'POLYMARKET_US_API_BASE_URL', 'POLYMARKET_US_API_KEY',
    'POLYMARKET_US_API_KEY_ID', 'POLYMARKET_US_API_SECRET',
    'POLYMARKET_US_ED25519_PRIVATE_KEY', 'RECONCILE_INTERVAL_SECONDS',
    'RECORDER_DIR', 'RECORDER_ENABLED', 'RECORDER_FLUSH_INTERVAL_SECONDS',
    'RECORDER_FLUSH_RECORDS', 'RECORDER_QUEUE_MAX',
    'RECORDER_SEGMENT_MAX_BYTES', 'REENTRY_COOLDOWN_SECONDS',
    'RR_OVERRIDE_CAP_USDC', 'RR_OVERRIDE_ENABLED', 'RR_OVERRIDE_THRESHOLD',
    'SELF_AUDIT_EPSILON_USDC', 'SELF_AUDIT_FIRST_DELAY_SECONDS',
    'SELF_AUDIT_INTERVAL_SECONDS', 'SLIPPAGE_BUFFER_CENTS',
    'SLIPPAGE_BUFFER_MAX_CENTS', 'SLIPPAGE_BUFFER_MIN_CENTS',
    'SLIPPAGE_STATS_WINDOW', 'SMOOTHING_DEBOUNCE_EVALS',
    'SMOOTHING_WINDOW_EVALS', 'SPOT_FEED', 'STOP_FALLBACK_DEPTH_CENTS',
    'STOP_FALLBACK_SECONDS', 'STOP_LOSS_CENTS', 'SUMMARY_LOG_SECONDS',
    'TAKE_PROFIT_ENABLED', 'TAKE_PROFIT_MIN_RETURN', 'THESIS_BREAK_ENABLED',
    'THESIS_BREAK_FAIR', 'THESIS_BREAK_FAIR_LATE', 'US_BOOK_ENABLED',
    'US_BOOK_POLL_SECONDS', 'US_BOOK_STALE_SECONDS', 'US_FEE_COEFFICIENT',
    'VENUE_GUARD_EPSILON_SHARES', 'VOL_WINDOW_SECONDS',
    'WATCHDOG_CHECK_SECONDS', 'WATCHDOG_ENABLED',
    'WATCHDOG_FEED_STALE_SECONDS', 'WATCHDOG_FEED_WARN_SECONDS',
    'WATCHDOG_LOOP_STALE_SECONDS', 'WATCHDOG_LOOP_WARN_SECONDS',
    'WATCHDOG_STARTUP_GRACE_SECONDS', 'WATCHDOG_WINDOW_ALERT_SECONDS',
    'WATCHDOG_WINDOW_GRACE_SECONDS', 'WINDOW_TURNOVER_CAP_USDC',
})

# Documented legacy/optional keys: tolerated in .env with a warning.
#   SSL_CERT_FILE — read by netutil.py (egress CA pinning), not by
#     Config; an operator may legitimately pin it in .env.
LEGACY_ENV_KEYS = frozenset({'SSL_CERT_FILE'})

_ENV_KEY_RE = re.compile(r"^\s*(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*=")


def _env_file_keys(path: str) -> list[str]:
    """Keys assigned in a .env file (names only; values never read)."""
    keys: list[str] = []
    try:
        with open(path, "r", encoding="utf-8") as fh:
            for line in fh:
                stripped = line.strip()
                if not stripped or stripped.startswith("#"):
                    continue
                match = _ENV_KEY_RE.match(line)
                if match:
                    keys.append(match.group(1))
    except OSError:
        pass
    return keys


def _validate_env_keys(env_path: str) -> None:
    """Fail loud on unknown/misspelled keys in the .env file.

    Raises ValueError on the first offending key set; legacy keys
    (LEGACY_ENV_KEYS) warn and continue. A missing file is not an
    error (defaults + process env are a supported configuration)."""
    if not os.path.exists(env_path):
        return
    unknown: list[str] = []
    for key in _env_file_keys(env_path):
        if key in KNOWN_ENV_KEYS:
            continue
        if key in LEGACY_ENV_KEYS:
            log.warning(".env key %s is legacy/optional (read outside "
                        "Config); ignoring it for Config purposes", key)
            continue
        unknown.append(key)
    if not unknown:
        return
    problems: list[str] = []
    for key in sorted(set(unknown)):
        close = difflib.get_close_matches(
            key, sorted(KNOWN_ENV_KEYS), n=1, cutoff=0.75)
        if close:
            problems.append(
                f"{key!r} looks like a typo of {close[0]!r}")
        else:
            problems.append(f"{key!r} is not a known setting")
    raise ValueError(
        f"unknown .env key(s) in {env_path}: " + "; ".join(problems)
        + ". Fix or remove them — a misspelled key otherwise falls "
          "back to a default silently.")


@dataclass
class Config:
    # --- Polymarket US credentials (Ed25519 keypair from the dev portal) ----
    us_api_key_id: str = ""        # POLYMARKET_US_API_KEY_ID  ("Key ID", UUID)
    us_secret_key: str = ""        # POLYMARKET_US_ED25519_PRIVATE_KEY ("Secret Key")
    us_api_base_url: str = "https://api.polymarket.us"  # per docs.polymarket.us

    # --- mode ---------------------------------------------------------------
    dry_run: bool = True                  # DRY_RUN — default ON, see README
    dry_run_starting_balance_usdc: float = 1000.0
    # HARD live bankroll cap (the operator, 2026-10-17): in LIVE mode the bot
    # treats its effective bankroll as min(real balance, this cap) minus
    # capital already committed, and refuses any buy that would push
    # total committed capital above the cap. The bot can never commit
    # more than LIVE_CAPITAL_CAP_USDC across positions, however large
    # the account balance is.
    live_capital_cap_usdc: float = 500.0  # LIVE_CAPITAL_CAP_USDC
    # Risk-reward override (the operator, 2026-10-17; definition CONFIRMED):
    # expected return ER = (fair_value - ask) / ask for the contemplated
    # entry. When ER > RR_OVERRIDE_THRESHOLD (0.80), the effective
    # bankroll cap for THAT entry rises from LIVE_CAPITAL_CAP_USDC to
    # min(account balance, RR_OVERRIDE_CAP_USDC). The per-position cap
    # (MAX_POSITION_SIZE_USDC) is NOT lifted. Every evaluation is
    # logged and recorded on the entry event, fired or not.
    rr_override_enabled: bool = False   # RR_OVERRIDE_ENABLED (true in .env)
    rr_override_threshold: float = 0.80  # RR_OVERRIDE_THRESHOLD
    rr_override_cap_usdc: float = 1000.0  # RR_OVERRIDE_CAP_USDC

    # --- core trading parameters -------------------------------------------
    max_position_size_usdc: float = 100.0     # MAX_POSITION_SIZE_USDC (hard cap)
    min_profit_margin_cents: float = 2.0      # MIN_PROFIT_MARGIN_CENTS (base)
    # Confidence floor (the operator, 2026-10-17): the bot may only ENTER a
    # position when the model's fair value for the contemplated leg is
    # at least this probability ("doesn't take positions under 70-80
    # percent" — 0.75 default, mid-band). Enforced in Strategy.evaluate
    # BEFORE the greed scaler and margin check, for dry-run and live
    # alike: no edge size, Kelly fraction, greed state, or the
    # risk-reward override can admit an entry below the floor (the
    # override only ever sees signals that already passed it). The
    # greed scaler can never lower it. Exits are unaffected.
    min_entry_fair_value: float = 0.75        # MIN_ENTRY_FAIR_VALUE
    # Fair-value recalibration (2026-10-20, QUANT_NOTES Entry #4): the
    # raw model runs systematically overconfident (pooled post-mortems
    # n=187: predicted mean 0.830 vs realized 0.791; the 0.75-0.80 band
    # predicted 0.766 vs realized 0.700 on Entry #3's running sample).
    # Every fair value the strategy produces is shrunk toward 0.5 on
    # the probability scale: fair = 0.5 + LAMBDA * (fair_raw - 0.5).
    # Lambda was fit by moment-matching the pooled sample (estimators:
    # moment 0.882, least-squares 0.919, Brier-optimal 0.920 — the
    # moment-match value is used, inside the mandated [0.6, 0.9]
    # band). The floor above now applies to the CALIBRATED fair —
    # that is the point of fixing the model rather than moving the
    # floor. 1.0 disables calibration (identity).
    fair_calibration_lambda: float = 0.88     # FAIR_CALIBRATION_LAMBDA
    # Calibration pipeline (2026-11-17, fix/calibration-pipeline):
    # a fitted isotonic/Platt calibrator (calibration.py, fit offline by
    # tools/fit_calibration.py) maps the RAW model probability to a
    # calibrated probability, which is then shrunk toward the market
    # price: p_final = w * p_cal + (1 - w) * ask. When enabled, the
    # ENTRY path (floor, edge, greed, Kelly) consumes p_final /
    # p_calibrated ONLY — never the raw probability. Exits are
    # unchanged. Default OFF: legacy behavior (lambda shrink + greed
    # Kelly) is untouched until the operator enables it. The artifact also
    # carries per-band gates (bands with out-of-sample realized
    # edge <= 0 on >= 100 samples are disabled).
    calibration_pipeline_enabled: bool = False  # CALIBRATION_PIPELINE_ENABLED
    calibration_artifact_path: str = "calibration_artifact.json"  # CALIBRATION_ARTIFACT_PATH
    # Shrinkage weight override; None = use the artifact's tuned w
    # (0.55 from the 2026-11-17 fit). MARKET_SHRINKAGE_W env sets it.
    market_shrinkage_w: float = -1.0           # MARKET_SHRINKAGE_W (<0 = artifact's w)
    # Fractional Kelly applied to p_final when the pipeline is on.
    # This is a NEW knob, not a change to KELLY_MULTIPLIER (1.1, which
    # still governs the legacy path and the greed scaler's range).
    kelly_fraction_final: float = 0.25         # KELLY_FRACTION_FINAL
    # Hard per-trade cap as a fraction of bankroll, applied in
    # ADDITION to MAX_POSITION_SIZE_USDC (which still binds first at
    # current balances). Never loosens any existing cap.
    per_trade_bankroll_cap_pct: float = 0.10   # PER_TRADE_BANKROLL_CAP_PCT
    # Minimum edge on p_final (cents) below which the pipeline does
    # not trade at all, on top of the greed/cost margin machinery
    # (which also runs on the final edge when the pipeline is on).
    calibration_min_edge_cents: float = 2.0    # CALIBRATION_MIN_EDGE_CENTS
    # Hamming smoothing + debounce over p_final (H-20261114-2). OFF by
    # default: measured entry slippage vs ask is ~0 and the latency
    # model prices added delay as adverse drift — see PR description.
    calibration_smoothing_enabled: bool = False  # CALIBRATION_SMOOTHING_ENABLED
    smoothing_window_evals: int = 9            # SMOOTHING_WINDOW_EVALS
    smoothing_debounce_evals: int = 3          # SMOOTHING_DEBOUNCE_EVALS
    max_slippage: float = 0.01                # MAX_SLIPPAGE (price units, hard cap)
    order_ttl_seconds: float = 5.0            # ORDER_TTL_SECONDS
    no_trade_final_seconds: float = 60.0      # NO_TRADE_FINAL_SECONDS (hard guard)
    force_close_seconds: float = 10.0         # flatten before resolution
    # Phase 2.6 (prompt 01): FORCE_CLOSE_ENABLED defaults True —
    # the behavior the bot has always run. Setting it False makes
    # positions ride to settlement instead of flattening in the
    # final seconds; that is a strategy decision for the operator, NOT a
    # default change. Per-window force-close cost (realized vs the
    # held-to-settlement counterfactual) is logged either way so
    # the decision has a price tag (bot.py, force_close_cost event).
    force_close_enabled: bool = True          # FORCE_CLOSE_ENABLED
    stop_loss_cents: float = 10.0             # STOP_LOSS_CENTS (always binding)
    # Early take-profit (the operator, 2026-10-17): bank profits early once a
    # position is up at least this fraction over its entry cost basis
    # (0.25 = +25%; the operator's band was 20-30%) — but ONLY when the model
    # agrees there's no strong reason to keep holding: the position's
    # remaining edge (fair value - current bid) must have fallen below
    # the greed scaler's current effective margin. A fat remaining edge
    # keeps the position open ("if the calculation calls for it"). The
    # return is measured against the position's entry price — in live
    # mode that IS the venue-adopted avgPx basis. This is an ADDITIONAL
    # exit path alongside the fair-value take-profit; stop-loss and the
    # force-close are unchanged, and gateway anti-churn never blocks
    # exits.
    take_profit_min_return: float = 0.25      # TAKE_PROFIT_MIN_RETURN
    # Exit redesign (the operator-approved, 2026-10-17): hold-unless-thesis-
    # breaks. Post-mortems showed that at >= 0.75-confidence entries
    # the legacy exits systematically destroyed value: fair-value and
    # early take-profits banked winners that would have converged to
    # 1.0, some "take-profits" even realized losses, and the stop-loss
    # whipsawed out on one-tick fair dips that reversed seconds later.
    # The redesign (see strategy.py _evaluate_exit):
    #   * While the held leg's fair >= MIN_ENTRY_FAIR_VALUE, the two
    #     take-profits are DISABLED — the position rides to settlement.
    #   * thesis_break: exit when fair < THESIS_BREAK_FAIR sustained
    #     continuously for EXIT_PERSISTENCE_SECONDS. In the final
    #     LATE_WINDOW_SECONDS the threshold tightens to
    #     THESIS_BREAK_FAIR_LATE (the exit bar rises as settlement
    #     nears — by then the TWAP is mostly printed).
    #   * The stop-loss gets the same persistence filter.
    #   * Take-profits (when active, i.e. fair decayed below the
    #     confidence floor) may only fire when the exit's NET proceeds
    #     per share (bid minus the formula fee) exceed the entry
    #     price — a profit exit never realizes a loss.
    #   * A bid >= FULL_VALUE_CAPTURE_BID sells regardless of
    #     confidence state: <= 3c of upside left is convergence, not
    #     impatience.
    thesis_break_fair: float = 0.50           # THESIS_BREAK_FAIR
    thesis_break_fair_late: float = 0.35      # THESIS_BREAK_FAIR_LATE
    late_window_seconds: float = 90.0         # LATE_WINDOW_SECONDS
    exit_persistence_seconds: float = 12.0    # EXIT_PERSISTENCE_SECONDS
    # CLASS 9 STOP-EXECUTION REWRITE (2026-10-27, QUANT_NOTES Entry #13
    # build note): the stop RULE is unchanged (10c, 12s persistence —
    # the 30s experiment failed and was reverted 2026-10-22), but its
    # EXECUTION is now marketable-first. If a stop_loss exit is still
    # unfilled STOP_FALLBACK_SECONDS after its first signal, the next
    # placement re-prices to a deep marketable limit (current bid minus
    # STOP_FALLBACK_DEPTH_CENTS, floor 0.01) instead of bid - 1c, so a
    # collapsing bid cannot strand the exit. N=20s is pre-registered
    # from the backtest: clean stops filled within ~15s, and the >20s
    # tail held ~80% of post-recal stop drag. Depth 10c covers the
    # ~9c US/global bid gap seen in the 2026-10-27 108.85s case.
    stop_fallback_seconds: float = 20.0       # STOP_FALLBACK_SECONDS
    stop_fallback_depth_cents: float = 10.0   # STOP_FALLBACK_DEPTH_CENTS
    full_value_capture_bid: float = 0.97      # FULL_VALUE_CAPTURE_BID
    # OPTIMAL HOLD (2026-10-20, QUANT_NOTES Entry #4; supersedes the
    # exit redesign's active rules): hold-to-settlement is the default
    # exit. Post-mortem held-vs-realized deltas showed thesis_break at
    # ~ -$759 cumulative (incl. -$300 and -$350 whipsaws in 24h) and
    # both take-profits leaking, while the 0.97 capture costs only
    # ~$3-6/window and the persisted stop-loss is net-positive
    # all-time. So: thesis_break and BOTH take-profit paths (fair-
    # value TP and early TP) are DISABLED by default; the code paths
    # remain for possible re-enable via these switches. Remaining
    # exits, in order: persisted stop_loss -> full-value capture
    # (bid >= FULL_VALUE_CAPTURE_BID) -> force-close.
    thesis_break_enabled: bool = False        # THESIS_BREAK_ENABLED
    take_profit_enabled: bool = False         # TAKE_PROFIT_ENABLED
    min_order_shares: float = 5.0             # venue minimum (confirm on US docs)

    # --- position sizing: modified Kelly ------------------------------------
    kelly_multiplier: float = 1.1             # KELLY_MULTIPLIER (aggressive, the operator's choice)

    # --- dynamic risk-reward scaling ("greed scaler") ------------------------
    greed_margin_min_factor: float = 0.6      # GREED_MARGIN_MIN_FACTOR
    greed_margin_max_factor: float = 1.5      # GREED_MARGIN_MAX_FACTOR
    greed_edge_ref_cents: float = 6.0         # edge (cents) treated as "strong signal"
    greed_kelly_min: float = 1.0              # GREED_KELLY_MIN
    greed_kelly_max: float = 1.3              # GREED_KELLY_MAX
    greed_premium_cents: float = 1.0          # GREED_PREMIUM_CENTS (max TP premium)

    # --- fees (US exchange) ---------------------------------------------------
    # Polymarket US charges formula-based fees (reported taker coefficient
    # Theta ~= 0.0695 as of Sept 2026, maker rebate Theta ~= 0.0125).
    # TODO: confirm the CURRENT schedule at docs.polymarket.us before live
    # trading. Dry-run charges taker fees on simulated fills when > 0:
    #     fee = FEE_TAKER_COEFF * price * (1 - price) * shares
    fee_taker_coeff: float = 0.0              # FEE_TAKER_COEFF

    # --- feeds / model --------------------------------------------------------
    spot_feed: str = "coinbase"               # SPOT_FEED: coinbase | binance
    vol_window_seconds: int = 300             # VOL_WINDOW_SECONDS
    momentum_lookback_seconds: int = 30       # MOMENTUM_LOOKBACK_SECONDS
    fallback_sigma_per_sec: float = 0.00012   # used until enough ticks arrive

    # --- latency telemetry + latency-adjusted entry gate ---------------------
    # The venue API is reached through a slow egress proxy (see
    # latency.py). The tracker keeps rolling RTT stats over the last
    # LATENCY_STATS_WINDOW calls; a read-only ping is taken every
    # LATENCY_PING_SECONDS when no API call happened recently, which
    # also keeps the SDK's pooled connection warm.
    latency_stats_window: int = 50            # LATENCY_STATS_WINDOW
    latency_ping_seconds: float = 30.0        # LATENCY_PING_SECONDS
    # Planning RTT before any create sample exists (and until the
    # overall stats have a few samples): 20 s, from the 2026-10-17
    # observation that a balances read took ~18 s through the proxy.
    latency_default_rtt_ms: float = 20000.0   # LATENCY_DEFAULT_RTT_MS
    # Entry gate (LIVE blocks; dry-run only shadow-logs): an entry is
    # skipped when its latency-adjusted edge — (fair - (ask + drift))
    # in cents, drift from latency.token_price_drift at the current
    # p95 RTT — falls below the greed scaler's effective margin times
    # this fraction. 1.0 = "the adjusted trade must still clear the
    # same bar the raw trade cleared".
    latency_gate_enabled: bool = True         # LIVE_LATENCY_GATE_ENABLED
    latency_gate_margin_fraction: float = 1.0  # LIVE_LATENCY_MARGIN_FRACTION

    # --- venue-truth guard ------------------------------------------------------
    # The venue NETS positions per market; the operator also trades this
    # account manually in the app. If the venue's position in the
    # target market differs from the bot's own accounting by more than
    # this many shares, the bot refuses the window (see bot.py
    # _check_venue_truth). Quantities are exact to ~0.01 sh in venue
    # reads, so the epsilon only absorbs conversion dust.
    venue_guard_epsilon_shares: float = 0.05  # VENUE_GUARD_EPSILON_SHARES

    # --- anti-churn (gateway, live only) -----------------------------------------
    # The rebuilt bot obeyed the gateway's concurrent-exposure envelope
    # yet still CHURNED: flatten -> re-enter cycles, each individually
    # legal, bled fees/spread (the 2026-10-17 13:00 PT window traded
    # ~2,100 shares bought / ~1,960 sold — 80 fills — and lost $85.00
    # INSIDE the $500 envelope). The gateway therefore also enforces,
    # per window (see gateway.py):
    #   * WINDOW_TURNOVER_CAP_USDC — cumulative committed capital:
    #     the sum of every ENTRY's confirmed filled cost this window
    #     (re-entries after flats count in full). New entries are
    #     blocked once the total reaches the cap. The RR override
    #     does NOT lift this cap — it exists to stop fee bleed.
    #   * REENTRY_COOLDOWN_SECONDS — after any exit/flatten fill, new
    #     entries are blocked for this long.
    #   * MAX_ROUND_TRIPS_PER_WINDOW — after this many completed
    #     entry->flatten cycles in one window, no new entries.
    # Exits are NEVER blocked by the anti-churn checks; entries only.
    window_turnover_cap_usdc: float = 1000.0   # WINDOW_TURNOVER_CAP_USDC
    reentry_cooldown_seconds: float = 30.0     # REENTRY_COOLDOWN_SECONDS
    max_round_trips_per_window: int = 3        # MAX_ROUND_TRIPS_PER_WINDOW

    # --- entry discipline (gateway state; enforced in BOTH modes) -------------
    # Post-mortems 2026-10-17/18 showed two entry-side leaks distinct
    # from the exit redesign (see gateway.py invariants vii-ix and
    # README "Entry discipline"):
    #   * CAPTURE RE-ENTRY: after a full-value capture exit (bid >=
    #     FULL_VALUE_CAPTURE_BID), the bot re-bought the same leg at
    #     0.95-0.978 and captured again, repeatedly — each cycle
    #     risking ~97c to make <= 3c and locking small losses. The
    #     capture itself is good (it saved +$125.00 vs holding on one
    #     window); only the re-entry loop is the defect. After a
    #     capture exit, that leg is closed for the rest of the window.
    #   * POST-STOP RE-ENTRY + LATE ENTRIES: the -$147.87 window of
    #     2026-10-18 re-bought 196 sh at 0.51 with ~63 s left AFTER a
    #     stop-out, fair at the floor, momentum negative -> -$100
    #     straight to settlement. After a stop_loss / thesis_break
    #     exit, that leg is closed for the rest of the window, and no
    #     NEW entries open in the final LATE_ENTRY_CUTOFF_SECONDS at
    #     all (the strategy's NO_TRADE_FINAL_SECONDS guard is 60 s;
    #     this widens the no-entry zone at the gateway/bot layer,
    #     where it is countable in reports).
    # Take-profit / capture exits do NOT trigger the post-stop guard
    # (capture has its own guard; ordinary TP re-entry stays governed
    # by the cooldown / round-trip rules above). Exits are never
    # blocked by any of this.
    # Raised 90 -> 240 on 2026-10-20 (the operator, "implement it all"):
    # the day's second live trade entered with ~111 s left and was
    # stopped out inside 30 s; four minutes is the new no-entry zone.
    late_entry_cutoff_seconds: float = 240.0   # LATE_ENTRY_CUTOFF_SECONDS

    # --- Phase 2 friction program (2026-10-20, the operator: "implement it all") -----
    # BLOW-UP FUSES. (a) Position-divergence fuse: if a scheduled
    # venue-truth check (window setup / pre-entry / pre-exit) finds
    # the venue position differing from the bot's expectation beyond
    # the share epsilon, ENTRIES halt for the rest of the UTC day
    # (exits and settlement handling continue) and the halt is logged
    # loudly. (b) Daily-loss halt: live entries stop for the day when
    # the venue-anchored day P/L reaches -DAILY_LOSS_HALT_USDC. In
    # paper mode both fuses only LOG would-be halts (measurement).
    fuse_on_position_divergence: bool = True   # FUSE_ON_POSITION_DIVERGENCE
    daily_loss_halt_usdc: float = 40.0         # DAILY_LOSS_HALT_USDC
    # --- Phase 1 robustness (2026-12-08, the operator: "build them all") ------------
    # CONTINUOUS RECONCILIATION (venue-reconciliation spec, Fix 1):
    # bot positions are reconciled against the venue positions record
    # on this cadence during live windows — not only at window setup /
    # pre-entry / pre-exit / close — so a fill that landed while its
    # read-backs failed is adopted within one cadence instead of at
    # the next scheduled check. Divergences take the existing Fix 3
    # report-only path (adopt + divergence_detected; halt only when
    # unreconcilable). The loop never delays an exit: it is a separate
    # task, it defers while any order is unresolved (the order's own
    # resolution path owns its fills — the exactly-once invariant),
    # and it makes at most one positions read per cadence.
    reconcile_interval_seconds: float = 30.0   # RECONCILE_INTERVAL_SECONDS
    # CANCEL VERIFICATION (spec Fix 2): a cancel response is not
    # believed until the order's terminal state is verified — by
    # order read-back (bounded retries below) and/or by the venue
    # positions record (a cancel claiming 0 fills against a non-flat
    # venue position is a filled-unobserved order, never a dead one).
    # A cancel that stays unverifiable after all channels freezes
    # THAT LEG to further entries for the rest of the window instead
    # of engaging the window-wide entry lock.
    cancel_verify_retries: int = 3             # CANCEL_VERIFY_RETRIES
    cancel_verify_delay_seconds: float = 1.0   # CANCEL_VERIFY_DELAY_SECONDS
    # EXIT-PATH REDUNDANCY: an exit fill is confirmed by BOTH the
    # order read-back and the venue position delta (whichever lands
    # first — see Bot._cancel_and_verify), and repeat exit placements
    # for a still-open position escalate along a ladder keyed to
    # seconds-to-close: patient at the signal price first, then a
    # marketable cross of EXIT_LADDER_CROSS_TICKS ticks once inside
    # EXIT_LADDER_MARKETABLE_SECONDS, a deeper sweep of
    # EXIT_LADDER_SWEEP_TICKS inside EXIT_LADDER_SWEEP_SECONDS, and
    # a floor-price sweep inside the force-close horizon. The ladder
    # changes exit EXECUTION only — never the exit decision, the
    # shares, or any exit rule.
    exit_ladder_marketable_seconds: float = 120.0  # EXIT_LADDER_MARKETABLE_SECONDS
    exit_ladder_cross_ticks: int = 1           # EXIT_LADDER_CROSS_TICKS
    exit_ladder_sweep_seconds: float = 60.0    # EXIT_LADDER_SWEEP_SECONDS
    exit_ladder_sweep_ticks: int = 3           # EXIT_LADDER_SWEEP_TICKS
    exit_unconfirmed_realert_seconds: float = 30.0  # EXIT_UNCONFIRMED_REALERT_SECONDS
    # $1,000 TRAINING-BUDGET STOP (the operator, 2026-12-07: the live run
    # continues until cumulative live losses reach $1,000 from the
    # flip, then flips back to paper): enforced IN the bot. The tally
    # is the sum of VENUE-FINAL bookings (Bot._book_window — window
    # close finals, venue-final corrections, startup-reconcile
    # bookings) for markets whose window START is at/after the
    # anchor's window start. The re-anchored ledger cumulative is NOT
    # used (it spans pre-flip venue history). Anchor: the Dec-7 live
    # flip, 2026-12-08T03:31:00Z, venue balance at flip $1,219.84 —
    # so the stop fires at a venue-final tally of -$1000.00
    # (balance ~$220 equivalent, modulo unbooked-window lag: a
    # market books when its venue final lands, and the startup
    # reconcile backfills before trading). State persists in
    # reports/live_budget_state.json; once triggered it stays
    # triggered until that file is reset by hand. Entries stop;
    # exits and settlement handling continue.
    live_budget_stop_enabled: bool = True      # LIVE_BUDGET_STOP_ENABLED
    live_budget_stop_usdc: float = 1000.0      # LIVE_BUDGET_STOP_USDC
    live_budget_anchor_ts: float = 1796699460.0  # LIVE_BUDGET_ANCHOR_TS (2026-12-08T03:31:00Z)
    live_budget_anchor_balance_usdc: float = 1219.84  # LIVE_BUDGET_ANCHOR_BALANCE_USDC
    # BUDGET DRIFT ALARM (2026-12-08 fixpack): the budget counter's
    # implied balance (anchor balance + cumulative) is compared
    # against a fresh venue balance read on this cadence (riding the
    # continuous reconcile loop). The operator also trades MANUALLY on this
    # shared account, so drift alone is expected — the alert is
    # informational only (event + status fields, NEVER a halt) and
    # carries the quarantined-activity total since the anchor, which
    # is the part of the drift manual activity explains.
    budget_drift_threshold_usdc: float = 25.0  # BUDGET_DRIFT_THRESHOLD_USDC
    budget_drift_check_seconds: float = 600.0  # BUDGET_DRIFT_CHECK_SECONDS
    # VENUE-TRUTH LEARNING LABELS (2026-12-08 fixpack): when True
    # (default), a live trade's post-mortem is finalized ONLY with
    # the venue's published resolution (Gamma) as its window outcome;
    # until that lands the record stays explicitly PENDING (held in
    # state, resolved at a later window setup / startup) instead of
    # being labeled by the bot's own spot-vs-strike reading — the
    # label-hygiene failure measured at 6.83% disagreement on
    # 2026-12-08. Set False only to restore the legacy behavior
    # (spot-judged labels, flagged provisional) for diagnosis.
    learning_venue_outcome_only: bool = True   # LEARNING_VENUE_OUTCOME_ONLY
    # HOURLY SELF-AUDIT: the bot reconciles its ledger against venue
    # activities (finals + trade cash flows) on this interval; any
    # divergence beyond SELF_AUDIT_EPSILON_USDC is an incident event.
    self_audit_interval_seconds: float = 3600.0  # SELF_AUDIT_INTERVAL_SECONDS
    self_audit_first_delay_seconds: float = 600.0
    self_audit_epsilon_usdc: float = 0.50      # SELF_AUDIT_EPSILON_USDC
    # FEE-AWARE MARGIN: an entry's edge must clear the modeled
    # round-trip cost — taker fee at the ask + taker fee at the
    # expected exit (~fair), both fee = US_FEE_COEFFICIENT * p * (1-p)
    # per share — plus a slippage buffer (the rolling adverse-slippage
    # estimate from the telemetry loop, clamped to
    # [SLIPPAGE_BUFFER_MIN_CENTS, SLIPPAGE_BUFFER_MAX_CENTS], with
    # SLIPPAGE_BUFFER_CENTS as the pre-telemetry default). The greed
    # scaler's margin still applies ABOVE this floor:
    # required = max(greed margin, cost floor).
    us_fee_coefficient: float = 0.0695         # US_FEE_COEFFICIENT
    fee_aware_margin_enabled: bool = True      # FEE_AWARE_MARGIN_ENABLED
    slippage_buffer_cents: float = 0.5         # SLIPPAGE_BUFFER_CENTS
    slippage_buffer_min_cents: float = 0.25    # SLIPPAGE_BUFFER_MIN_CENTS
    slippage_buffer_max_cents: float = 3.0     # SLIPPAGE_BUFFER_MAX_CENTS
    slippage_stats_window: int = 100           # SLIPPAGE_STATS_WINDOW
    # MAKER-FIRST EXECUTION: entries first rest a limit at the
    # prevailing bid (+1 tick when the edge at that price still
    # clears the hurdle) for the normal TTL; on no fill the signal is
    # re-evaluated fresh next tick and may cross as taker only if it
    # still clears the fee-aware hurdle at the then-current ask.
    # Exits are never maker (risk first — always taker/immediate).
    maker_first_enabled: bool = True           # MAKER_FIRST_ENABLED
    # DEPTH-AWARE SIZING: entry shares are capped at the visible ask
    # depth within DEPTH_BAND_CENTS of the best ask.
    depth_cap_enabled: bool = True             # DEPTH_CAP_ENABLED
    depth_band_cents: float = 2.0              # DEPTH_BAND_CENTS
    # US-BOOK SIGNALING: the strategy's book comes from the Polymarket
    # US venue's own book for the cpc- market (REST poll), not the
    # global CLOB stand-in. The global book remains only as a
    # fallback, with a loud degraded-mode log when the US book is
    # stale/unavailable.
    us_book_enabled: bool = True               # US_BOOK_ENABLED
    # Poll cadence (Phase 2.4, prompt 01): entries are age-gated at
    # ENTRY_MAX_BOOK_AGE_SECONDS (3 s), so the poll targets <= 1 s.
    # The venue answered 429 at a 1 s cadence in the first live
    # check (2026-10-20 21:16 UTC) — that is now handled by an
    # explicit rate-limit backoff in the feed (429/1015 errors grow
    # a dedicated backoff that dominates the poll delay and decays
    # on success) instead of by a permanently gentle cadence.
    us_book_poll_seconds: float = 1.0          # US_BOOK_POLL_SECONDS
    us_book_stale_seconds: float = 12.0        # US_BOOK_STALE_SECONDS

    # --- Phase 0 recorder (prompt 01, 2026-11-08) ----------------------------
    # Append-only capture of US book snapshots, spot ticks, window
    # metadata and would-be orders under data/YYYY-MM-DD/ (see
    # recorder.py). Default ON (the operator-authorized in prompt 01): the
    # eval loop only does a non-blocking queue put, and a full queue
    # drops-and-counts rather than stalling trading.
    recorder_enabled: bool = True              # RECORDER_ENABLED
    recorder_dir: str = "data"                 # RECORDER_DIR
    recorder_queue_max: int = 10000            # RECORDER_QUEUE_MAX
    # Durability policy (2026-11-17 rework): the writer flushes +
    # fsyncs every open segment when either count is hit, so a hard
    # kill (VM replacement) loses at most ~this many records/seconds
    # per stream. Segments rotate + compress at the size cap.
    recorder_flush_records: int = 50           # RECORDER_FLUSH_RECORDS
    recorder_flush_interval_seconds: float = 2.0  # RECORDER_FLUSH_INTERVAL_SECONDS
    recorder_segment_max_bytes: int = 8 * 1024 * 1024  # RECORDER_SEGMENT_MAX_BYTES

    # --- Phase 1 realistic paper fills (prompt 01, 2026-11-08) ---------------
    # PAPER_FILL_MODEL=realistic (the new default, the operator-authorized):
    # dry-run fills are produced by fillsim.py — US-book only, matched
    # after a simulated delay, queue-capped resting fills, taker fees
    # always. "legacy" preserves the pre-Phase-1 behavior exactly
    # (instant walk of the cached book, FEE_TAKER_COEFF-gated fees) so
    # the two eras can be compared via fill_basis in post-mortems.
    paper_fill_model: str = "realistic"        # PAPER_FILL_MODEL
    paper_fill_delay_ms: float = 1500.0        # PAPER_FILL_DELAY_MS
    paper_queue_fraction: float = 0.5          # PAPER_QUEUE_FRACTION

    # --- Phase 2 entry gates (prompt 01, 2026-11-08) ---------------------------
    # Entries require the US book for BOTH legs (2.1), an authoritative
    # strike (2.2), and a US book no older than this at entry time
    # (2.3) — separately from the 12 s staleness used for display and
    # exits. Exits are never gated by any of these.
    entry_max_book_age_seconds: float = 3.0    # ENTRY_MAX_BOOK_AGE_SECONDS

    # --- C1 stale-quote module (Study 20261208-c1-shadow) ---------------
    # off | shadow | probe. Default off: the module is inert until
    # flipped. shadow logs c1_signal events + counterfactual refresh
    # captures and places NO orders. probe places real IOC lifts at
    # the stale ask through the normal entry path (parent flips it).
    c1_mode: str = "off"                       # C1_MODE
    c1_move_bps: float = 15.0                  # C1_MOVE_BPS
    c1_min_tau_seconds: float = 120.0          # C1_MIN_TAU_SECONDS
    c1_max_tau_seconds: float = 780.0          # C1_MAX_TAU_SECONDS
    c1_max_size_usdc: float = 25.0             # C1_MAX_SIZE_USDC
    c1_max_hold_seconds: float = 35.0          # C1_MAX_HOLD_SECONDS
    c1_spacing_seconds: float = 180.0          # C1_SPACING_SECONDS

    # --- Phase 2 robustness (2026-12-08): watchdog / call budget / feed check
    # DEAD-MAN'S SWITCH (watchdog.py): in-bot liveness verification —
    # window_open cadence, feed freshness, event-loop scheduling lag —
    # with watchdog_alert / watchdog_escalated events and a
    # supervisor-facing flag in status.json. Detection only: the
    # watchdog never restarts anything and never touches trading.
    watchdog_enabled: bool = True              # WATCHDOG_ENABLED
    watchdog_check_seconds: float = 15.0       # WATCHDOG_CHECK_SECONDS
    watchdog_feed_warn_seconds: float = 60.0   # WATCHDOG_FEED_WARN_SECONDS
    watchdog_feed_stale_seconds: float = 120.0  # WATCHDOG_FEED_STALE_SECONDS
    watchdog_window_alert_seconds: float = 960.0   # WATCHDOG_WINDOW_ALERT_SECONDS
    watchdog_window_grace_seconds: float = 900.0   # WATCHDOG_WINDOW_GRACE_SECONDS
    watchdog_loop_warn_seconds: float = 5.0    # WATCHDOG_LOOP_WARN_SECONDS
    watchdog_loop_stale_seconds: float = 30.0  # WATCHDOG_LOOP_STALE_SECONDS
    watchdog_startup_grace_seconds: float = 120.0  # WATCHDOG_STARTUP_GRACE_SECONDS
    # VENUE-CALL BUDGET (callbudget.py): token bucket over Polymarket
    # US SDK calls with priority classes (exit > reconciliation >
    # entry > telemetry) and a reserve only exits may draw. Advisory
    # pacing only — see callbudget.py for the bypass/liveness rules.
    call_budget_enabled: bool = True           # CALL_BUDGET_ENABLED
    call_budget_capacity: float = 20.0         # CALL_BUDGET_CAPACITY
    call_budget_refill_per_sec: float = 5.0    # CALL_BUDGET_REFILL_PER_SEC
    call_budget_reserve_tokens: float = 4.0    # CALL_BUDGET_RESERVE_TOKENS
    # FEED CROSS-CHECK (feedcheck.py): a second spot source (Kraken)
    # polled as a sanity reference ONLY — it never feeds the model.
    # Divergence and clock-drift episodes emit events; blocking NEW
    # entries while diverged requires CROSSCHECK_BLOCK_ENTRIES=true
    # (default OFF = observe-only). Exits are never blocked.
    crosscheck_enabled: bool = True            # CROSSCHECK_ENABLED
    crosscheck_block_entries: bool = False     # CROSSCHECK_BLOCK_ENTRIES
    crosscheck_poll_seconds: float = 5.0       # CROSSCHECK_POLL_SECONDS
    crosscheck_threshold_bps: float = 25.0     # CROSSCHECK_THRESHOLD_BPS
    crosscheck_sustain_seconds: float = 10.0   # CROSSCHECK_SUSTAIN_SECONDS
    clock_drift_threshold_seconds: float = 2.0  # CLOCK_DRIFT_THRESHOLD_SECONDS

    # --- runtime ----------------------------------------------------------------
    eval_interval_seconds: float = 0.25
    summary_log_seconds: float = 5.0
    log_level: str = "INFO"

    @property
    def min_profit_margin(self) -> float:
        """Base margin in price units (0..1)."""
        return self.min_profit_margin_cents / 100.0

    @property
    def stop_loss(self) -> float:
        return self.stop_loss_cents / 100.0

    def missing_live_credentials(self) -> list[str]:
        """What is missing to run LIVE on Polymarket US: the Ed25519
        keypair (Key ID + Secret Key) from the developer portal."""
        missing: list[str] = []
        if not self.us_api_key_id:
            missing.append("POLYMARKET_US_API_KEY_ID")
        if not self.us_secret_key:
            missing.append("POLYMARKET_US_ED25519_PRIVATE_KEY")
        return missing

    @classmethod
    def from_env(cls, env_path: str = ".env") -> "Config":
        _validate_env_keys(env_path)
        _load_dotenv(env_path)
        return cls(
            # Primary names per spec; generic aliases accepted for convenience.
            us_api_key_id=_get("POLYMARKET_US_API_KEY_ID") or _get("POLYMARKET_US_API_KEY"),
            us_secret_key=_get("POLYMARKET_US_ED25519_PRIVATE_KEY") or _get("POLYMARKET_US_API_SECRET"),
            us_api_base_url=_get("POLYMARKET_US_API_BASE_URL", "https://api.polymarket.us"),
            dry_run=_get_bool("DRY_RUN", True),
            dry_run_starting_balance_usdc=_get_float("DRY_RUN_STARTING_BALANCE_USDC", 1000.0),
            live_capital_cap_usdc=_get_float("LIVE_CAPITAL_CAP_USDC", 500.0),
            rr_override_enabled=_get_bool("RR_OVERRIDE_ENABLED", False),
            rr_override_threshold=_get_float("RR_OVERRIDE_THRESHOLD", 0.80),
            rr_override_cap_usdc=_get_float("RR_OVERRIDE_CAP_USDC", 1000.0),
            max_position_size_usdc=_get_float("MAX_POSITION_SIZE_USDC", 100.0),
            min_profit_margin_cents=_get_float("MIN_PROFIT_MARGIN_CENTS", 2.0),
            min_entry_fair_value=_get_float("MIN_ENTRY_FAIR_VALUE", 0.75),
            fair_calibration_lambda=_get_float("FAIR_CALIBRATION_LAMBDA", 0.88),
            calibration_pipeline_enabled=_get_bool("CALIBRATION_PIPELINE_ENABLED", False),
            calibration_artifact_path=_get("CALIBRATION_ARTIFACT_PATH", "calibration_artifact.json"),
            market_shrinkage_w=_get_float("MARKET_SHRINKAGE_W", -1.0),
            kelly_fraction_final=_get_float("KELLY_FRACTION_FINAL", 0.25),
            per_trade_bankroll_cap_pct=_get_float("PER_TRADE_BANKROLL_CAP_PCT", 0.10),
            calibration_min_edge_cents=_get_float("CALIBRATION_MIN_EDGE_CENTS", 2.0),
            calibration_smoothing_enabled=_get_bool("CALIBRATION_SMOOTHING_ENABLED", False),
            smoothing_window_evals=_get_int("SMOOTHING_WINDOW_EVALS", 9),
            smoothing_debounce_evals=_get_int("SMOOTHING_DEBOUNCE_EVALS", 3),
            max_slippage=_get_float("MAX_SLIPPAGE", 0.01),
            order_ttl_seconds=_get_float("ORDER_TTL_SECONDS", 5.0),
            no_trade_final_seconds=_get_float("NO_TRADE_FINAL_SECONDS", 60.0),
            force_close_seconds=_get_float("FORCE_CLOSE_SECONDS", 10.0),
            force_close_enabled=_get_bool("FORCE_CLOSE_ENABLED", True),
            stop_loss_cents=_get_float("STOP_LOSS_CENTS", 10.0),
            take_profit_min_return=_get_float("TAKE_PROFIT_MIN_RETURN", 0.25),
            thesis_break_fair=_get_float("THESIS_BREAK_FAIR", 0.50),
            thesis_break_fair_late=_get_float("THESIS_BREAK_FAIR_LATE", 0.35),
            late_window_seconds=_get_float("LATE_WINDOW_SECONDS", 90.0),
            exit_persistence_seconds=_get_float("EXIT_PERSISTENCE_SECONDS", 12.0),
            stop_fallback_seconds=_get_float("STOP_FALLBACK_SECONDS", 20.0),
            stop_fallback_depth_cents=_get_float("STOP_FALLBACK_DEPTH_CENTS", 10.0),
            full_value_capture_bid=_get_float("FULL_VALUE_CAPTURE_BID", 0.97),
            thesis_break_enabled=_get_bool("THESIS_BREAK_ENABLED", False),
            take_profit_enabled=_get_bool("TAKE_PROFIT_ENABLED", False),
            min_order_shares=_get_float("MIN_ORDER_SHARES", 5.0),
            kelly_multiplier=_get_float("KELLY_MULTIPLIER", 1.1),
            greed_margin_min_factor=_get_float("GREED_MARGIN_MIN_FACTOR", 0.6),
            greed_margin_max_factor=_get_float("GREED_MARGIN_MAX_FACTOR", 1.5),
            greed_edge_ref_cents=_get_float("GREED_EDGE_REF_CENTS", 6.0),
            greed_kelly_min=_get_float("GREED_KELLY_MIN", 1.0),
            greed_kelly_max=_get_float("GREED_KELLY_MAX", 1.3),
            greed_premium_cents=_get_float("GREED_PREMIUM_CENTS", 1.0),
            fee_taker_coeff=_get_float("FEE_TAKER_COEFF", 0.0),
            spot_feed=_get("SPOT_FEED", "coinbase").lower(),
            latency_stats_window=_get_int("LATENCY_STATS_WINDOW", 50),
            latency_ping_seconds=_get_float("LATENCY_PING_SECONDS", 30.0),
            latency_default_rtt_ms=_get_float("LATENCY_DEFAULT_RTT_MS", 20000.0),
            latency_gate_enabled=_get_bool("LIVE_LATENCY_GATE_ENABLED", True),
            latency_gate_margin_fraction=_get_float("LIVE_LATENCY_MARGIN_FRACTION", 1.0),
            venue_guard_epsilon_shares=_get_float("VENUE_GUARD_EPSILON_SHARES", 0.05),
            window_turnover_cap_usdc=_get_float("WINDOW_TURNOVER_CAP_USDC", 1000.0),
            reentry_cooldown_seconds=_get_float("REENTRY_COOLDOWN_SECONDS", 30.0),
            max_round_trips_per_window=_get_int("MAX_ROUND_TRIPS_PER_WINDOW", 3),
            late_entry_cutoff_seconds=_get_float("LATE_ENTRY_CUTOFF_SECONDS", 240.0),
            fuse_on_position_divergence=_get_bool("FUSE_ON_POSITION_DIVERGENCE", True),
            daily_loss_halt_usdc=_get_float("DAILY_LOSS_HALT_USDC", 40.0),
            reconcile_interval_seconds=_get_float("RECONCILE_INTERVAL_SECONDS", 30.0),
            cancel_verify_retries=_get_int("CANCEL_VERIFY_RETRIES", 3),
            cancel_verify_delay_seconds=_get_float("CANCEL_VERIFY_DELAY_SECONDS", 1.0),
            exit_ladder_marketable_seconds=_get_float("EXIT_LADDER_MARKETABLE_SECONDS", 120.0),
            exit_ladder_cross_ticks=_get_int("EXIT_LADDER_CROSS_TICKS", 1),
            exit_ladder_sweep_seconds=_get_float("EXIT_LADDER_SWEEP_SECONDS", 60.0),
            exit_ladder_sweep_ticks=_get_int("EXIT_LADDER_SWEEP_TICKS", 3),
            exit_unconfirmed_realert_seconds=_get_float("EXIT_UNCONFIRMED_REALERT_SECONDS", 30.0),
            live_budget_stop_enabled=_get_bool("LIVE_BUDGET_STOP_ENABLED", True),
            live_budget_stop_usdc=_get_float("LIVE_BUDGET_STOP_USDC", 1000.0),
            live_budget_anchor_ts=_get_float("LIVE_BUDGET_ANCHOR_TS", 1796699460.0),
            live_budget_anchor_balance_usdc=_get_float("LIVE_BUDGET_ANCHOR_BALANCE_USDC", 1219.84),
            budget_drift_threshold_usdc=_get_float("BUDGET_DRIFT_THRESHOLD_USDC", 25.0),
            budget_drift_check_seconds=_get_float("BUDGET_DRIFT_CHECK_SECONDS", 600.0),
            learning_venue_outcome_only=_get_bool("LEARNING_VENUE_OUTCOME_ONLY", True),
            self_audit_interval_seconds=_get_float("SELF_AUDIT_INTERVAL_SECONDS", 3600.0),
            self_audit_first_delay_seconds=_get_float("SELF_AUDIT_FIRST_DELAY_SECONDS", 600.0),
            self_audit_epsilon_usdc=_get_float("SELF_AUDIT_EPSILON_USDC", 0.50),
            us_fee_coefficient=_get_float("US_FEE_COEFFICIENT", 0.0695),
            fee_aware_margin_enabled=_get_bool("FEE_AWARE_MARGIN_ENABLED", True),
            slippage_buffer_cents=_get_float("SLIPPAGE_BUFFER_CENTS", 0.5),
            slippage_buffer_min_cents=_get_float("SLIPPAGE_BUFFER_MIN_CENTS", 0.25),
            slippage_buffer_max_cents=_get_float("SLIPPAGE_BUFFER_MAX_CENTS", 3.0),
            slippage_stats_window=_get_int("SLIPPAGE_STATS_WINDOW", 100),
            maker_first_enabled=_get_bool("MAKER_FIRST_ENABLED", True),
            depth_cap_enabled=_get_bool("DEPTH_CAP_ENABLED", True),
            depth_band_cents=_get_float("DEPTH_BAND_CENTS", 2.0),
            us_book_enabled=_get_bool("US_BOOK_ENABLED", True),
            us_book_poll_seconds=_get_float("US_BOOK_POLL_SECONDS", 1.0),
            us_book_stale_seconds=_get_float("US_BOOK_STALE_SECONDS", 12.0),
            recorder_enabled=_get_bool("RECORDER_ENABLED", True),
            recorder_dir=_get("RECORDER_DIR", "data"),
            recorder_queue_max=_get_int("RECORDER_QUEUE_MAX", 10000),
            recorder_flush_records=_get_int("RECORDER_FLUSH_RECORDS", 50),
            recorder_flush_interval_seconds=_get_float(
                "RECORDER_FLUSH_INTERVAL_SECONDS", 2.0),
            recorder_segment_max_bytes=_get_int(
                "RECORDER_SEGMENT_MAX_BYTES", 8 * 1024 * 1024),
            paper_fill_model=_get("PAPER_FILL_MODEL", "realistic").lower(),
            paper_fill_delay_ms=_get_float("PAPER_FILL_DELAY_MS", 1500.0),
            paper_queue_fraction=_get_float("PAPER_QUEUE_FRACTION", 0.5),
            entry_max_book_age_seconds=_get_float(
                "ENTRY_MAX_BOOK_AGE_SECONDS", 3.0),
            watchdog_enabled=_get_bool("WATCHDOG_ENABLED", True),
            watchdog_check_seconds=_get_float("WATCHDOG_CHECK_SECONDS", 15.0),
            watchdog_feed_warn_seconds=_get_float(
                "WATCHDOG_FEED_WARN_SECONDS", 60.0),
            watchdog_feed_stale_seconds=_get_float(
                "WATCHDOG_FEED_STALE_SECONDS", 120.0),
            watchdog_window_alert_seconds=_get_float(
                "WATCHDOG_WINDOW_ALERT_SECONDS", 960.0),
            watchdog_window_grace_seconds=_get_float(
                "WATCHDOG_WINDOW_GRACE_SECONDS", 900.0),
            watchdog_loop_warn_seconds=_get_float(
                "WATCHDOG_LOOP_WARN_SECONDS", 5.0),
            watchdog_loop_stale_seconds=_get_float(
                "WATCHDOG_LOOP_STALE_SECONDS", 30.0),
            watchdog_startup_grace_seconds=_get_float(
                "WATCHDOG_STARTUP_GRACE_SECONDS", 120.0),
            call_budget_enabled=_get_bool("CALL_BUDGET_ENABLED", True),
            call_budget_capacity=_get_float("CALL_BUDGET_CAPACITY", 20.0),
            call_budget_refill_per_sec=_get_float(
                "CALL_BUDGET_REFILL_PER_SEC", 5.0),
            call_budget_reserve_tokens=_get_float(
                "CALL_BUDGET_RESERVE_TOKENS", 4.0),
            crosscheck_enabled=_get_bool("CROSSCHECK_ENABLED", True),
            crosscheck_block_entries=_get_bool(
                "CROSSCHECK_BLOCK_ENTRIES", False),
            crosscheck_poll_seconds=_get_float("CROSSCHECK_POLL_SECONDS", 5.0),
            crosscheck_threshold_bps=_get_float(
                "CROSSCHECK_THRESHOLD_BPS", 25.0),
            crosscheck_sustain_seconds=_get_float(
                "CROSSCHECK_SUSTAIN_SECONDS", 10.0),
            clock_drift_threshold_seconds=_get_float(
                "CLOCK_DRIFT_THRESHOLD_SECONDS", 2.0),
            c1_mode=_get("C1_MODE", "off").lower(),
            c1_move_bps=_get_float("C1_MOVE_BPS", 15.0),
            c1_min_tau_seconds=_get_float("C1_MIN_TAU_SECONDS", 120.0),
            c1_max_tau_seconds=_get_float("C1_MAX_TAU_SECONDS", 780.0),
            c1_max_size_usdc=_get_float("C1_MAX_SIZE_USDC", 25.0),
            c1_max_hold_seconds=_get_float("C1_MAX_HOLD_SECONDS", 35.0),
            c1_spacing_seconds=_get_float("C1_SPACING_SECONDS", 180.0),
            vol_window_seconds=_get_int("VOL_WINDOW_SECONDS", 300),
            momentum_lookback_seconds=_get_int("MOMENTUM_LOOKBACK_SECONDS", 30),
            fallback_sigma_per_sec=_get_float("FALLBACK_SIGMA_PER_SEC", 0.00012),
            eval_interval_seconds=_get_float("EVAL_INTERVAL_SECONDS", 0.25),
            summary_log_seconds=_get_float("SUMMARY_LOG_SECONDS", 5.0),
            log_level=_get("LOG_LEVEL", "INFO").upper(),
        )
