"""
bot.py — Orchestration: discovery -> feeds -> fair value -> greed-scaled
signals -> adapter execution with TTL order management -> window roll.

Loop invariants enforced here (the "hard limits" the greed scaler can
never scale away):
  * no entries inside the final NO_TRADE_FINAL_SECONDS (strategy-side),
  * order TTL cancels via ORDER_TTL_SECONDS,
  * strategy only ever trades the current window's two legs,
  * stale data (spot > 3s old, book > 5s old) blocks NEW entries.

Live-mode execution invariants (2026-10-17 hardening; see gateway.py
and reports/forensics-2026-10-17.md for the failure that motivated
them): ALL live placement routes through the execution gateway —
entry lock (no new order while a prior order's fills are unconfirmed),
window capital envelope measured from the ADOPTED venue position
cost, and a single-position invariant (flips require a confirmed
flatten). The strategy's working position is ADOPTED from the venue
(portfolio.positions net + avgPx) at window setup, before every
entry, and at window close: the venue is the authority, state.json
is a cache. Entries additionally pass the latency-adjusted entry
gate (latency.py): the expected return is recomputed at the price
the order will plausibly get after the rolling p95 RTT delay and
adverse drift, and the RR override keys off that adjusted figure.
The gateway also enforces anti-churn limits (cumulative window
turnover cap, re-entry cooldown, max round trips — entries only)
and the ENTRY DISCIPLINE guards (gateway vii-ix: no same-leg
re-entry after a full-value capture exit or after a stop-loss /
thesis-break exit, and no new entries in the final
LATE_ENTRY_CUTOFF_SECONDS). The discipline guards are enforced in
dry-run too, through the gateway's check_* methods consulted in
_execute; their refusals are reported once per window as
gateway_block events plus entry_discipline_block learning records.

Live P/L accounting is VENUE-ANCHORED (see state.py): cum/day P/L
and the windows/wins counters are derived from per-market finals
booked from venue truth — at window close from the positions row
(realized + settlement adjustment on the residual), and at startup
from the venue's resolution activities for any market not yet
booked. Local fill math never feeds the live ledger; legacy
(pre-anchor) state figures are discarded, never restored.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from typing import Optional

import os

from book import BookCache, MarketBookFeed
from config import Config
from discovery import WINDOW_SECONDS, MarketDiscovery, MarketWindow
from execution import (DryRunAdapter, ExecutionAdapter, OrderResult,
                       us_market_slug)
from feed import SpotFeed
from gateway import ExecutionGateway, GatewayBlocked
from feedcheck import CrossCheck, CrossCheckFeed
from watchdog import LivenessWatchdog
from c1 import C1Trader
from greed import GreedScaler, GreedState
from latency import SlippageTracker, adjusted_entry, token_price_drift
from recorder import Recorder
from resolutions import ResolutionRecorder
from reporting import Reporter
from state import BotState
from strategy import Position, Signal, Strategy, compute_order_size
from tape import TapeRecorder
from usbook import USBookFeed
from budget import BudgetCounter
from exits import (ExitManager, _OpenOrderState, _classify_exit_reason)
from learning import LearningFinalizer
from reconcile import Reconciler

log = logging.getLogger("bot")


# Gateway block kinds produced by the entry-discipline invariants
# (gateway vii-ix). These are reported through Bot._emit_discipline_
# block (deduped per window + learning-visible), unlike the live
# invariant kinds, which are reported per refusal.
_DISCIPLINE_KINDS = ("late_window", "capture_reentry", "post_stop_reentry")


class Bot:
    def __init__(self, cfg: Config, adapter: Optional[ExecutionAdapter] = None,
                 reporter: Optional[Reporter] = None,
                 state_path: Optional[str] = None):
        # Extracted components (Release 1 monolith split):
        # the budget counter, reconciler, exit manager and
        # learning finalizer live in budget.py / reconcile.py /
        # exits.py / learning.py as host-delegating units (see
        # components.py); the same-named Bot methods below are
        # thin delegates, so every call site is unchanged.
        self._budget_counter = BudgetCounter(self)
        self._reconciler = Reconciler(self)
        self._exit_manager = ExitManager(self)
        self._learning_finalizer = LearningFinalizer(self)
        self.cfg = cfg
        self.discovery = MarketDiscovery()
        self.book_cache = BookCache()
        self.book_feed = MarketBookFeed(self.book_cache)
        self.spot_feed = SpotFeed(
            source=cfg.spot_feed,
            vol_window_seconds=cfg.vol_window_seconds,
            fallback_sigma_per_sec=cfg.fallback_sigma_per_sec,
        )
        self.scaler = GreedScaler(cfg)
        self.strategy = Strategy(cfg, self.scaler)
        # The US-venue book cache (strategy book source). Created
        # here — before the adapter — so the dry-run adapter can
        # fill SELLs against the same pricing book the strategy
        # priced from (Class 9 rewrite, 2026-10-27).
        self.us_book_cache: Optional[BookCache] = (
            BookCache() if cfg.us_book_enabled else None)
        self.adapter = adapter or DryRunAdapter(
            cfg, self.book_cache, pricing_cache=self.us_book_cache)
        self.reporter = reporter or Reporter()
        self.reporter.set_status(
            mode="dry_run" if cfg.dry_run else "live",
            adapter_status=("dry-run (simulated)" if isinstance(self.adapter, DryRunAdapter)
                            else "polymarket-us live adapter"),
            ledger_source=("simulated" if cfg.dry_run else "venue"),
        )
        # Phase 0 recorder (prompt 01): append-only capture of book
        # snapshots / spot ticks / window metadata / would-be orders
        # under data/YYYY-MM-DD/. Producers only do a non-blocking
        # queue put (drop-and-count on overflow) — see recorder.py.
        self.recorder = Recorder(
            root=cfg.recorder_dir, enabled=cfg.recorder_enabled,
            queue_max=cfg.recorder_queue_max,
            flush_records=cfg.recorder_flush_records,
            flush_interval=cfg.recorder_flush_interval_seconds,
            segment_max_bytes=cfg.recorder_segment_max_bytes)
        # Participant tape (assembly wiring): market-wide trade
        # prints for the current window's market via the US venue's
        # WebSocket TRADE channel -- see tape.py. Observational only:
        # the tape task starts in run(), is pointed at each window in
        # _setup_window, and stops in run()'s finally; the module
        # swallows transport errors and every hook is defensive, so a
        # tape failure can never reach trading.
        self.tape = TapeRecorder(
            cfg, root=cfg.recorder_dir, enabled=cfg.recorder_enabled)
        # Venue-final resolutions (assembly wiring): one
        # Gamma-sourced record per closed window under
        # data/<day>/resolutions.jsonl, so research labels are
        # venue-final by construction -- see resolutions.py. Driven
        # from _roll_window via _record_resolution_retries (Gamma
        # publication lags the close).
        self.resolutions = ResolutionRecorder(root=cfg.recorder_dir)
        self.spot_feed.tick_callback = (
            lambda source, ts, price: self.recorder.record_spot(
                source=source, price=price, ts=ts))
        self.spot_feed.status_callback = self._make_feed_status_cb("spot")
        self.book_feed.status_callback = self._make_feed_status_cb("book")
        self.window: Optional[MarketWindow] = None
        self._open_orders: dict[str, _OpenOrderState] = {}
        self._balance_cache: float = cfg.dry_run_starting_balance_usdc
        self._balance_ts: float = 0.0
        # Execution gateway: the single choke point for LIVE order
        # placement — entry lock, window capital envelope from
        # ADOPTED venue cost, single-position invariant — plus venue-
        # truth adoption (see gateway.py). It also holds the ENTRY
        # DISCIPLINE state (capture / post-stop re-entry guards and
        # the late-window entry cutoff, gateway invariants vii-ix),
        # which is enforced in BOTH modes: _execute consults the
        # discipline checks before simulated placement in dry-run.
        # Constructed unconditionally for that reason; placement
        # routing through it stays live-only (dry-run accounting is
        # simulated and self-consistent).
        self.gateway: ExecutionGateway = ExecutionGateway(cfg)
        # Phase 2 robustness (2026-12-08): dead-man's switch (item 6)
        # and spot cross-check / clock-drift monitor (item 9). Both
        # are detection-only by default — the watchdog never restarts
        # anything; the cross-check never feeds the model and blocks
        # entries only when CROSSCHECK_BLOCK_ENTRIES=true.
        self.watchdog: Optional[LivenessWatchdog] = (
            LivenessWatchdog(
                dry_run=cfg.dry_run,
                emit_fn=self.reporter.emit,
                set_status_fn=self.reporter.set_status,
                spot_age_fn=self.spot_feed.age_seconds,
                book_age_fn=self._watchdog_book_age,
                check_seconds=cfg.watchdog_check_seconds,
                feed_warn_seconds=cfg.watchdog_feed_warn_seconds,
                feed_stale_seconds=cfg.watchdog_feed_stale_seconds,
                window_alert_seconds=cfg.watchdog_window_alert_seconds,
                window_grace_seconds=cfg.watchdog_window_grace_seconds,
                loop_lag_warn_seconds=cfg.watchdog_loop_warn_seconds,
                loop_lag_stale_seconds=cfg.watchdog_loop_stale_seconds,
                startup_grace_seconds=cfg.watchdog_startup_grace_seconds)
            if cfg.watchdog_enabled else None)
        self.crosscheck: Optional[CrossCheck] = (
            CrossCheck(
                threshold_bps=cfg.crosscheck_threshold_bps,
                sustain_seconds=cfg.crosscheck_sustain_seconds,
                drift_threshold_seconds=cfg.clock_drift_threshold_seconds,
                emit_fn=self.reporter.emit)
            if cfg.crosscheck_enabled else None)
        self._crosscheck_feed: Optional[CrossCheckFeed] = None
        # C1 stale-quote module (c1.py): inert unless C1_MODE is
        # shadow/probe; ticked from _tick and fed book state by
        # the chained US snapshot callback (see run()).
        self.c1 = C1Trader(self)
        # Phase 2 (2026-10-20 friction program) state:
        #  * slippage telemetry feeding the fee-aware margin buffer;
        #  * blow-up fuses (entries halt date + reason, live only —
        #    paper logs would-be halts for measurement);
        #  * maker-first attempt tracking (one maker attempt per
        #    window+leg; later signals cross as taker) and fill stats;
        #  * the US-venue book cache/feed (strategy book source).
        self.slippage = SlippageTracker(cfg.slippage_stats_window)
        self._entries_halt_date: Optional[str] = None
        self._entries_halt_reason: Optional[str] = None
        self._paper_halt_logged_date: Optional[str] = None
        self._maker_attempted: set = set()
        self._maker_taker_counted: set = set()
        self._maker_stats = {"attempts": 0, "fills": 0, "taker_after": 0}
        self._cost_skip_key: str = ""
        self._started_ts = time.time()
        # (us_book_cache is created before the adapter, above, so the
        # dry-run adapter can fill SELLs from the pricing book.)
        self.us_book_feed: Optional[USBookFeed] = None
        self._book_source: Optional[str] = None
        self._books_meta: dict = {}
        self._entry_gate_skip_keys: set = set()
        self._us_book_degraded_key: str = ""
        # Dedup keys for discipline-block reporting: a discipline
        # refusal is deterministic for the rest of the window, so
        # each (slug, kind, token) is reported (event + learning
        # record) once per window, not once per 0.25 s tick.
        self._discipline_block_keys: set[str] = set()
        # US venue slug for the current window (differs from the Gamma
        # discovery slug) and order_id -> gateway lock key, so TTL /
        # window-roll cancel reads can release entry locks.
        self._venue_slug: Optional[str] = None
        self._gateway_keys: dict[str, str] = {}
        # Set when the venue positions read failed at window setup:
        # the window is blocked (fail closed) rather than traded on
        # unverifiable local state.
        self._venue_blocked: bool = False
        self._last_latency_shadow_key: str = ""
        self._last_confidence_skip_key: str = ""
        self._last_summary_ts: float = 0.0
        self._last_greed_logged: Optional[GreedState] = None
        self._last_skip_logged: str = ""
        self._tasks: list[asyncio.Task] = []
        # Reporting / P&L accounting (see reporting.py).
        self._window_pnl: float = 0.0
        self._cum_pnl: float = 0.0
        self._windows_traded: int = 0
        self._wins: int = 0
        self._traded_this_window: bool = False
        self._discovery_ok: Optional[bool] = None
        self._discovery_detail: str = "no active BTC 15m window from Gamma"
        self._day_date: str = time.strftime("%Y-%m-%d", time.gmtime())
        self._day_windows: int = 0
        self._day_wins: int = 0
        self._day_pnl: float = 0.0
        # Learning / post-mortem tracking (see reporting.learning).
        self._open_trade: Optional[dict] = None      # entry context, open position
        self._first_exit_signal: Optional[dict] = None
        self._pending_learning: list[dict] = []      # closed trades awaiting outcome
        # Venue-anchored ledger (live only; see state.py): per-market
        # finals booked from venue truth, the re-anchor marker, and —
        # captured at restore when the marker is missing — the legacy
        # figures being discarded (kept only for the ledger_reanchored
        # event payload, never traded on).
        self._booked_windows: dict[str, dict] = {}
        # Settlement provisionals (live only, H-20261123-2): windows
        # that closed with a residual before the venue's official
        # final was available. The spot-based estimate is reported
        # flagged provisional and is NEVER booked; the venue final
        # replaces it via _correct_provisional_finals (or the startup
        # reconcile) and a settlement_corrected event records it.
        self._provisional_windows: dict[str, dict] = {}
        self._ledger_anchor: Optional[dict] = None
        self._legacy_ledger: Optional[dict] = None
        # Dry-run settlement recovery (see recover_settlements):
        # windows booked at startup from the published resolution
        # after the bot missed their close while down. Persisted in
        # state so a recovered window is never booked twice.
        self._recovered_windows: dict[str, dict] = {}
        # Restart persistence (see state.py): restore accounting so a
        # restart resumes instead of resetting. A persisted open position
        # is reconciled against the live window in _setup_window.
        self._state_path = state_path or os.path.join(self.reporter.dir, "state.json")
        self._persisted_position: Optional[dict] = None
        # Phase 1 robustness (2026-12-08) state:
        #  * exit ladder: SELL placements per token that resolved
        #    WITHOUT closing the position (drives _apply_exit_ladder)
        #    and exits whose fills could not be confirmed by either
        #    channel (order read-back / venue position delta) —
        #    re-alerted until the position closes or settles.
        self._exit_attempts: dict[str, int] = {}
        self._exit_unconfirmed: dict[str, dict] = {}
        #  * continuous reconciliation (Fix 1) bookkeeping.
        self._reconcile_stats = {"checks": 0, "divergences": 0,
                                 "failures": 0, "last_ts": 0.0}
        self._reconcile_ok_windows: set = set()
        #  * idempotent placement: the placed-orders journal
        #    (client_id -> latest entry), persisted as append-only
        #    JSONL next to state.json; loaded below.
        self._order_journal: dict[str, dict] = {}
        #  * $1,000 training-budget stop: state file next to
        #    state.json; loaded below, after the venue-anchored
        #    ledger is restored (seeding reads _booked_windows).
        self._budget_state: Optional[dict] = None
        self._budget_triggered: bool = False
        #  * order-ID attribution (2026-12-08 fixpack): dedupe cache
        #    for the quarantine report (loaded lazily from the file),
        #    and the budget-drift alarm's last-check timestamp.
        self._quarantine_seen: Optional[set] = None
        self._last_drift_check_ts: float = 0.0
        self._restore_state()
        self._load_order_journal()
        self._load_budget_state()

    # ------------------------------------------------------- state persistence
    def _restore_state(self) -> None:
        state = BotState.load(self._state_path)
        if state is None:
            return
        self._booked_windows = dict(state.booked_windows or {})
        self._provisional_windows = dict(state.provisional_windows or {})
        self._recovered_windows = dict(state.recovered_windows or {})
        self._ledger_anchor = state.ledger_anchor
        self._pending_learning = list(state.pending_learning or [])
        if self.cfg.dry_run:
            # Dry-run accounting is simulated and self-consistent:
            # restore the local figures as before.
            self._cum_pnl = state.cum_pnl
            self._windows_traded = state.windows_traded
            self._wins = state.wins
            if state.day_date == self._day_date:
                # Same UTC day: the day's accounting continues.
                self._day_pnl = state.day_pnl
                self._day_windows = state.day_windows
                self._day_wins = state.day_wins
        elif self._ledger_anchor:
            # Venue-anchored ledger: cum/day are DERIVED from the
            # booked venue finals, never from the stored aggregates
            # (which are kept in the file only as a cache of them).
            self._sync_ledger_from_booked()
        else:
            # Legacy live state (no anchor marker): the stored
            # cum/day figures came from local fill math and are
            # CORRUPT (see state.py) — discard them, never restore.
            # They are kept only as the `old` payload of the
            # ledger_reanchored event reconcile_ledger() will emit.
            self._legacy_ledger = {
                "cum_pnl": state.cum_pnl,
                "day_pnl": (state.day_pnl
                            if state.day_date == self._day_date else 0.0),
                "windows_traded": state.windows_traded,
                "wins": state.wins,
            }
            self._sync_ledger_from_booked()
            log.error("Legacy live ledger in %s has no anchor marker; "
                      "DISCARDING stored cum_pnl=$%.2f day_pnl=$%.2f "
                      "(local fill math, untrusted). Ledger continues "
                      "from %d booked venue final(s); reconcile books "
                      "the rest at startup.",
                      self._state_path, state.cum_pnl, state.day_pnl,
                      len(self._booked_windows))
        # Dry-run cash lives in the adapter; restore it so the simulated
        # bankroll also survives restarts. (Live: venue balance rules.)
        if isinstance(self.adapter, DryRunAdapter) and state.cash is not None:
            self.adapter.cash = state.cash
            self._balance_cache = state.cash
        self._persisted_position = state.open_position
        log.info("State restored from %s: cum_pnl=$%.2f windows=%d wins=%d "
                 "day_pnl=$%.2f persisted_position=%s",
                 self._state_path, self._cum_pnl, self._windows_traded,
                 self._wins, self._day_pnl,
                 "yes" if self._persisted_position else "no")
        self.reporter.set_status(
            cumulative_pnl_usdc=round(self._cum_pnl, 4),
            windows_traded=self._windows_traded, wins=self._wins)

    # ------------------------------------------------------------ fuses
    def _halt_entries(self, reason: str) -> None:
        """Engage the entries halt for the rest of the UTC day
        (blow-up fuses, Phase 2). Exits and settlement handling are
        NEVER halted — only new entries. Idempotent per day."""
        if self._entries_halt_date == self._day_date:
            return
        self._entries_halt_date = self._day_date
        self._entries_halt_reason = reason
        log.error("FUSE: ENTRIES HALTED for %s — %s (exits and "
                  "settlement handling continue)", self._day_date,
                  reason)
        self.reporter.error(
            source="fuse",
            message=f"entries halted for {self._day_date}: {reason}")
        self.reporter.emit("fuse_halt", date=self._day_date,
                           reason=reason,
                           mode=("dry_run" if self.cfg.dry_run
                                 else "live"))
        self.reporter.set_status(entries_halted=True,
                                 halt_reason=reason)

    def _entries_halted(self) -> bool:
        return (self._entries_halt_date is not None
                and self._entries_halt_date == self._day_date)

    def _save_state(self) -> None:
        open_position = None
        pos = self.strategy.position
        if pos is not None and self.window is not None:
            open_position = {
                "token_id": pos.token_id, "label": pos.label,
                "shares": pos.shares, "entry_price": pos.entry_price,
                "entry_spot": pos.entry_spot, "opened_ts": pos.opened_ts,
                "window_slug": self.window.slug,
                "strike": self.window.strike,
                "window_end_ts": self.window.window_end_ts,
                "entry_context": self._open_trade,
            }
        elif self._persisted_position is not None and self.window is None:
            open_position = self._persisted_position  # not yet reconciled
        cash = (self.adapter.cash if isinstance(self.adapter, DryRunAdapter)
                else None)
        BotState(
            cash=cash, cum_pnl=self._cum_pnl,
            windows_traded=self._windows_traded, wins=self._wins,
            day_date=self._day_date, day_pnl=self._day_pnl,
            day_windows=self._day_windows, day_wins=self._day_wins,
            open_position=open_position,
            pending_learning=self._pending_learning,
            booked_windows=self._booked_windows,
            provisional_windows=self._provisional_windows,
            recovered_windows=self._recovered_windows,
            ledger_anchor=self._ledger_anchor,
        ).save(self._state_path)

    # ------------------------------------------------- venue-anchored ledger
    def _sync_ledger_from_booked(self) -> None:
        """Derive the live ledger aggregates from the booked venue
        finals. cum/windows/wins span every booked market; the day
        figures span booked markets whose (slug) date is today UTC.
        Called after every booking and at restore; in live mode this
        is the ONLY writer of _cum_pnl/_day_pnl besides zero-init."""
        entries = list(self._booked_windows.values())
        self._cum_pnl = round(
            sum(float(e.get("pnl") or 0.0) for e in entries), 4)
        self._windows_traded = len(entries)
        self._wins = sum(1 for e in entries
                         if float(e.get("pnl") or 0.0) > 0)
        todays = [e for e in entries if e.get("date") == self._day_date]
        self._day_pnl = round(
            sum(float(e.get("pnl") or 0.0) for e in todays), 4)
        self._day_windows = len(todays)
        self._day_wins = sum(1 for e in todays
                             if float(e.get("pnl") or 0.0) > 0)
        self.reporter.set_status(
            cumulative_pnl_usdc=round(self._cum_pnl, 4),
            windows_traded=self._windows_traded, wins=self._wins)
        # BLOW-UP FUSE (b) — daily-loss halt (Phase 2, 2026-10-20):
        # live entries stop for the day when the venue-anchored day
        # P/L reaches -DAILY_LOSS_HALT_USDC. Checked here because
        # this is the ONLY writer of the live day figure: every
        # booking (window close, startup reconcile, correction)
        # flows through it, so the halt engages at the first booking
        # that crosses the line — including a restart whose restore
        # re-derives an already-breached day.
        if (not self.cfg.dry_run and self.cfg.daily_loss_halt_usdc > 0
                and self._day_pnl <= -self.cfg.daily_loss_halt_usdc):
            self._halt_entries(
                f"daily loss halt: venue-anchored day P/L "
                f"{self._day_pnl:+.2f} <= "
                f"-{self.cfg.daily_loss_halt_usdc:.2f}")

    @staticmethod
    def _slug_date(venue_slug: Optional[str]) -> Optional[str]:
        """The UTC date (YYYY-MM-DD) embedded in a US market slug
        (cpc-btc-updown-15m-2026-10-17-2045z), or None."""
        if not venue_slug:
            return None
        parts = venue_slug.split("-")
        # [..., '2026', '10', '17', '2045z'] after the series prefix.
        for i in range(len(parts) - 3):
            if (len(parts[i]) == 4 and parts[i].isdigit()
                    and len(parts[i + 1]) == 2 and parts[i + 1].isdigit()
                    and len(parts[i + 2]) == 2 and parts[i + 2].isdigit()):
                return f"{parts[i]}-{parts[i + 1]}-{parts[i + 2]}"
        return None

    def _book_window(self, venue_slug: str, pnl: float, *, source: str,
                     date: Optional[str] = None) -> bool:
        return self._reconciler._book_window(venue_slug, pnl, source=source, date=date)


    @property
    def _budget_path(self) -> str:
        return self._budget_counter._budget_path

    @staticmethod
    def _venue_slug_start_ts(slug: Optional[str]) -> Optional[float]:
        return BudgetCounter._venue_slug_start_ts(slug)

    def _budget_anchor_window_start(self) -> float:
        return self._budget_counter._budget_anchor_window_start()

    def _load_budget_state(self) -> None:
        return self._budget_counter._load_budget_state()

    def _save_budget_state(self) -> None:
        return self._budget_counter._save_budget_state()

    def _budget_cumulative(self) -> float:
        return self._budget_counter._budget_cumulative()

    def _publish_budget_status(self) -> None:
        return self._budget_counter._publish_budget_status()

    def _budget_on_booking(self, venue_slug: str, pnl: float) -> None:
        return self._budget_counter._budget_on_booking(venue_slug, pnl)

    def _budget_stopped(self) -> bool:
        return self._budget_counter._budget_stopped()

    # --------------------------------------- placed-orders journal
    # Idempotent placement (2026-12-08): every live placement is
    # journaled under a deterministic client id —
    # "<venue_slug>:<leg>:<side>:<seq>", seq = the number of prior
    # intents for that (window, leg, side) — in an append-only JSONL
    # next to state.json (flush + fsync per append). A placement
    # whose (window, leg, side) still has a WORKING journal entry
    # never places a second economic order: the venue's open orders
    # are checked for the equivalent order and it is ADOPTED through
    # the gateway's register_result funnel; if the equivalent order
    # cannot be proven gone, placement is refused (fail-closed) and
    # reconciliation owns the outcome. Retries of an intent —
    # including across a bot restart — resume the SAME client id.
    _JOURNAL_WORKING = ("placed", "partial", "unverifiable")

    @property
    def _journal_path(self) -> str:
        return os.path.join(self.reporter.dir, "order_journal.jsonl")

    def _load_order_journal(self) -> None:
        self._order_journal = {}
        if not os.path.exists(self._journal_path):
            return
        try:
            with open(self._journal_path, encoding="utf-8") as fh:
                for line in fh:
                    try:
                        entry = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    cid = entry.get("client_id")
                    if cid:
                        self._order_journal[cid] = entry
        except OSError as exc:
            log.error("Order journal unreadable (%s): %s — starting "
                      "empty (placement idempotency degraded to "
                      "in-process guards)", self._journal_path, exc)
            self._order_journal = {}
        if self._order_journal:
            log.info("Order journal: %d intent(s) restored from %s",
                     len(self._order_journal), self._journal_path)

    def _journal_append(self, entry: dict) -> None:
        entry = dict(entry)
        entry["updated_ts"] = time.time()
        cid = entry.get("client_id")
        if cid:
            self._order_journal[cid] = entry
        try:
            with open(self._journal_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        except OSError as exc:
            log.error("Order journal: could not append %s: %s",
                      self._journal_path, exc)

    def _journal_latest(self, venue_slug: str, label: str,
                        side: str) -> Optional[dict]:
        latest: Optional[dict] = None
        for entry in self._order_journal.values():
            if (entry.get("venue_slug") == venue_slug
                    and entry.get("leg") == label
                    and entry.get("side") == side):
                if latest is None or int(entry.get("seq") or 0) \
                        >= int(latest.get("seq") or 0):
                    latest = entry
        return latest

    def _journal_client_id(self, venue_slug: str, signal: Signal) -> str:
        seq = sum(1 for e in self._order_journal.values()
                  if e.get("venue_slug") == venue_slug
                  and e.get("leg") == signal.label
                  and e.get("side") == signal.kind)
        return f"{venue_slug}:{signal.label}:{signal.kind}:{seq}"

    def _journal_record_placement(self, client_id: str,
                                  venue_slug: str, signal: Signal,
                                  result: OrderResult) -> None:
        status = {"open": "placed", "partial": "partial",
                  "filled": "filled", "cancelled": "cancelled",
                  "rejected": "rejected"}.get(result.status,
                                               "placed")
        self._journal_append({
            "client_id": client_id,
            "seq": int(client_id.rsplit(":", 1)[-1]),
            "venue_slug": venue_slug,
            "gamma_slug": self.window.slug if self.window else None,
            "leg": signal.label, "side": signal.kind,
            "token_id": signal.token_id,
            "limit_price": signal.limit_price,
            "shares": signal.shares,
            "order_id": result.order_id or "",
            "status": status,
            "confirmed": bool(result.confirmed),
            "ts": time.time(),
        })

    def _journal_resolve(self, order_id: str,
                         final: Optional[OrderResult]) -> None:
        """Fold an order's resolution (TTL / window-roll cancel read,
        or the roll itself when final is None) into the journal: the
        intent's entry stops being WORKING, so the next placement for
        its (window, leg, side) is a NEW intent with the next seq."""
        if not order_id:
            return
        for entry in list(self._order_journal.values()):
            if entry.get("order_id") != order_id:
                continue
            if final is None:
                status = "window_roll_resolved"
            elif not final.confirmed:
                status = "unverifiable"
            elif final.filled_shares > 0:
                status = "filled"
            elif final.status == "rejected":
                status = "rejected"
            else:
                status = "cancelled"
            if entry.get("status") != status:
                updated = dict(entry)
                updated["status"] = status
                self._journal_append(updated)
            return

    async def reconcile_ledger(self) -> None:
        return await self._reconciler.reconcile_ledger()

    def _book_window_close(self, venue: Optional[dict],
                           outcome: Optional[str]) -> Optional[float]:
        return self._reconciler._book_window_close(venue, outcome)

    async def _venue_outcome(self) -> Optional[str]:
        return await self._reconciler._venue_outcome()

    async def _correct_provisional_finals(self) -> None:
        return await self._reconciler._correct_provisional_finals()

    def reconcile_persisted_position(self) -> None:
        return self._reconciler.reconcile_persisted_position()

    @staticmethod
    def _gamma_epoch(slug: Optional[str]) -> Optional[int]:
        return Reconciler._gamma_epoch(slug)

    def _scan_report_streams(self) -> tuple[set, dict]:
        return self._reconciler._scan_report_streams()

    def _traded_venue_slugs(self) -> set:
        return self._reconciler._traded_venue_slugs()


    def _bot_order_ids(self) -> set:
        return self._reconciler._bot_order_ids()

    def _attribute_market(self, slug: str, detail_entry: Optional[dict],
                          traded_slugs: set) -> dict:
        return self._reconciler._attribute_market(slug, detail_entry, traded_slugs)

    @property
    def _quarantine_path(self) -> str:
        return self._reconciler._quarantine_path

    def _quarantine_activity(self, slug: str, amount: float, *,
                             reason: str) -> None:
        return self._reconciler._quarantine_activity(slug, amount, reason=reason)

    def _quarantined_total_since(self, since_ts: float) -> float:
        return self._reconciler._quarantined_total_since(since_ts)

    async def _fetch_order_detail(self):
        return await self._reconciler._fetch_order_detail()

    def _finals_attribution(self, slug: str, final: float,
                            detail_entry: Optional[dict],
                            traded_slugs: set) -> Optional[float]:
        return self._reconciler._finals_attribution(slug, final, detail_entry, traded_slugs)

    async def recover_settlements(self) -> None:
        return await self._reconciler.recover_settlements()

    def _discard_remnants(self, slug: str, remnant: dict) -> None:
        return self._reconciler._discard_remnants(slug, remnant)

    async def _book_recovered_window(self, slug: str, outcome: str,
                                     remnant: dict) -> Optional[float]:
        return await self._reconciler._book_recovered_window(slug, outcome, remnant)

    # ------------------------------------------------------------- live cap
    def _committed_capital(self) -> float:
        """Capital currently committed: open position cost basis plus
        cash reserved by resting BUY orders."""
        committed = 0.0
        pos = self.strategy.position
        if pos is not None:
            committed += pos.shares * pos.entry_price
        for state in self._open_orders.values():
            sig = state.signal
            if sig.kind == "BUY":
                unfilled = sig.shares - state.applied_filled
                if unfilled > 0:
                    committed += unfilled * sig.limit_price
        return committed

    def _effective_balance(self, real_balance: float) -> float:
        """The bankroll sizing may use. LIVE mode: hard-capped at
        LIVE_CAPITAL_CAP_USDC total committed — effective balance is
        min(real balance, cap − already committed), floored at 0.
        Dry-run: uncapped (simulation)."""
        if self.cfg.dry_run:
            return real_balance
        headroom = self.cfg.live_capital_cap_usdc - self._committed_capital()
        return max(0.0, min(real_balance, headroom))

    def _watchdog_book_age(self) -> float:
        """Freshest book-update age across the global book cache and
        the US book poller (the watchdog's book_feed signal). Books
        are per-token; the current window's tokens are the ones that
        matter. No window / no books yet -> inf (the startup grace
        covers the wait for the first window)."""
        ages: list[float] = []
        if self.window is not None:
            for token in (self.window.up_token_id,
                          self.window.down_token_id):
                book = self.book_cache.get(token)
                if book is not None:
                    ages.append(book.age_seconds())
                if self.us_book_cache is not None:
                    us_book = self.us_book_cache.get(token)
                    if us_book is not None:
                        ages.append(us_book.age_seconds())
        if self.us_book_feed is not None and self.us_book_feed.last_ok_ts:
            ages.append(time.time() - self.us_book_feed.last_ok_ts)
        return min(ages) if ages else float("inf")

    def _make_feed_status_cb(self, feed_name: str):
        """Feed status callback that only reports TRANSITIONS (the feeds
        call it on connect / fallback-engage / fallback-end)."""
        seen: dict[str, Optional[str]] = {feed_name: None}

        def cb(state: str, detail: str = "") -> None:
            if seen[feed_name] != state:
                seen[feed_name] = state
                self.reporter.feed_status(feed=feed_name, state=state, detail=detail)

        return cb

    # ------------------------------------------------------------------ utils
    async def _balance(self) -> float:
        """Effective bankroll for sizing: the adapter's available balance
        passed through the LIVE hard cap (see _effective_balance)."""
        now = time.time()
        if now - self._balance_ts > 10 or isinstance(self.adapter, DryRunAdapter):
            try:
                self._balance_cache = await self.adapter.get_available_balance()
                self._balance_ts = now
            except Exception as exc:
                log.warning("Balance lookup failed (%s); using cached %.2f",
                            exc, self._balance_cache)
        return self._effective_balance(self._balance_cache)

    def _fill_basis(self) -> str:
        """The fill_basis stamped on every entry/exit post-mortem
        (prompt 01): the dry-run adapter's fill model ("realistic" /
        "legacy"), or "live" for real venue fills. edge_report.py
        --fill-basis separates the eras by this string."""
        if not self.cfg.dry_run:
            return "live"
        return getattr(self.adapter, "fill_basis", None) \
            or self.cfg.paper_fill_model

    def _note_entry_fill(self, sig: Signal, delta: float, avg_price: float,
                         spot: float) -> None:
        """Create (or accumulate into) the open-trade record that the
        window-close post-mortem is built from, and emit the entry
        event. Called on EVERY confirmed buy fill via _apply_fill_delta
        — crucially including fills that only surface through the TTL
        cancel read.

        Why this lives here and not in _execute: on Polymarket US the
        common live path is place -> read-back pending/failed ->
        OrderResult(filled=0) -> the fill lands at the TTL cancel.
        _execute only sees the place-time result, so when the record
        was created there, deferred-fill trades (the live norm) got NO
        entry context, NO entry event, and — because both the exit
        close and the settlement path key off _open_trade — NO
        post-mortem at all (audit 2026-10-17: 2 trade_postmortem
        records vs 44 venue_divergence notes in learning.jsonl, only
        1 with populated counterfactuals). Creating the record at
        fill-application time covers both fill paths with one code
        path; repeat deltas for the same window (partial fills, add-on
        buys) accumulate shares and VWAP into the same record, keeping
        the ORIGINAL entry context for calibration."""
        if self.window is None or delta <= 0:
            return
        if (self._open_trade is not None
                and self._open_trade.get("window_slug") == self.window.slug):
            entry = self._open_trade["entry"]
            total = entry["shares"] + delta
            entry["price"] = (entry["price"] * entry["shares"]
                              + avg_price * delta) / total
            entry["shares"] = total
            return
        g = sig.greed
        self._open_trade = {
            "window_slug": self.window.slug,
            "leg": sig.label,
            "entry": {
                "ts": time.time(),
                "price": avg_price,
                "shares": delta,
                "ask_at_signal": sig.ask_price,
                "slippage_vs_ask": (
                    round(avg_price - sig.ask_price, 4)
                    if sig.ask_price is not None else None),
                "limit_price": sig.limit_price,
                "fair_value": sig.fair,
                "fair_value_raw": sig.fair_raw,
                # Calibration pipeline (2026-11-17): raw vs calibrated
                # vs final probability on EVERY entry signal, so the
                # pipeline's effect is tracked per trade. None when
                # the pipeline is off.
                "fair_value_calibrated": sig.fair_calibrated,
                "fair_value_final": sig.fair_final,
                "shrinkage_w": sig.shrinkage_w,
                "prob_band": sig.prob_band,
                "edge_cents": sig.edge_cents,
                "kelly": ({
                    "raw_fraction": sig.size.raw_kelly,
                    "multiplier": sig.size.kelly_multiplier,
                    "adjusted_fraction": sig.size.adjusted_kelly,
                } if sig.size else None),
                "greed": ({
                    "margin_factor": g.margin_factor,
                    "effective_margin_cents": g.effective_margin_cents,
                    "kelly_multiplier": g.kelly_multiplier,
                    "tp_premium_cents": g.premium_cents,
                    "edge_cents": g.edge_cents,
                    "tau_fraction": g.tau_fraction,
                    "momentum": g.momentum,
                    "vol_ratio": g.vol_ratio,
                } if g is not None else None),
                "spot": spot,
                "strike": self.window.strike,
                "fill_basis": self._fill_basis(),
                "tau_seconds": self.window.seconds_remaining(),
                "reason": sig.reason,
                "rr_override": sig.rr_override,
                # Phase 2 audit fields: the fee-aware cost breakdown
                # that gated the entry, how it was executed
                # (maker/taker), and any depth-cap resizing.
                "cost_breakdown": sig.cost_breakdown,
                "execution_style": sig.execution_style,
                "depth_cap": sig.depth_cap,
            },
        }
        self._first_exit_signal = None
        self._traded_this_window = True
        self.reporter.entry(
            slug=self.window.slug, leg=sig.label, price=avg_price,
            shares=delta, fair_value=sig.fair, fair_value_raw=sig.fair_raw,
            edge_cents=sig.edge_cents,
            kelly_fraction=(sig.size.raw_kelly if sig.size else None),
            kelly_multiplier=(sig.size.kelly_multiplier if sig.size else None),
            greed=({
                "margin_factor": g.margin_factor,
                "effective_margin_cents": g.effective_margin_cents,
                "kelly_multiplier": g.kelly_multiplier,
                "tp_premium_cents": g.premium_cents,
            } if g is not None else None),
            rr_override=sig.rr_override,
        )

    def _note_fill_telemetry(self, state: _OpenOrderState,
                             avg_price: float) -> None:
        """Phase 2 telemetry, recorded on an order's FIRST fill
        application (place-time, TTL-cancel, and window-roll paths
        all funnel here exactly once per order):
          * order-to-fill latency -> the adapter's LatencyTracker
            under "order_fill" (the entry gate's delay estimate
            takes the max of create-RTT p95 and this, once sampled);
          * adverse slippage vs the signal's reference price ->
            the SlippageTracker feeding the fee-aware margin buffer;
          * maker fill accounting for the maker-first fill rate."""
        sig = state.signal
        tracker = getattr(self.adapter, "latency", None)
        if tracker is not None:
            tracker.record("order_fill",
                           max(0.0, time.time() - state.placed_ts))
        if sig.kind == "BUY":
            if sig.ask_price is not None:
                self.slippage.record(
                    "entry", (avg_price - sig.ask_price) * 100.0)
            if sig.execution_style == "maker" and not state.maker_counted:
                state.maker_counted = True
                self._maker_stats["fills"] += 1
        elif sig.exit_bid_price is not None:
            self.slippage.record(
                "exit", (sig.exit_bid_price - avg_price) * 100.0)

    async def _apply_fill_delta(self, state: _OpenOrderState, total_filled: float,
                                  avg_price: float, spot: float) -> None:
        delta = total_filled - state.applied_filled
        if delta <= 1e-9:
            return
        first_fill = state.applied_filled <= 1e-9
        state.applied_filled = total_filled
        if first_fill:
            self._note_fill_telemetry(state, avg_price)
        sig = state.signal
        if sig.kind == "BUY":
            self.strategy.apply_buy_fill(sig.token_id, sig.label, delta,
                                         avg_price, spot, time.time())
            log.info("FILL buy %s +%.2f sh @ %.3f (position: %s)",
                     sig.label, delta, avg_price,
                     f"{self.strategy.position.shares:.2f} sh @ {self.strategy.position.entry_price:.3f}"
                     if self.strategy.position else "none")
            # Post-mortem entry context + entry event (see helper —
            # this is the ONLY creation point, so fills surfacing via
            # the TTL cancel read are covered exactly like place-time
            # fills).
            self._note_entry_fill(sig, delta, avg_price, spot)
        else:
            pos = self.strategy.position
            pnl_delta = delta * (avg_price - pos.entry_price) if pos else 0.0
            self._window_pnl += pnl_delta
            if self.cfg.dry_run:
                # Live mode: local fill math NEVER feeds the ledger —
                # cum/day come from venue finals booked at window
                # close / startup reconcile (see _book_window_close).
                self._cum_pnl += pnl_delta
            closed = self.strategy.apply_sell_fill(delta)
            log.info("FILL sell %s -%.2f sh @ %.3f (position %s)",
                     sig.label, delta, avg_price, "CLOSED" if closed else "reduced")
            # Entry discipline registration (gateway vii/viii): a
            # full-value capture exit closes its leg to re-entry for
            # the rest of the window, and so does a stop_loss /
            # thesis_break exit. This is the single fill-application
            # point — place-time fills, TTL cancel-read fills, and
            # window-roll cancel reads all pass through here, in live
            # (venue-adopted) and dry-run modes alike — so every exit
            # registers exactly here. The notes are idempotent, so
            # split fills of one exit order are harmless. Ordinary
            # take-profits register nothing (their re-entry stays
            # governed by the anti-churn cooldown/round-trip rules).
            _note_slug = self.window.slug if self.window else None
            if sig.exit_is_capture:
                self.gateway.note_capture_exit(_note_slug, sig.token_id)
            if sig.exit_rule in ("stop_loss", "thesis_break"):
                self.gateway.note_stop_exit(_note_slug, sig.token_id)
            if self.window is not None:
                self.reporter.exit(
                    slug=self.window.slug, leg=sig.label,
                    reason=_classify_exit_reason(sig.reason),
                    price=avg_price, shares=delta, pnl=pnl_delta,
                    return_at_exit=sig.exit_return,
                    remaining_edge_cents=sig.exit_remaining_edge_cents,
                    exit_rule=sig.exit_rule,
                    fair_at_exit=sig.fair,
                    persistence_seconds=sig.exit_persistence_seconds,
                    threshold_used=sig.exit_threshold,
                    bid_at_exit=sig.exit_bid_price,
                    entry_price=pos.entry_price if pos else None)
            if closed and self._open_trade is not None:
                # Stash the closed trade; its learning record is written
                # at window close, when the outcome (and therefore the
                # counterfactuals) is known.
                trade = dict(self._open_trade)
                entry_price = (trade.get("entry") or {}).get("price") or 0.0
                entry_shares = (trade.get("entry") or {}).get("shares") or 0.0
                trade["exit"] = {
                    "ts": time.time(),
                    "reason": _classify_exit_reason(sig.reason),
                    "reason_detail": sig.reason,
                    "price": avg_price,
                    "fill_basis": self._fill_basis(),
                    "realized_pnl_usdc": round(
                        entry_shares * (avg_price - entry_price), 4),
                    # take_profit_early audit figures (None otherwise):
                    # the return banked and the remaining edge that
                    # said "no strong reason to hold".
                    "return_at_exit": sig.exit_return,
                    "remaining_edge_cents": sig.exit_remaining_edge_cents,
                    # Exit-redesign audit (meta-cognition): which rule
                    # fired and the inputs it fired on — fair at exit,
                    # persistence accumulated, threshold used, and the
                    # bid vs the position's entry price.
                    "exit_rule": sig.exit_rule,
                    "exit_is_capture": sig.exit_is_capture,
                    "fair_at_exit": sig.fair,
                    "persistence_seconds": sig.exit_persistence_seconds,
                    "threshold_used": sig.exit_threshold,
                    "bid_at_exit": sig.exit_bid_price,
                    "entry_price": entry_price,
                }
                trade["first_exit_signal"] = self._first_exit_signal
                self._pending_learning.append(trade)
                self._open_trade = None
                self._first_exit_signal = None
        self._save_state()

    def _venue_correct_cancel(self, order_id: str,
                              state: _OpenOrderState,
                              final: OrderResult,
                              venue: dict) -> Optional[OrderResult]:
        return self._exit_manager._venue_correct_cancel(order_id, state, final, venue)

    async def _cancel_and_verify(self, order_id: str,
                                 state: Optional[_OpenOrderState],
                                 *, context: str) -> tuple[OrderResult, bool]:
        return await self._exit_manager._cancel_and_verify(order_id, state, context=context)

    def _emit_exit_unconfirmed(self, token_id: str, info: dict,
                               *, context: str) -> None:
        return self._exit_manager._emit_exit_unconfirmed(token_id, info, context=context)

    def _note_exit_progress(self, state: _OpenOrderState) -> None:
        return self._exit_manager._note_exit_progress(state)

    def _apply_exit_ladder(self, signal: Signal) -> None:
        return self._exit_manager._apply_exit_ladder(signal)

    async def _freeze_unverifiable_order(self, order_id: str,
                                         state: _OpenOrderState,
                                         final: OrderResult, *,
                                         context: str) -> None:
        return await self._exit_manager._freeze_unverifiable_order(order_id, state, final, context=context)

    async def _ttl_cancel(self, order_id: str, spot_getter) -> None:
        return await self._exit_manager._ttl_cancel(order_id, spot_getter)

    def _rr_override_check(self, signal: Signal) -> dict:
        """Risk-reward override (definition CONFIRMED by the operator,
        2026-10-17): expected return of the contemplated entry is

            ER = (fair_value - ask) / ask

        with fair_value from the strategy model and ask the actual
        entry price available. When ER > RR_OVERRIDE_THRESHOLD (0.80),
        the effective bankroll cap for THAT entry rises from
        LIVE_CAPITAL_CAP_USDC ($500) to min(account balance,
        RR_OVERRIDE_CAP_USDC) ($1,000). The per-position cap
        (MAX_POSITION_SIZE_USDC=$100) is NOT lifted. Every evaluation —
        fired or not — is logged here and recorded on the entry event.
        """
        ask = signal.ask_price if signal.ask_price is not None else signal.limit_price
        fair = signal.fair
        raw_er = (fair - ask) / ask if ask > 0 else 0.0
        # The override keys off the LATENCY-ADJUSTED expected return
        # when an assessment is attached (see _latency_assessment):
        # the entry the bot will actually get after network delay and
        # adverse drift, not the theoretical one. This only makes the
        # override stricter (adjusted ER <= raw ER always).
        if signal.latency is not None:
            expected_return = float(signal.latency["adjusted_er"])
            er_basis = "latency_adjusted"
        else:
            expected_return = raw_er
            er_basis = "raw"
        fired = expected_return > self.cfg.rr_override_threshold
        applied = bool(self.cfg.rr_override_enabled and fired
                       and not self.cfg.dry_run)
        cap_if_fired = min(self._balance_cache, self.cfg.rr_override_cap_usdc)
        check = {
            "expected_return": round(expected_return, 4),
            "expected_return_raw": round(raw_er, 4),
            "er_basis": er_basis,
            "threshold": self.cfg.rr_override_threshold,
            "ask": ask, "fair_value": fair,
            "fired": fired,
            "enabled": self.cfg.rr_override_enabled,
            "applied": applied,
            "cap_usdc": (cap_if_fired if applied
                         else self.cfg.live_capital_cap_usdc),
        }
        log.info("RR-OVERRIDE %s %s ask=%.3f fair=%.3f ER=%.1f%% (basis=%s) "
                 "threshold=%.0f%% fired=%s enabled=%s applied=%s cap=$%.0f",
                 signal.kind, signal.label, ask, fair, expected_return * 100,
                 er_basis, self.cfg.rr_override_threshold * 100, fired,
                 self.cfg.rr_override_enabled, applied, check["cap_usdc"])
        return check

    def _entry_cap_usdc(self, signal: Signal) -> float:
        """The bankroll cap applicable to this entry: the RR-override
        cap when the override fired for the signal, else the base cap."""
        check = signal.rr_override
        if check and check.get("applied"):
            return float(check["cap_usdc"])
        return self.cfg.live_capital_cap_usdc

    def _apply_rr_override(self, signal: Signal, balance_used: float) -> None:
        """Evaluate the RR override for a fresh BUY signal and, when it
        fires, re-size the signal against the raised effective balance
        (the signal was sized in strategy.evaluate against the capped
        balance). Per-position MAX_POSITION_SIZE_USDC still binds via
        compute_order_size."""
        check = self._rr_override_check(signal)
        signal.rr_override = check
        if not check["applied"]:
            return
        raised = max(0.0, min(self._balance_cache,
                              self.cfg.rr_override_cap_usdc)
                     - self._committed_capital())
        if raised <= balance_used:
            return
        price = (signal.ask_price if signal.ask_price is not None
                 else signal.limit_price)
        if signal.fair_final is not None:
            # Calibration pipeline signal: the re-size must also size
            # from p_final with fractional Kelly — never from the
            # lambda fair or the greed multiplier.
            size = compute_order_size(
                p=signal.fair_final, price=price, balance_usdc=raised,
                kelly_multiplier=self.cfg.kelly_fraction_final,
                cfg=self.cfg,
                bankroll_cap_pct=self.cfg.per_trade_bankroll_cap_pct)
        else:
            mult = (signal.greed.kelly_multiplier if signal.greed is not None
                    else self.cfg.kelly_multiplier)
            size = compute_order_size(p=signal.fair, price=price,
                                      balance_usdc=raised,
                                      kelly_multiplier=mult, cfg=self.cfg)
        if size.trade and size.shares > signal.shares:
            log.info("RR-OVERRIDE re-size %s: %.2f -> %.2f sh "
                     "(balance $%.0f -> $%.0f, per-position cap still $%.0f)",
                     signal.label, signal.shares, size.shares,
                     balance_used, raised, self.cfg.max_position_size_usdc)
            signal.shares = size.shares
            signal.usdc = size.usdc
            signal.size = size

    # ------------------------------------------------- latency-aware entry
    def _latency_assessment(self, signal: Signal, spot: float,
                            sigma: float) -> Optional[dict]:
        """Estimate the entry the bot will ACTUALLY get for this signal
        under current network conditions (see latency.py):

          delay  = rolling p95 RTT of orders.create (fallback: overall
                   p95, then LATENCY_DEFAULT_RTT_MS — the observed
                   worst-case through this VM's egress proxy),
          drift  = adverse token-price drift over that delay, from the
                   spot feed's per-second vol mapped through the
                   model's own delta,
          adj ER = (fair - (ask + drift)) / (ask + drift).

        The gate floor is LIVE_LATENCY_MARGIN_FRACTION x the greed
        scaler's effective margin for this entry, compared in edge
        cents. Returns None when the adapter has no latency tracker
        (stub adapters in tests) — no assessment, no gating."""
        tracker = getattr(self.adapter, "latency", None)
        if tracker is None or self.window is None:
            return None
        delay = tracker.p95_seconds("create")
        if delay is None:
            delay = tracker.p95_seconds()
        if delay is None:
            delay = self.cfg.latency_default_rtt_ms / 1000.0
        # Order-to-fill latency (Phase 2, item 8): the create RTT
        # understates the true signal->fill delay (read-backs, TTL
        # resolution). Once >= 5 fills are measured, the gate's
        # delay is the WORSE of the two p95s — data-driven, and it
        # is reported on every assessment.
        fill_stats = tracker.stats("order_fill")
        fill_p95 = tracker.p95_seconds("order_fill")
        if fill_p95 is not None and fill_stats is not None \
                and fill_stats["count"] >= 5:
            delay = max(delay, fill_p95)
        stats = tracker.stats()
        tau = max(1.0, self.window.seconds_remaining())
        strike = self.window.strike if self.window.strike is not None else spot
        drift = token_price_drift(spot=spot, strike=strike,
                                  sigma_per_sec=sigma, tau_seconds=tau,
                                  delay_seconds=delay)
        ask = (signal.ask_price if signal.ask_price is not None
               else signal.limit_price)
        effective_margin = (signal.greed.effective_margin_cents
                            if signal.greed is not None
                            else self.cfg.min_profit_margin_cents)
        floor_cents = self.cfg.latency_gate_margin_fraction * effective_margin
        adj = adjusted_entry(ask=ask, fair=signal.fair, drift=drift)
        # The gate formulation: the latency-adjusted EDGE (cents) must
        # still clear LIVE_LATENCY_MARGIN_FRACTION x the effective
        # margin the greed scaler demanded for this entry.
        return {
            "ask": ask,
            "fair_value": signal.fair,
            "drift": round(drift, 6),
            "adjusted_ask": adj["adjusted_ask"],
            "raw_er": ((signal.fair - ask) / ask if ask > 0 else 0.0),
            "adjusted_er": adj["adjusted_expected_return"],
            "raw_edge_cents": round((signal.fair - ask) * 100.0, 2),
            "adjusted_edge_cents": adj["adjusted_edge_cents"],
            "floor_cents": round(floor_cents, 2),
            "blocked": adj["adjusted_edge_cents"] < floor_cents,
            "delay_seconds": round(delay, 3),
            "rtt_median_ms": stats["median_ms"] if stats else None,
            "rtt_p95_ms": stats["p95_ms"] if stats else None,
            "rtt_samples": stats["count"] if stats else 0,
            "order_fill_p95_ms": (fill_stats["p95_ms"]
                                  if fill_stats else None),
            "order_fill_samples": (fill_stats["count"]
                                   if fill_stats else 0),
            "sigma_per_second": sigma,
            "tau_seconds": round(tau, 1),
            "gate_enabled": self.cfg.latency_gate_enabled,
        }

    def _latency_gate(self, signal: Signal) -> bool:
        """Live latency gate (runs AFTER the gateway invariant checks,
        inside _execute). True = proceed. On a block, emits
        entry_skip_latency with all gate inputs. Dry-run never reaches
        here (shadow logging happens in _execute's dry-run path)."""
        if not self.cfg.latency_gate_enabled:
            return True
        assessment = signal.latency
        if assessment is None or not assessment.get("blocked"):
            return True
        assert self.window is not None
        self.reporter.entry_skip_latency(
            slug=self.window.slug, leg=signal.label,
            assessment=assessment, shadow=False)
        log.error("LATENCY GATE: skipping BUY %s — adjusted edge %.2fc < "
                  "floor %.2fc (p95 RTT %.0f ms, delay %.1fs, drift %.4f, "
                  "raw ER %.1f%% -> adjusted ER %.1f%%)",
                  signal.label, assessment["adjusted_edge_cents"],
                  assessment["floor_cents"],
                  assessment["rtt_p95_ms"] or -1,
                  assessment["delay_seconds"], assessment["drift"],
                  assessment["raw_er"] * 100, assessment["adjusted_er"] * 100)
        return False

    def _current_venue_slug(self) -> Optional[str]:
        if self._venue_slug is not None:
            return self._venue_slug
        if self.window is not None and not self.cfg.dry_run:
            return us_market_slug(self.window)
        return None

    def _current_venue_slug_us(self) -> Optional[str]:
        """The US venue slug for the US book feed — computed in
        BOTH modes (the feed prices paper trading too; only the
        ledger/adoption paths are live-only)."""
        if self._venue_slug is not None:
            return self._venue_slug
        if self.window is not None:
            return us_market_slug(self.window)
        return None

    def _current_window_tokens(self):
        if self.window is None:
            return None
        return (self.window.up_token_id, self.window.down_token_id)

    async def _fetch_venue_position(self) -> Optional[dict]:
        return await self._reconciler._fetch_venue_position()

    def _adopt_venue_position(self, venue: dict, *, source: str) -> Optional[Position]:
        return self._reconciler._adopt_venue_position(venue, source=source)

    # ------------------------------------------------ entry discipline
    def _emit_discipline_block(self, kind: str, reason: str,
                               signal: Signal) -> None:
        """Report an entry-discipline refusal: a gateway_block event
        (kind late_window | capture_reentry | post_stop_reentry) plus
        a learning-visible record — once per (window, kind, token).
        A discipline refusal is deterministic for the rest of the
        window, while evaluate() re-signals every tick, so without
        dedupe the stream would count ticks, not decisions."""
        slug = self.window.slug if self.window is not None else None
        key = f"{slug}:{kind}:{signal.token_id}"
        if key in self._discipline_block_keys:
            return
        self._discipline_block_keys.add(key)
        self.reporter.gateway_block(slug=slug, kind=kind, reason=reason)
        self.reporter.learning({
            "record": "entry_discipline_block",
            "window_slug": slug,
            "leg": signal.label,
            "token_id": signal.token_id,
            "kind": kind,
            "reason": reason,
            "mode": "dry_run" if self.cfg.dry_run else "live",
        })
        log.error("ENTRY DISCIPLINE BLOCK (%s) %s: %s",
                  kind, signal.label, reason)

    def _check_entry_discipline(self, signal: Signal) -> bool:
        """Dry-run enforcement of the gateway entry discipline
        (invariants vii-ix; live mode enforces the same checks inside
        assert_can_enter via _place_via_gateway). Order mirrors
        assert_can_enter: late window, capture re-entry, post-stop
        re-entry. True = blocked (already reported, deduped)."""
        assert self.window is not None
        checks = (
            ("late_window",
             self.gateway.check_late_window(self.window.seconds_remaining())),
            ("capture_reentry",
             self.gateway.check_capture_reentry(signal.token_id)),
            ("post_stop_reentry",
             self.gateway.check_post_stop_reentry(signal.token_id)),
        )
        for kind, reason in checks:
            if reason:
                self._emit_discipline_block(kind, reason, signal)
                return True
        return False

    def _report_gateway_block(self, blocked: GatewayBlocked,
                              signal: Signal) -> None:
        """Report a GatewayBlocked from live placement: discipline
        kinds go through the deduped, learning-visible path; the
        live invariant kinds are reported per refusal, as before."""
        assert self.window is not None
        if blocked.kind in _DISCIPLINE_KINDS:
            self._emit_discipline_block(blocked.kind, blocked.reason, signal)
        else:
            self.reporter.gateway_block(slug=self.window.slug,
                                        kind=blocked.kind,
                                        reason=blocked.reason)
        log.error("GATEWAY BLOCK (%s): %s", blocked.kind, blocked.reason)

    def _plan_maker_first(self, signal: Signal) -> None:
        """MAKER-FIRST EXECUTION (Phase 2, 2026-10-20): the first
        entry attempt for a (window, leg) rests a limit at the
        prevailing bid — improved by one tick when the edge at that
        price still clears the required margin — instead of crossing
        the spread. It rests for the normal order TTL; the TTL
        cancel read reports any fill. If it doesn't fill, the NEXT
        fresh signal for the leg (the strategy re-evaluates the edge
        from scratch every tick, at the then-current ask, against
        the fee-aware hurdle) crosses as taker. The book is never
        chased blindly: every placement is a fresh, fully-gated
        signal. Sets signal.execution_style / limit_price."""
        if signal.c1:
            # C1 orders are IOC lifts of a stale quote by design:
            # maker-first would reprice them into a resting bid
            # and destroy the trade. Always plain taker.
            signal.execution_style = "taker"
            return
        signal.execution_style = "taker"
        if not self.cfg.maker_first_enabled or self.window is None:
            return
        key = (self.window.slug, signal.token_id)
        if key in self._maker_attempted:
            signal.execution_style = "taker_after_maker"
            if key not in self._maker_taker_counted:
                self._maker_taker_counted.add(key)
                self._maker_stats["taker_after"] += 1
            return
        up_book, down_book = self._books_for_window()
        book = up_book if signal.label == "UP" else down_book
        bid = book.best_bid() if book is not None else None
        ask = signal.ask_price
        if bid is None or ask is None:
            return
        tick = self.window.tick_size or 0.01
        price = bid[0]
        required = (signal.cost_breakdown["required_margin_cents"]
                    if signal.cost_breakdown else
                    (signal.greed.effective_margin_cents
                     if signal.greed else
                     self.cfg.min_profit_margin_cents))
        improved = round(price + tick, 6)
        if (signal.fair - improved) * 100.0 >= required \
                and improved < ask:
            price = improved
        if price >= ask or price < 0.01:
            return  # would cross anyway — plain taker
        self._maker_attempted.add(key)
        signal.execution_style = "maker"
        signal.limit_price = price
        self._maker_stats["attempts"] += 1
        log.info("MAKER-FIRST: resting BUY %s %.2f sh @ %.3f "
                 "(bid %.3f, ask %.3f, fair %.3f) for the %gs TTL",
                 signal.label, signal.shares, price, bid[0], ask,
                 signal.fair, self.cfg.order_ttl_seconds)

    def _emit_entry_gate_skip(self, event: str, signal: Signal,
                              **fields) -> None:
        """Countable Phase 2 gate event, deduped per (event, window,
        leg) — the gates are re-evaluated every tick, and one event
        per window+leg+gate keeps the stream auditable."""
        assert self.window is not None
        key = f"{event}:{self.window.slug}:{signal.label}"
        if key in self._entry_gate_skip_keys:
            return
        self._entry_gate_skip_keys.add(key)
        self.reporter.emit(event, slug=self.window.slug,
                           leg=signal.label, **fields)
        log.warning("ENTRY GATE %s: BUY %s blocked (%s)",
                    event, signal.label, fields)

    def _entry_book_gates(self, signal: Signal) -> bool:
        """Phase 2 entry gates (prompt 01, items 2.1-2.3). True =
        blocked. Applies to ENTRIES ONLY, in live and dry-run alike
        (paper must mirror live): exits never pass through here.

        2.1 The entry books must be the US venue book for BOTH legs
            (source == "us"); the global fallback is a display/exit
            source, never an entry source.
        2.2 A window whose strike came from a LATE spot snapshot
            (spot_snapshot_late) may not be entered — settlement is
            Chainlink, and an approximated strike poisons both the
            fair value and the outcome comparison. An authoritative
            strike (metadata / Chainlink) arrives as a different
            strike_source and passes.
        2.3 The traded leg's US book must be no older than
            ENTRY_MAX_BOOK_AGE_SECONDS at entry time (a tighter bound
            than the 12 s staleness used for display/exits)."""
        assert self.window is not None
        self._books_for_window()  # refresh source + US ages
        meta = self._books_meta or {}
        if meta.get("source") != "us":
            self._emit_entry_gate_skip(
                "entry_skip_book_source", signal,
                source=meta.get("source"))
            return True
        if self.window.strike_source == "spot_snapshot_late":
            self._emit_entry_gate_skip(
                "entry_skip_strike", signal,
                strike_source=self.window.strike_source,
                strike=self.window.strike)
            return True
        # Item 9 (config-gated, default OFF): diverged spot feeds
        # refuse NEW entries. Observe-only unless
        # CROSSCHECK_BLOCK_ENTRIES=true; exits never pass through here.
        if self.crosscheck is not None and self.crosscheck.entries_blocked(
                self.cfg.crosscheck_block_entries):
            self._emit_entry_gate_skip(
                "entry_skip_feed_divergence", signal,
                deviation_bps=(round(self.crosscheck.last_deviation_bps, 2)
                               if self.crosscheck.last_deviation_bps
                               is not None else None),
                threshold_bps=self.cfg.crosscheck_threshold_bps)
            return True
        age = meta.get("up_age" if signal.label == "UP" else "down_age",
                       float("inf"))
        if age > self.cfg.entry_max_book_age_seconds:
            self._emit_entry_gate_skip(
                "entry_skip_book_age", signal,
                book_age_seconds=round(age, 3),
                max_age_seconds=self.cfg.entry_max_book_age_seconds)
            return True
        return False

    async def _execute(self, signal: Signal, spot: float) -> None:
        assert self.window is not None
        if signal.kind == "BUY":
            # BLOW-UP FUSES (Phase 2): a halted day refuses every new
            # entry, however good the signal looks. Exits never come
            # through this branch and are never halted.
            if not self.cfg.dry_run and self._entries_halted():
                log.error("FUSE: BUY %s refused — entries halted "
                          "for %s (%s)", signal.label, self._day_date,
                          self._entries_halt_reason)
                return
            # $1,000 TRAINING-BUDGET STOP (2026-12-08): once the
            # venue-final tally from the live flip reaches the stop,
            # the bot behaves as paper in-process — entries refused,
            # exits and settlement handling continue (they never
            # pass through this branch).
            if not self.cfg.dry_run and self._budget_stopped():
                log.error("BUDGET STOP: BUY %s refused — cumulative "
                          "live P/L %+.2f reached the -%.2f stop "
                          "(in-process paper behavior)",
                          signal.label, self._budget_cumulative(),
                          self.cfg.live_budget_stop_usdc)
                return
            # PENDING-ORDER PACING (dry-run): while any order for
            # this window is unresolved, it owns the entry attempt
            # — no further entry is placed until its fill state is
            # known. Live has the equivalent at the gateway choke
            # point (invariant x, H-20261123-3): the gateway refuses
            # entries while ANY order is still working. The entry
            # lock alone did NOT cover live — it engages only on
            # unconfirmed results, so a confirmed "open, 0 filled"
            # order left the gate open and a second ~$25 taker
            # stacked on the first (2026-11-23 live incident, two
            # fills totalling $50.00). Dry-run had no gateway
            # routing, and maker-first rests made the gap constant:
            # the 2026-10-20 21:45 paper window placed a taker order
            # EVERY TICK (~4/s, each reserving cash in the simulator)
            # while the maker order rested. Caught in the paper gate.
            if self.cfg.dry_run and self._open_orders:
                return
            # Phase 2 entry gates (2.1-2.3): US-only entry books,
            # authoritative strike, fresh US book. Both modes.
            if self._entry_book_gates(signal):
                return
            self._plan_maker_first(signal)
            # Entry discipline (gateway vii-ix) — dry-run path. Live
            # enforces the identical checks inside the gateway during
            # _place_via_gateway.
            if self.cfg.dry_run and self._check_entry_discipline(signal):
                return
            if signal.rr_override is None:
                signal.rr_override = self._rr_override_check(signal)
            if not self.cfg.dry_run:
                # HARD live-cap guard (belt-and-suspenders on top of the
                # capped sizing balance): refuse any buy that would push
                # total committed capital above the applicable cap (the
                # RR-override cap when the override fired for this entry).
                cap = self._entry_cap_usdc(signal)
                cost = signal.shares * signal.limit_price
                if self._committed_capital() + cost > cap + 1e-9:
                    log.error("LIVE CAP: refusing BUY %s %.2f sh @ %.3f — "
                              "committed $%.2f + cost $%.2f > cap $%.0f",
                              signal.label, signal.shares, signal.limit_price,
                              self._committed_capital(), cost, cap)
                    self.reporter.error(
                        source="live_cap",
                        message=(f"refused BUY {signal.label} "
                                 f"{signal.shares:.2f} sh @ {signal.limit_price:.3f}: "
                                 f"would exceed applicable cap ${cap:.0f}"))
                    return
            if (self.cfg.dry_run and signal.latency is not None
                    and signal.latency.get("blocked")):
                # Latency gate SHADOW mode (dry-run): record what the
                # live gate would have done; never blocks. Deduped to
                # one event per (window, leg) per 30 s bucket.
                shadow_key = (f"{self.window.slug}:{signal.label}:"
                              f"{int(time.time() // 30)}")
                if shadow_key != self._last_latency_shadow_key:
                    self._last_latency_shadow_key = shadow_key
                    self.reporter.entry_skip_latency(
                        slug=self.window.slug, leg=signal.label,
                        assessment=signal.latency, shadow=True)
                    log.info("LATENCY SHADOW: would skip BUY %s — adjusted "
                             "edge %.2fc < floor %.2fc (delay %.1fs, "
                             "drift %.4f)", signal.label,
                             signal.latency["adjusted_edge_cents"],
                             signal.latency["floor_cents"],
                             signal.latency["delay_seconds"],
                             signal.latency["drift"])
        # CLASS 9 STOP-EXECUTION REWRITE (2026-10-27). Two execution
        # rules for the persisted stop family (stop_loss /
        # thesis_break). Rule (a) is dry-run only — the live gateway
        # already defers duplicate SELLs, the dry-run path did not,
        # and the bot was placing ~4 duplicate full-size stop orders
        # per second while one sat unfilled. Rule (b) applies in
        # both modes:
        #  (a) ONE ACTIVE STOP ORDER: while a SELL for this token is
        #      unresolved in _open_orders, defer this tick's stop
        #      placement. The open order's 5s TTL cancel resolves it;
        #      the next tick then re-places at the fresh bid. Exits
        #      stay un-blockable: force_close and capture SELLs are
        #      NEVER deferred by this rule.
        #  (b) DEEP-LIMIT FALLBACK: if the stop is still unfilled
        #      STOP_FALLBACK_SECONDS after its first signal, re-price
        #      the placement to a deep marketable limit (current bid
        #      minus STOP_FALLBACK_DEPTH_CENTS, floor 0.01) so a
        #      collapsing bid cannot strand the exit. The stop RULE
        #      (10c, 12s persistence) is unchanged.
        if (signal.kind == "SELL" and signal.exit_rule in (
                "stop_loss", "thesis_break")):
            # (a) applies in dry-run only: live already defers
            # duplicate SELLs in _place_via_gateway (with a loud
            # error event); the dry-run path had no equivalent.
            if self.cfg.dry_run and any(
                    s.signal.kind == "SELL"
                    and s.signal.token_id == signal.token_id
                    for s in self._open_orders.values()):
                log.debug("STOP DEFER: SELL %s already unresolved — "
                          "skipping duplicate stop placement",
                          signal.label)
                return
            first = self._first_exit_signal
            if (first is not None
                    and first.get("exit_rule") == "stop_loss"
                    and signal.exit_rule == "stop_loss"
                    and signal.exit_bid_price is not None):
                age = time.time() - float(first.get("ts") or time.time())
                if age > self.cfg.stop_fallback_seconds:
                    deep = max(0.01, signal.exit_bid_price
                               - self.cfg.stop_fallback_depth_cents / 100.0)
                    if deep < signal.limit_price:
                        log.info("STOP FALLBACK: %s unfilled %.0fs after "
                                 "first signal — re-pricing limit %.3f -> "
                                 "%.3f (bid %.3f)",
                                 signal.label, age, signal.limit_price,
                                 deep, signal.exit_bid_price)
                        signal.limit_price = deep
        # Exit escalation ladder (live only): a repeat exit
        # placement for a position an earlier exit order failed to
        # close crosses progressively as the window runs down. Runs
        # before the recorder so the recorded order is the order
        # actually sent.
        if signal.kind == "SELL" and not self.cfg.dry_run:
            self._apply_exit_ladder(signal)
        # Phase 0 recorder: every order the bot WOULD send, at
        # dispatch, in both modes (filled or not, gated or not above
        # this point the signal never became an order).
        self.recorder.record_order({
            "slug": self.window.slug,
            "venue_slug": self._current_venue_slug_us(),
            "side": signal.kind, "label": signal.label,
            "token_id": signal.token_id,
            "limit_price": signal.limit_price, "shares": signal.shares,
            "reason": signal.reason, "exit_rule": signal.exit_rule,
            "execution_style": signal.execution_style,
            "mode": "dry_run" if self.cfg.dry_run else "live",
        })
        place_kwargs = dict(
            window=self.window, label=signal.label,
            instrument_id=signal.token_id, side=signal.kind,
            limit_price=signal.limit_price, shares=signal.shares)
        if signal.time_in_force:
            place_kwargs["time_in_force"] = signal.time_in_force
        if not self.cfg.dry_run and self.gateway is not None:
            result = await self._place_via_gateway(signal, place_kwargs)
            if result is None:
                return  # refused/aborted — event already emitted
        else:
            result = await self.adapter.place_limit_order(**place_kwargs)
        greed_txt = signal.greed.describe() if signal.greed else "greed[n/a exit]"
        size_txt = ""
        if signal.size is not None:
            praw_txt = (f"{signal.fair_raw:.3f}"
                        if signal.fair_raw is not None else "n/a")
            size_txt = (f" kelly[p={signal.fair:.3f} praw={praw_txt} raw={signal.size.raw_kelly:.3f} "
                        f"x{signal.size.kelly_multiplier:.2f} adj={signal.size.adjusted_kelly:.3f}]")
        cost_txt = ""
        if signal.cost_breakdown:
            cb = signal.cost_breakdown
            cost_txt = (f" cost[floor={cb['cost_floor_cents']:.2f}c "
                        f"fees={cb['entry_fee_cents']:.2f}c+"
                        f"{cb['exit_fee_cents']:.2f}c "
                        f"buf={cb['slippage_buffer_cents']:.2f}c "
                        f"req={cb['required_margin_cents']:.2f}c]")
        style_txt = (f" style={signal.execution_style}"
                     if signal.execution_style else "")
        log.info("ORDER %s %s %.2f sh @ %.3f (%s) %s%s%s%s -> %s filled=%.2f",
                 signal.kind, signal.label, signal.shares, signal.limit_price,
                 signal.reason, greed_txt, size_txt, cost_txt, style_txt,
                 result.status, result.filled_shares)
        state = _OpenOrderState(result, signal)
        if result.filled_shares > 0:
            # Fill application also creates the post-mortem entry
            # record + entry event (_note_entry_fill, inside
            # _apply_fill_delta) — the single creation point, so fills
            # that only surface via the TTL cancel read are recorded
            # exactly like place-time fills.
            await self._apply_fill_delta(state, result.filled_shares,
                                         result.avg_price, spot)
        if signal.kind == "SELL" and result.status == "filled":
            # A place-time-terminal exit: if it closed the position,
            # any ladder/unconfirmed state for the token clears here
            # (open/partial exits resolve through their TTL path,
            # which calls _note_exit_progress itself).
            self._note_exit_progress(state)
        if result.status in ("open", "partial"):
            self._open_orders[result.order_id] = state
            task = asyncio.create_task(
                self._ttl_cancel(result.order_id, lambda: (self.spot_feed.latest() or (spot, 0))[0])
            )
            self._tasks.append(task)

    async def _place_via_gateway(self, signal: Signal,
                                 place_kwargs: dict) -> Optional[OrderResult]:
        """Live placement through the execution gateway (see
        gateway.py). Sequence: (0) venue-truth adoption refresh before
        every ENTRY decision — a failed read aborts the entry
        (fail-closed; unknown is never treated as flat); (1) gateway
        invariants (entry lock -> capital envelope -> single-position);
        (2) the latency-adjusted entry gate; (3) placement through the
        gateway choke point. Returns None when refused/aborted (the
        refusal event has already been emitted)."""
        assert self.window is not None and self.gateway is not None
        if signal.kind == "BUY":
            venue = await self._fetch_venue_position()
            if venue is None:
                log.error("Pre-entry venue read failed for %s; entry "
                          "aborted (fail-closed)", self._current_venue_slug())
                self.reporter.error(
                    source="venue_adoption",
                    message=("pre-entry positions read failed; BUY "
                             f"{signal.label} aborted (fail-closed)"))
                return None
            self._adopt_venue_position(venue, source="pre_entry")
        if signal.kind == "SELL":
            # EXIT-VS-VENUE ENFORCEMENT (2026-10-20 live incident,
            # RC2) + EXITS ARE SACRED (2026-10-21 incident, Class 6).
            # Exits are verified against the VENUE position before
            # placement, exactly like entries — the 2026-10-20 failure
            # was an exit sized from local fiction (197.84 believed vs
            # 98.92 held) flipping the venue net to a phantom leg. But
            # the divergence machinery must never become the reason
            # an exit doesn't happen: on 2026-10-21 a false-positive
            # divergence (price-convention mismatch in adoption)
            # overwrote the position's entry price, disarmed the
            # stop-loss, and the position rode to a full settlement
            # loss. Rules now:
            #   * While an order is unresolved, defer ONE cycle (the
            #     RC1 exactly-once guard — its fill may already be in
            #     the venue snapshot; the strategy re-signals the
            #     exit every tick, so the deferral is bounded).
            #   * Venue read UNREADABLE: fail TOWARD exiting with
            #     the local quantity, loudly logged — never toward
            #     holding.
            #   * Venue flat / opposite leg: nothing exists at the
            #     venue to sell for this signal; the adoption has
            #     already reconciled local state to venue truth, so
            #     the exit completes as a reconciliation — no order
            #     is placed (placing one would OPEN a position).
            #   * Otherwise adopt + clamp to the venue-held quantity
            #     and PROCEED. Divergence findings may halt ENTRIES
            #     via the fuse — never this exit.
            if self._open_orders:
                log.error("Pre-exit check: %d order(s) unresolved — "
                          "SELL %s deferred until fills are known",
                          len(self._open_orders), signal.label)
                self.reporter.error(
                    source="venue_adoption",
                    message=("pre-exit: order(s) unresolved; SELL "
                             f"{signal.label} deferred (fail-closed)"))
                return None
            venue = await self._fetch_venue_position()
            if venue is None:
                if self.strategy.position is None:
                    log.error("Pre-exit: venue read failed and no "
                              "local position — SELL %s has nothing "
                              "to exit", signal.label)
                    return None
                log.error("Pre-exit venue read FAILED for %s — "
                          "exiting SELL %s on LOCAL quantity %.2f sh "
                          "(fail toward exiting, never toward "
                          "holding)", self._current_venue_slug(),
                          signal.label, signal.shares)
                self.reporter.error(
                    source="venue_adoption",
                    message=("pre-exit positions read failed; SELL "
                             f"{signal.label} proceeding on local "
                             f"quantity {signal.shares:.2f} sh "
                             f"(exits are never blocked by an "
                             f"unreadable venue)"))
            else:
                adopted = self._adopt_venue_position(
                    venue, source="pre_exit")
                if adopted is None:
                    log.warning("Pre-exit venue check: venue is FLAT "
                                "— SELL %s has nothing to exit; local "
                                "state reconciled to venue truth",
                                signal.label)
                    return None
                if adopted.label != signal.label:
                    log.error("Pre-exit venue check: venue holds %s "
                              "%.2f sh but exit signals SELL %s — "
                              "local state reconciled from venue; no "
                              "order placed (the signaled leg does "
                              "not exist at the venue)",
                              adopted.label, adopted.shares,
                              signal.label)
                    self.reporter.error(
                        source="venue_adoption",
                        message=(f"pre-exit: venue position "
                                 f"{adopted.label} does not match "
                                 f"SELL {signal.label}; local state "
                                 f"reconciled to venue, no order "
                                 f"placed"))
                    return None
                if adopted.shares < 0.01:
                    log.error("Pre-exit venue check: venue holding "
                              "%.4f sh is below the venue minimum — "
                              "nothing exitable", adopted.shares)
                    return None
                if signal.shares > adopted.shares:
                    eps = self.cfg.venue_guard_epsilon_shares
                    log.warning("Pre-exit CLAMP: SELL %s %.2f sh "
                                "exceeds venue holding %.2f sh — "
                                "clamped to venue truth%s",
                                signal.label, signal.shares,
                                adopted.shares,
                                "" if signal.shares - adopted.shares <= eps
                                else " (overshoot beyond epsilon — "
                                     "would have flipped the venue "
                                     "leg)")
                    signal.shares = adopted.shares
                    place_kwargs["shares"] = adopted.shares
        additional = (signal.shares * signal.limit_price
                      if signal.kind == "BUY" else 0.0)
        override_fired = bool(signal.rr_override
                               and signal.rr_override.get("applied"))
        current = self.strategy.position
        # Entry discipline (vii-ix) rides on the same checks: the
        # token identifies the leg, and the window's remaining
        # seconds feed the late-window cutoff.
        seconds_remaining = (self.window.seconds_remaining()
                             if signal.kind == "BUY" else None)
        # IDEMPOTENT PLACEMENT (2026-12-08): if this (window, leg,
        # side) still has a WORKING journal intent, a second economic
        # order must never be placed — adopt the equivalent order
        # resting at the venue, or refuse (fail-closed) when it
        # cannot be proven gone. Runs BEFORE the gateway checks and
        # the latency gate: after a restart the gateway is empty and
        # the resting order has no TTL task until it is adopted here,
        # so no other gate may pre-empt the adoption.
        venue_slug = self._current_venue_slug() or self.window.slug
        reuse_state, reuse_result = await self._journal_reuse_check(
            signal, venue_slug)
        if reuse_state == "blocked":
            return None
        if reuse_state == "reused":
            return reuse_result
        client_id = self._journal_client_id(venue_slug, signal)
        try:
            self.gateway.assert_can_enter(
                side=signal.kind, label=signal.label, current=current,
                additional_usd=additional, override_fired=override_fired,
                token_id=signal.token_id,
                seconds_remaining=seconds_remaining)
        except GatewayBlocked as blocked:
            self._report_gateway_block(blocked, signal)
            return None
        # The adjusted-ER gate sits AFTER the gateway checks.
        if signal.kind == "BUY" and not self._latency_gate(signal):
            return None
        key = self.gateway.next_key(venue_slug)
        try:
            result = await self.gateway.place(
                self.adapter, key=key, side=signal.kind, label=signal.label,
                current=current, additional_usd=additional,
                override_fired=override_fired, place_kwargs=place_kwargs,
                token_id=signal.token_id,
                seconds_remaining=seconds_remaining)
        except GatewayBlocked as blocked:  # re-checked inside place()
            self._report_gateway_block(blocked, signal)
            return None
        if result.order_id:
            self._gateway_keys[result.order_id] = key
        self._journal_record_placement(client_id, venue_slug, signal,
                                       result)
        return result

    async def _journal_reuse_check(self, signal: Signal,
                                   venue_slug: str):
        """Idempotent placement, pre-place check. Returns
        ("proceed", None) when no working journal intent exists for
        this (window, leg, side); ("reused", OrderResult) when the
        equivalent order was found resting at the venue and adopted
        through the gateway funnel (the caller returns it as this
        placement's result — _execute registers its TTL task as
        usual); ("blocked", None) when a working intent exists but
        the equivalent order cannot be proven present OR gone —
        placing would risk a second economic order, so the
        placement is refused and reconciliation owns the outcome."""
        assert self.window is not None
        latest = self._journal_latest(venue_slug, signal.label,
                                      signal.kind)
        if latest is None \
                or latest.get("status") not in self._JOURNAL_WORKING:
            return "proceed", None
        if latest.get("order_id") \
                and latest["order_id"] in self._gateway_keys:
            # Already placed AND tracked by THIS process: its TTL
            # flow owns it, and the gateway's own lock/pacing checks
            # (which run next) produce the refusal with the proper
            # gateway_block reporting. The journal guards the
            # CROSS-process case; in-process protection is the
            # gateway's, unchanged.
            return "proceed", None
        if self.gateway.leg_frozen_reason(signal.token_id) is not None:
            # The leg freeze (cancel verification) already refuses
            # this leg with its own gateway_block kind — let the
            # gateway checks report it.
            return "proceed", None
        found: Optional[OrderResult] = None
        finder = getattr(self.adapter, "find_open_order", None)
        if finder is not None:
            try:
                found = await finder(
                    slug=venue_slug, label=signal.label,
                    side=signal.kind,
                    limit_price=float(latest.get("limit_price") or 0.0),
                    shares=float(latest.get("shares") or 0.0),
                    tick_size=self.window.tick_size or 0.01,
                    window_start_ts=self.window.window_start_ts)
            except Exception as exc:
                log.error("Idempotency: open-order lookup for %s "
                          "raised: %s", venue_slug, exc)
                found = None
        if found is None or not found.order_id:
            log.error("IDEMPOTENCY BLOCK: journal intent %s (%s %s "
                      "%s) is still working but the equivalent order "
                      "cannot be proven present or gone at the venue "
                      "— refusing to place a second economic order; "
                      "reconciliation owns the outcome",
                      latest.get("client_id"), signal.kind,
                      signal.label, venue_slug)
            self.reporter.error(
                source="idempotency",
                message=(f"placement refused for {signal.kind} "
                         f"{signal.label} in {venue_slug}: journal "
                         f"intent {latest.get('client_id')} still "
                         f"working, equivalent order unverifiable"))
            self.reporter.emit(
                "order_reuse_unresolved", slug=venue_slug,
                client_id=latest.get("client_id"),
                leg=signal.label, side=signal.kind)
            return "blocked", None
        key = self.gateway.next_key(venue_slug)
        self.gateway.register_result(
            key, side=signal.kind, result=found,
            intended_usd=(float(latest.get("shares") or 0.0)
                          * float(latest.get("limit_price") or 0.0)),
            token_id=signal.token_id)
        self._gateway_keys[found.order_id] = key
        updated = dict(latest)
        updated["order_id"] = found.order_id
        updated["status"] = ("filled" if found.status == "filled"
                             else "placed")
        self._journal_append(updated)
        log.error("IDEMPOTENCY: adopted resting order %s for intent "
                  "%s (%s %s %s) instead of placing a duplicate",
                  found.order_id, latest.get("client_id"),
                  signal.kind, signal.label, venue_slug)
        self.reporter.emit(
            "order_reused", slug=venue_slug,
            client_id=latest.get("client_id"),
            order_id=found.order_id, leg=signal.label,
            side=signal.kind, status=found.status,
            filled_shares=found.filled_shares)
        return "reused", found

    def _gateway_confirm_cancel(self, order_id: str, final: OrderResult) -> None:
        return self._exit_manager._gateway_confirm_cancel(order_id, final)

    # ------------------------------------------------------------- window setup
    async def _setup_window(self) -> bool:
        # Bounded backoff retry through the first ~90 s of the window
        # (discovery.py current_window_with_retry; Class 7): Gamma
        # publication lag and transient transport failures recover
        # inside it; a still-missing window fails closed here and the
        # main loop keeps retrying on its slower cadence.
        retry = getattr(self.discovery, "current_window_with_retry", None)
        window = await (retry() if retry is not None
                        else self.discovery.current_window())
        if window is None:
            reason = getattr(self.discovery, "last_error", None) \
                or "not published yet"
            self._discovery_detail = (
                f"no active BTC 15m window from Gamma ({reason})")
            log.warning("No active BTC 15m window found on Gamma "
                        "(%s); retrying shortly", reason)
            return False
        self.window = window
        # Entry-discipline bookkeeping restarts with the window:
        # dedupe keys clear here, and in dry-run the gateway's
        # discipline state resets via begin_window (live resets it in
        # the venue-adoption branch below, keyed to the venue slug).
        self._discipline_block_keys.clear()
        self._entry_gate_skip_keys.clear()
        if self.cfg.dry_run:
            self.gateway.begin_window(window.slug, None)
        await self.book_feed.set_assets([window.up_token_id, window.down_token_id])
        log.info("Window: %s | %s | up=%s... down=%s... tick=%.3f min=%g sh",
                 window.slug, window.title, window.up_token_id[:12],
                 window.down_token_id[:12], window.tick_size, window.min_order_size)
        # Strike ("price to beat"): metadata if the venue ever provides it,
        # else snapshot spot at window start (Chainlink proxy — see README).
        if window.strike is None:
            spot = await self._await_spot()
            if spot is not None:
                late = time.time() > window.window_start_ts + 5
                window.strike = spot
                window.strike_source = "spot_snapshot_late" if late else "spot_snapshot"
                log.info("Strike snapshot%s: %.2f (source=%s)",
                         " (LATE — approximation)", window.strike, window.strike_source)
        else:
            log.info("Strike from metadata: %.2f", window.strike)
        if self.watchdog is not None:
            self.watchdog.note_window_open(window.slug)
        self.reporter.window_open(
            slug=window.slug, title=window.title, strike=window.strike,
            strike_source=window.strike_source,
            start_ts=window.window_start_ts, end_ts=window.window_end_ts,
            tick_size=window.tick_size, min_order_size=window.min_order_size)
        # Phase 0 recorder: window metadata incl. strike_source —
        # the replay/measurement record of what the bot believed.
        self.recorder.record_window({
            "slug": window.slug, "venue_slug": us_market_slug(window),
            "title": window.title,
            "up_token": window.up_token_id,
            "down_token": window.down_token_id,
            "window_start_ts": window.window_start_ts,
            "window_end_ts": window.window_end_ts,
            "strike": window.strike,
            "strike_source": window.strike_source,
            "tick_size": window.tick_size,
            "min_order_size": window.min_order_size,
        })
        # Reconcile any position persisted across a restart against
        # this (now known) window: restore it if still live, else mark
        # it settled-unknown.
        self.reconcile_persisted_position()
        # LIVE: venue-truth adoption. The venue's net position for
        # this market becomes the working position (merged-position
        # directive); the persisted cache is only a fallback record.
        # A failed positions read fails CLOSED: the window is marked
        # blocked and _tick will not trade it.
        if not self.cfg.dry_run and self.gateway is not None:
            self._venue_slug = us_market_slug(window)
            venue = await self._fetch_venue_position()
            if venue is None:
                self._venue_blocked = True
                log.error("Venue positions read failed at setup for %s; "
                          "window BLOCKED (fail-closed)", self._venue_slug)
                self.reporter.error(
                    source="venue_adoption",
                    message=(f"positions read failed at window setup for "
                             f"{self._venue_slug}; window blocked "
                             f"(fail-closed)"))
            else:
                self._venue_blocked = False
                stale = self.gateway.begin_window(self._venue_slug, venue)
                if stale:
                    self.reporter.error(
                        source="gateway",
                        message=(f"{stale} unconfirmed order lock(s) "
                                 f"carried into {self._venue_slug}; "
                                 f"cleared at window roll"))
                self._adopt_venue_position(venue, source="window_setup")
        # H-20261123-2: book venue finals for any earlier windows
        # still sitting as settlement provisionals (self-guarded:
        # live only, no-op when none are pending).
        await self._correct_provisional_finals()
        # Fixpack (Fix 3): finalize any learning post-mortems that
        # were deferred at their window's close for want of the
        # venue's published outcome (self-guarded the same way).
        await self._resolve_pending_learning()
        # Participant tape (assembly wiring): point the trade tape
        # at this window's market. Observational -- a tape failure
        # must never fail window setup. (In dry-run
        # _current_venue_slug() is None and set_market no-ops; the
        # tape's live purpose is the live account's markets.)
        try:
            self.tape.set_market(self._current_venue_slug())
        except Exception as exc:
            log.warning("Tape set_market failed: %s", exc)
        self._save_state()
        return True

    async def _await_spot(self, timeout: float = 30.0) -> Optional[float]:
        deadline = time.time() + timeout
        while time.time() < deadline:
            latest = self.spot_feed.latest()
            if latest is not None:
                return latest[0]
            await asyncio.sleep(0.25)
        return None

    async def _record_resolution_retries(
            self, start_epoch: float, venue_slug: Optional[str],
            margin_bps: Optional[float]) -> None:
        """Drive resolutions.record_window for a closed window until
        the venue's resolution lands (assembly wiring; see
        resolutions.py). Retries on a widening cadence for ~35
        minutes; the recorder dedups by state, so only the first
        sighting and the unresolved->resolved transition append.
        Never raises: resolution recording is observational and its
        failures must never reach trading."""
        for delay in (0.0, 45.0, 75.0, 180.0, 300.0, 600.0, 900.0):
            try:
                if delay:
                    await asyncio.sleep(delay)
                record = await self.resolutions.record_window(
                    start_epoch, venue_slug=venue_slug,
                    margin_bps=margin_bps,
                    margin_source="bot_spot_snapshot")
                if record is not None and record.get("resolved"):
                    return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.warning("Resolution recording failed for %s: %s",
                            start_epoch, exc)

    async def _roll_window(self, final_spot: Optional[float]) -> None:
        # Cancel anything still resting — with the same cancel
        # verification as the TTL path (Fix 2): an unverifiable roll
        # cancel freezes its leg and books nothing from its read;
        # the close adoption below owns whatever fill landed.
        closing_venue_slug = self._current_venue_slug()
        # Venue-final resolution recording (assembly wiring): the
        # closing window's identity is captured NOW (self.window is
        # replaced at the next setup) and record_window is driven
        # from a background retry task -- see
        # _record_resolution_retries. Observational only.
        if self.window is not None and self.cfg.recorder_enabled:
            _res_margin: Optional[float] = None
            if final_spot is not None and self.window.strike:
                _res_margin = (abs(final_spot - self.window.strike)
                               / self.window.strike * 10000.0)
            self._tasks.append(asyncio.create_task(
                self._record_resolution_retries(
                    self.window.window_start_ts, closing_venue_slug,
                    _res_margin)))
        for order_id in list(self._open_orders):
            state = self._open_orders.pop(order_id, None)
            try:
                final, verified = await self._cancel_and_verify(
                    order_id, state, context="window_roll")
                if not verified and state is not None:
                    await self._freeze_unverifiable_order(
                        order_id, state, final, context="window_roll")
                    continue
                self._gateway_confirm_cancel(order_id, final)
                self.reporter.order_cancel(
                    slug=self.window.slug if self.window else None,
                    order_id=order_id, filled_shares=final.filled_shares,
                    context="window_roll")
                if state is not None:
                    await self._apply_fill_delta(
                        state, final.filled_shares, final.avg_price or state.avg_price,
                        final_spot or 0.0)
                    self._note_exit_progress(state)
            except Exception as exc:
                log.warning("Roll cancel failed for %s: %s", order_id, exc)
        # Journal: any intent for the closing market still marked
        # working is resolved by the roll itself (its order's fate
        # is settled by the close adoption / settlement below), so
        # the next window's placements start from a clean journal.
        if closing_venue_slug:
            for entry in list(self._order_journal.values()):
                if entry.get("venue_slug") == closing_venue_slug \
                        and entry.get("status") in self._JOURNAL_WORKING:
                    updated = dict(entry)
                    updated["status"] = "window_roll_resolved"
                    self._journal_append(updated)
        # Window-close reconciliation (live): bot-expected vs
        # venue-actual for the closing market. Divergence → venue wins
        # (adopted before settlement accounting), error event, and a
        # learning-record note (inside _adopt_venue_position). The
        # fetched row is also the window-close BOOKING source.
        close_venue: Optional[dict] = None
        if not self.cfg.dry_run and self.gateway is not None \
                and self.window is not None:
            close_venue = await self._fetch_venue_position()
            if close_venue is not None:
                self._adopt_venue_position(close_venue, source="window_close")
        # Window outcome (winning leg) from the final spot vs strike.
        # This is the bot's own PROVISIONAL signal only: live
        # settlement books from the venue's official final (below),
        # never from this comparison — the venue settles on a
        # Chainlink TWAP the bot's spot snapshot can disagree with
        # on thin margins (H-20261123-2). None if unknowable.
        outcome: Optional[str] = None
        if (final_spot is not None and self.window is not None
                and self.window.strike is not None):
            outcome = "UP" if final_spot >= self.window.strike else "DOWN"
        # LIVE: the venue's official final outcome, when the market
        # has already been decisively resolved by close time. Only
        # consulted when the close actually turns on it — a residual
        # position in the venue row (a flat row books its realized
        # figure outcome-free).
        venue_outcome: Optional[str] = None
        if not self.cfg.dry_run and self.window is not None \
                and close_venue is not None \
                and abs(float(close_venue.get("net") or 0.0)) \
                > self.cfg.venue_guard_epsilon_shares:
            venue_outcome = await self._venue_outcome()
        # The outcome settlement accounting uses: the venue's when
        # known, else the provisional spot signal.
        close_outcome = venue_outcome if venue_outcome is not None \
            else outcome
        # LIVE ledger booking: the window's FINAL comes from the
        # venue row (realized + settlement adjustment on the
        # residual) — never from local fill math, and the residual's
        # payout leg keys off the VENUE outcome only. None when
        # booking was impossible — including a residual window whose
        # venue outcome is not yet published; the market then stays
        # unbooked (provisional, below) until the venue final lands.
        booked_final: Optional[float] = None
        if not self.cfg.dry_run and self.window is not None:
            booked_final = self._book_window_close(close_venue,
                                                   venue_outcome)
        # PROVISIONAL settlement (live, H-20261123-2): a residual
        # window whose venue final is not yet published is NOT booked
        # from the spot reading. Its spot-based estimate is recorded
        # in _provisional_windows (flagged in the events/state) and
        # corrected when the venue final lands
        # (_correct_provisional_finals / startup reconcile).
        provisional = False
        if not self.cfg.dry_run and booked_final is None \
                and close_venue is not None and self.window is not None:
            eps = self.cfg.venue_guard_epsilon_shares
            net = float(close_venue.get("net") or 0.0)
            if abs(net) > eps and outcome is not None:
                leg_won = (net > 0 and outcome == "UP") or \
                          (net < 0 and outcome == "DOWN")
                estimate = float(close_venue.get("realized") or 0.0) \
                    + abs(net) * (1.0 if leg_won else 0.0) \
                    - float(close_venue.get("cost") or 0.0)
                venue_slug = self._venue_slug \
                    or us_market_slug(self.window)
                self._provisional_windows[venue_slug] = {
                    "estimate": round(estimate, 4),
                    "spot_outcome": outcome,
                    "date": self._slug_date(venue_slug)
                            or self._day_date,
                }
                provisional = True
                log.error("Settlement PROVISIONAL for %s: venue final "
                          "not yet published; spot-based estimate "
                          "%+.4f recorded UNBOOKED until the venue "
                          "final lands", venue_slug, estimate)
                self.reporter.error(
                    source="ledger",
                    message=(f"settlement provisional for "
                             f"{venue_slug}: venue final not yet "
                             f"published; spot estimate "
                             f"{estimate:+.2f} NOT booked"))
                self._save_state()
        # VENUE-TRUTH LABELS (fixpack, Fix 3): in live mode, ANY
        # settlement figure derived from the spot reading because
        # the venue outcome had not landed — not only the residual
        # estimate branch above (e.g. the venue row itself was
        # unreadable at the close) — is PROVISIONAL, and is flagged
        # as such on every record it touches (exit event, learning
        # exit context, window_close). The booked venue final, when
        # one exists, is never provisional.
        if not self.cfg.dry_run and venue_outcome is None \
                and booked_final is None \
                and self.strategy.position is not None:
            provisional = True
        # Settle a leftover position (dry-run books the payout; live venue
        # settles automatically — adapter just logs).
        pos = self.strategy.position
        settled_result: Optional[str] = None
        if pos is not None and pos.token_id in self._exit_unconfirmed:
            # The exit was never confirmed by either channel and the
            # position rode to settlement — the trade-1 shape. Loud
            # final word on it; the settlement accounting below is
            # the venue's, unaffected.
            self._emit_exit_unconfirmed(
                pos.token_id, self._exit_unconfirmed[pos.token_id],
                context="settlement_reached")
        if pos is not None and self.window is not None:
            # The venue outcome decides when known; the spot signal
            # is used (flagged provisional) only until it lands.
            up_won = close_outcome == "UP"
            won = up_won if pos.label == "UP" else not up_won
            settle_pnl = pos.shares * ((1.0 if won else 0.0) - pos.entry_price)
            if not self.cfg.dry_run and booked_final is not None:
                # LIVE (2026-10-21 incident, Class 6): the booked
                # venue final is authoritative, and the settlement
                # exit record — plus its post-mortem realized figure
                # — must agree with the window_close figure BY
                # CONSTRUCTION, not by local fill math on a possibly
                # adopted position (whose entry price once turned a
                # -$24 settlement into a reported -$8).
                # The settlement-attributable remainder is the final
                # minus what intra-window exits already booked into
                # _window_pnl.
                settle_pnl = booked_final - self._window_pnl
            self._window_pnl += settle_pnl
            if self.cfg.dry_run:
                self._cum_pnl += settle_pnl
            self.reporter.exit(slug=self.window.slug, leg=pos.label,
                               reason="settlement",
                               price=1.0 if won else 0.0,
                               shares=pos.shares, pnl=settle_pnl,
                               provisional=provisional)
            settled_result = "settlement_win" if won else "settlement_loss"
            await self.adapter.settle_position(pos, won)
            self.strategy.position = None
            if self._open_trade is not None:
                trade = dict(self._open_trade)
                trade["exit"] = {
                    "ts": time.time(), "reason": "settlement",
                    "exit_rule": "settlement",
                    "price": 1.0 if won else 0.0,
                    "fill_basis": self._fill_basis(),
                    "realized_pnl_usdc": round(settle_pnl, 4),
                    # H-20261123-2: a live settlement booked before
                    # the venue final landed is a spot-based estimate.
                    "provisional": provisional,
                }
                trade["first_exit_signal"] = self._first_exit_signal
                self._pending_learning.append(trade)
                self._open_trade = None
                self._first_exit_signal = None
        # Close out the window in the reporting stream.
        if self.window is not None:
            if self.cfg.dry_run:
                if self._traded_this_window:
                    self._windows_traded += 1
                    self._day_windows += 1
                if self._window_pnl > 0:
                    self._wins += 1
                    self._day_wins += 1
                self._day_pnl += self._window_pnl
                # FUSE MEASUREMENT (paper): the live daily-loss halt
                # only logs here — paper never halts — so the EOD can
                # judge how often the fuse would have fired.
                if (self.cfg.daily_loss_halt_usdc > 0
                        and self._day_pnl
                        <= -self.cfg.daily_loss_halt_usdc
                        and self._paper_halt_logged_date
                        != self._day_date):
                    self._paper_halt_logged_date = self._day_date
                    log.error("FUSE (paper measurement): day P/L "
                              "%+.2f would trigger the live daily-"
                              "loss halt at -$%.2f — live entries "
                              "would stop for the day",
                              self._day_pnl,
                              self.cfg.daily_loss_halt_usdc)
                    self.reporter.emit(
                        "fuse_would_halt", mode="dry_run",
                        date=self._day_date,
                        day_pnl=round(self._day_pnl, 4),
                        threshold=self.cfg.daily_loss_halt_usdc)
                report_pnl = self._window_pnl
            else:
                # Live: counters/day were updated by the booking
                # (via _sync_ledger_from_booked). The reported window
                # P/L is the booked venue final; when booking was
                # impossible it falls back to the local estimate —
                # cumulative still reports the (venue-anchored)
                # ledger, never the estimate.
                report_pnl = (booked_final if booked_final is not None
                              else self._window_pnl)
            result = settled_result or (
                "win" if report_pnl > 0
                else "loss" if report_pnl < 0 else "flat")
            self.reporter.window_close(
                slug=self.window.slug, result=result,
                window_pnl=report_pnl, cumulative_pnl=self._cum_pnl,
                windows_traded=self._windows_traded, wins=self._wins,
                # Fixpack (Fix 3): with venue-truth labels on, the
                # close event's outcome is the VENUE's (None until
                # published) — never the spot reading.
                outcome=(venue_outcome
                         if (not self.cfg.dry_run
                             and self.cfg.learning_venue_outcome_only)
                         else close_outcome),
                final_spot=final_spot,
                strike=self.window.strike, provisional=provisional)
            # Phase 2 telemetry snapshot (maker fill rate, slippage
            # stats, fuse state) for the hourly brief / EOD review.
            self.reporter.set_status(
                maker_attempts=self._maker_stats["attempts"],
                maker_fills=self._maker_stats["fills"],
                maker_taker_after=self._maker_stats["taker_after"],
                slippage_entry=self.slippage.stats("entry"),
                slippage_exit=self.slippage.stats("exit"),
                entries_halted=self._entries_halted())
            # Finalize this window's learning records now that the
            # outcome is known (counterfactuals need it).
            # VENUE-TRUTH LABELS (2026-12-08 fixpack, Fix 3): in
            # live mode the ONLY outcome a post-mortem may carry is
            # the venue's published resolution. When it has not
            # landed by the close, the record is NOT finalized from
            # the spot reading — it stays in _pending_learning
            # (persisted) and _resolve_pending_learning finalizes
            # it when the resolution publishes. The spot-judged
            # label was measured on 2026-12-08 to disagree with the
            # venue on 6.83% of entries — small, systematic, and
            # exactly the kind of label noise that poisons every
            # downstream fit. (Dry-run keeps the spot outcome: it
            # IS the simulation's settlement. The legacy live
            # behavior remains available via
            # LEARNING_VENUE_OUTCOME_ONLY=false, flagged
            # provisional in the record.)
            learning_outcome = close_outcome
            learning_source = "spot_provisional"
            if self.cfg.dry_run:
                learning_source = "simulated"
            elif venue_outcome is not None:
                learning_outcome = venue_outcome
                learning_source = "venue"
            elif self.cfg.learning_venue_outcome_only:
                learning_outcome = None  # defer — never spot-judged
            deferred_learning = 0
            remaining_learning: list[dict] = []
            for trade in self._pending_learning:
                if trade.get("window_slug") != self.window.slug:
                    remaining_learning.append(trade)
                    continue
                if learning_outcome is None:
                    deferred_learning += 1
                    remaining_learning.append(trade)
                    continue
                rec = self._finalize_learning(
                    trade, learning_outcome,
                    outcome_source=learning_source)
                self.reporter.learning(rec)
                # Phase 2.6 (prompt 01): price the force-close —
                # realized vs the held-to-settlement counter-
                # factual, per window, so FORCE_CLOSE_ENABLED
                # can be decided on evidence.
                exit_rec = trade.get("exit") or {}
                if exit_rec.get("exit_rule") == "force_close":
                    held = (rec.get("counterfactuals") or {}).get(
                        "pnl_if_held_to_settlement_usdc")
                    realized = exit_rec.get("realized_pnl_usdc")
                    if held is not None and realized is not None:
                        cost = round(float(held) - float(realized), 4)
                        log.info("force-close cost %s %s: realized "
                                 "%+.4f vs held %+.4f (cost %+.4f)",
                                 self.window.slug, trade.get("leg"),
                                 realized, held, cost)
                        self.reporter.emit(
                            "force_close_cost",
                            slug=self.window.slug,
                            leg=trade.get("leg"),
                            realized=realized, held=held, cost=cost)
            self._pending_learning = remaining_learning
            if deferred_learning:
                log.error("Learning: %d post-mortem(s) for %s stay "
                          "PENDING the venue's published outcome — "
                          "spot-judged labels are never written "
                          "(LEARNING_VENUE_OUTCOME_ONLY); they "
                          "finalize when the resolution lands",
                          deferred_learning, self.window.slug)
            self._window_pnl = 0.0
            self._traded_this_window = False
        # Exit-ladder / unconfirmed state is per position episode;
        # the window (and with it any position) is over.
        self._exit_attempts.clear()
        self._exit_unconfirmed.clear()
        self.window = None
        self._save_state()

    def _finalize_learning(self, trade: dict, outcome: Optional[str],
                           outcome_source: str = "venue") -> dict:
        return self._learning_finalizer._finalize_learning(trade, outcome, outcome_source)

    async def _resolve_pending_learning(self) -> None:
        return await self._learning_finalizer._resolve_pending_learning()

    # ------------------------------------------------------------------- main
    async def _reconcile_loop(self) -> None:
        return await self._reconciler._reconcile_loop()

    async def _check_budget_drift(self) -> None:
        return await self._budget_counter._check_budget_drift()

    async def _reconcile_once(self) -> None:
        return await self._reconciler._reconcile_once()

    async def _self_audit_loop(self) -> None:
        return await self._reconciler._self_audit_loop()

    async def _run_self_audit(self) -> None:
        return await self._reconciler._run_self_audit()

    async def run(self) -> None:
        log.info("Bot starting (dry_run=%s, feed=%s, max_pos=$%.0f, margin=%.1fc, "
                 "kelly_x=%.2f, greed premium=%.1fc)",
                 self.cfg.dry_run, self.cfg.spot_feed, self.cfg.max_position_size_usdc,
                 self.cfg.min_profit_margin_cents, self.cfg.kelly_multiplier,
                 self.cfg.greed_premium_cents)
        self.recorder.start()
        self._tasks.append(asyncio.create_task(self.tape.run()))
        self._tasks.append(asyncio.create_task(self.spot_feed.run()))
        self._tasks.append(asyncio.create_task(self.book_feed.run()))
        # Connection hygiene (live adapter): pre-warm the SDK's pooled
        # connection with one read-only call so the first order doesn't
        # pay TLS + proxy CONNECT, then keep RTT stats fresh (and the
        # connection warm) with a periodic read-only ping when idle.
        warmup = getattr(self.adapter, "warmup", None)
        if warmup is not None:
            await warmup()
        self._tasks.append(asyncio.create_task(self._latency_ping_loop()))
        # US-venue book feed (Phase 2, item 5): the strategy prices
        # from the US book when fresh; the global book remains the
        # fallback. The feed needs an SDK client: reuse the live
        # adapter's when present, else build a read-only one from
        # the configured credentials (paper mode included — the
        # paper gate must verify maker/slippage behavior against
        # the real US book too).
        if self.cfg.us_book_enabled and self.us_book_cache is not None:
            client = getattr(self.adapter, "_client", None)
            if client is None and not self.cfg.missing_live_credentials():
                try:
                    from polymarket_us import PolymarketUS
                    client = PolymarketUS(
                        key_id=self.cfg.us_api_key_id,
                        secret_key=self.cfg.us_secret_key,
                        api_base_url=self.cfg.us_api_base_url,
                        timeout=60)
                except Exception as exc:
                    log.error("US book feed: client construction "
                              "failed: %s", exc)
            if client is not None:
                self.us_book_feed = USBookFeed(
                    self.cfg, client, self.us_book_cache,
                    slug_cb=self._current_venue_slug_us,
                    tokens_cb=self._current_window_tokens)
                self.us_book_feed.status_callback = \
                    self._make_feed_status_cb("us_book")
                # Item 8: US book polls share the live adapter's
                # venue-call budget (telemetry class) when one exists.
                self.us_book_feed.call_budget = getattr(
                    self.adapter, "call_budget", None)
                # Phase 0 recorder: capture every US book snapshot
                # (both legs — the DOWN leg is the YES book mirrored,
                # exactly as the feed applies it to the cache).
                from usbook import mirror as _us_mirror

                def _record_us_snapshot(slug, up_token, down_token,
                                        yes_bids, yes_offers,
                                        transact_time):
                    self.recorder.record_us_book(
                        slug=(self.window.slug if self.window else slug),
                        venue_slug=slug,
                        up_token=up_token, down_token=down_token,
                        up_bids=yes_bids, up_asks=yes_offers,
                        down_bids=_us_mirror(yes_offers),
                        down_asks=_us_mirror(yes_bids),
                        transact_time=transact_time)
                self.us_book_feed.snapshot_callback = _record_us_snapshot
                # C1 stale-quote module: chain the book-state
                # feed — a transact_time change arriving on this
                # callback IS a venue book-state change (the
                # recorder's us_book tape is written from this same
                # callback, so C1 sees exactly the states the
                # shadow study scored).
                _recorder_snapshot_cb = _record_us_snapshot

                def _chained_us_snapshot(slug, up_token, down_token,
                                         yes_bids, yes_offers,
                                         transact_time):
                    _recorder_snapshot_cb(slug, up_token, down_token,
                                          yes_bids, yes_offers,
                                          transact_time)
                    try:
                        self.c1.on_book_snapshot(slug, yes_bids,
                                                 yes_offers,
                                                 transact_time)
                    except Exception:
                        pass

                self.us_book_feed.snapshot_callback = \
                    _chained_us_snapshot
                self._tasks.append(asyncio.create_task(
                    self.us_book_feed.run()))
            else:
                log.error("US BOOK DEGRADED: enabled but no US "
                          "client available — global book remains "
                          "the pricing source")
        # Hourly self-audit (Phase 2, item 1).
        self._tasks.append(asyncio.create_task(self._self_audit_loop()))
        # Continuous venue reconciliation (Fix 1, 2026-12-08): the
        # loop self-guards to live mode and an active window.
        self._tasks.append(asyncio.create_task(self._reconcile_loop()))
        # Phase 2 robustness (2026-12-08): dead-man's switch (item 6),
        # spot cross-check + clock drift (item 9), and the venue-call
        # budget's deferred-event wiring (item 8 — the budget itself
        # lives in the live adapter; dry-run holds None).
        if self.watchdog is not None:
            self._tasks.append(asyncio.create_task(self.watchdog.run()))
        if self.crosscheck is not None:
            self._crosscheck_feed = CrossCheckFeed(
                self.crosscheck,
                primary_latest_fn=self.spot_feed.latest,
                poll_seconds=self.cfg.crosscheck_poll_seconds)
            self._tasks.append(asyncio.create_task(
                self._crosscheck_feed.run()))
        _budget = getattr(self.adapter, "call_budget", None)
        if _budget is not None:
            _budget.event_callback = (
                lambda kind, payload: self.reporter.emit(kind, **payload))
        # Venue-anchored ledger (live): re-anchor if needed and book
        # any settled markets missed while the bot was down — BEFORE
        # the first summary and any trading, so every figure reported
        # from here on is venue-derived (see reconcile_ledger).
        await self.reconcile_ledger()
        # Settlement recovery (dry-run): book any windows whose close
        # was missed while the bot was down, resolving outcomes from
        # the published Gamma resolution — also BEFORE the first
        # summary, so the day/cumulative figures include them (see
        # recover_settlements).
        await self.recover_settlements()
        # Fixpack (Fix 3): post-mortems deferred for venue outcomes
        # while the bot was down finalize at startup too.
        await self._resolve_pending_learning()
        # Anchor the daily-summary cadence for watchers (the full summary
        # for a day is emitted again when the UTC date rolls over).
        self.reporter.daily_summary(
            date=self._day_date, windows_traded=self._day_windows,
            wins=self._day_wins, pnl=self._day_pnl, cumulative_pnl=self._cum_pnl)
        try:
            while True:
                today = time.strftime("%Y-%m-%d", time.gmtime())
                if today != self._day_date:
                    self.reporter.daily_summary(
                        date=self._day_date, windows_traded=self._day_windows,
                        wins=self._day_wins, pnl=self._day_pnl,
                        cumulative_pnl=self._cum_pnl)
                    self._day_date = today
                    if self._entries_halt_date is not None \
                            and self._entries_halt_date != today:
                        # The halt was date-scoped; the new day
                        # starts unhalted.
                        self.reporter.set_status(entries_halted=False,
                                                 halt_reason=None)
                    if self.cfg.dry_run:
                        self._day_windows = 0
                        self._day_wins = 0
                        self._day_pnl = 0.0
                    else:
                        # Day figures re-derive from booked finals
                        # (the new date has none yet -> zeros).
                        self._sync_ledger_from_booked()
                    self._save_state()
                if self.window is None:
                    if not await self._setup_window():
                        if self._discovery_ok is not False:
                            self._discovery_ok = False
                            self.reporter.discovery_status(
                                ok=False,
                                detail=getattr(
                                    self, "_discovery_detail",
                                    "no active BTC 15m window from Gamma"))
                        await asyncio.sleep(5)
                        continue
                    if self._discovery_ok is not True:
                        self._discovery_ok = True
                        self.reporter.discovery_status(
                            ok=True, detail=f"window {self.window.slug} active")
                now = time.time()
                if now >= self.window.window_end_ts:
                    latest = self.spot_feed.latest()
                    await self._roll_window(latest[0] if latest else None)
                    continue
                await self._tick(now)
                await asyncio.sleep(self.cfg.eval_interval_seconds)
        except asyncio.CancelledError:
            log.info("Bot stopping (cancelled)")
            raise
        finally:
            await self.book_feed.stop()
            await self.spot_feed.stop()
            for task in self._tasks:
                task.cancel()
            self.recorder.stop()
            try:
                await self.tape.stop()
            except Exception as exc:
                log.warning("Tape stop failed: %s", exc)

    async def _latency_ping_loop(self) -> None:
        """Periodic read-only latency probe: when no venue call has
        been timed within LATENCY_PING_SECONDS, ping the adapter
        (balances read) — keeps the rolling RTT stats honest for the
        entry gate and the pooled connection warm. No-ops for
        adapters without latency support (dry-run, test stubs)."""
        tracker = getattr(self.adapter, "latency", None)
        ping = getattr(self.adapter, "ping", None)
        if tracker is None or ping is None:
            return
        while True:
            await asyncio.sleep(self.cfg.latency_ping_seconds)
            age = tracker.last_sample_age()
            if age is None or age >= self.cfg.latency_ping_seconds:
                await ping()

    def _emit_confidence_skip(self) -> None:
        """Turn the strategy's confidence-floor skip record (set by
        the evaluate() call that just returned no signal) into a
        countable entry_skip_confidence event. Deduped per (slug,
        leg, 30 s bucket) — evaluate() runs several times a second,
        and one event per bucket keeps the stream auditable without
        flooding it; the exact fair/ask/edge ride on the event, and
        the same reason text surfaces in the periodic tick summary's
        skip= field."""
        info = self.strategy.last_confidence_skip
        if not info or self.window is None:
            return
        key = (f"{info['slug']}:{info['leg']}:"
               f"{int(time.time() // 30)}")
        if key == self._last_confidence_skip_key:
            return
        self._last_confidence_skip_key = key
        self.reporter.entry_skip_confidence(
            slug=info["slug"], leg=info["leg"],
            fair_value=info["fair_value"],
            fair_value_raw=info.get("fair_value_raw"),
            floor=info["floor"],
            ask_price=info["ask_price"], edge_cents=info["edge_cents"])
        log.info("CONFIDENCE SKIP %s: fair %.3f (raw %.3f) < floor %.2f "
                 "(ask %.3f, would-be edge %.1fc) — no entry",
                 info["leg"], info["fair_value"],
                 info.get("fair_value_raw") or info["fair_value"],
                 info["floor"], info["ask_price"], info["edge_cents"])

    def _books_for_window(self):
        """The books the strategy prices from (Phase 2, item 5):
        the Polymarket US venue's own book for the current market
        when it is fresh (<= US_BOOK_STALE_SECONDS), per leg;
        otherwise the global CLOB book. Falling back is LOUD —
        a throttled error log per window plus the status field —
        because trading the US venue off a stand-in book is a
        degraded mode, never a silent one."""
        assert self.window is not None
        up = self.book_cache.get(self.window.up_token_id)
        down = self.book_cache.get(self.window.down_token_id)
        source = "global"
        us_ages = {"up_age": float("inf"), "down_age": float("inf")}
        if self.us_book_cache is not None:
            stale = self.cfg.us_book_stale_seconds
            u = self.us_book_cache.get(self.window.up_token_id)
            d = self.us_book_cache.get(self.window.down_token_id)
            if u is not None:
                us_ages["up_age"] = u.age_seconds()
            if d is not None:
                us_ages["down_age"] = d.age_seconds()
            us_legs = 0
            if u is not None and u.age_seconds() <= stale \
                    and (u.best_ask() is not None
                         or u.best_bid() is not None):
                up = u
                us_legs += 1
            if d is not None and d.age_seconds() <= stale \
                    and (d.best_ask() is not None
                         or d.best_bid() is not None):
                down = d
                us_legs += 1
            source = ("us" if us_legs == 2
                      else "mixed" if us_legs == 1 else "global")
        # Phase 2 entry gates (2.1-2.3) read this on every BUY.
        self._books_meta = {"source": source, **us_ages}
        if source != "us":
            key = (f"{self.window.slug}:{source}:"
                   f"{int(time.time() // 30)}")
            if key != self._us_book_degraded_key:
                self._us_book_degraded_key = key
                log.error("US BOOK DEGRADED: source=%s — pricing "
                          "from the global fallback book for "
                          "window %s (US feed %s)",
                          source, self.window.slug,
                          "stale/unavailable")
        if source != self._book_source:
            self._book_source = source
            self.reporter.set_status(book_source=source)
        return up, down

    def _emit_cost_skip(self) -> None:
        """Turn the strategy's fee-aware cost-floor skip record into
        a countable entry_skip_cost event (deduped per window/leg/
        30 s bucket, mirroring _emit_confidence_skip)."""
        info = self.strategy.last_cost_skip
        if not info or self.window is None:
            return
        key = (f"{info['slug']}:{info['leg']}:"
               f"{int(time.time() // 30)}")
        if key == self._cost_skip_key:
            return
        self._cost_skip_key = key
        self.reporter.emit(
            "entry_skip_cost", slug=info["slug"], leg=info["leg"],
            edge_cents=info["edge_cents"],
            greed_margin_cents=info["greed_margin_cents"],
            cost_floor_cents=info["cost_floor_cents"],
            entry_fee_cents=info["entry_fee_cents"],
            exit_fee_cents=info["exit_fee_cents"],
            slippage_buffer_cents=info["slippage_buffer_cents"],
            required_margin_cents=info["required_margin_cents"])
        log.info("COST SKIP %s: edge %.2fc < fee-aware floor %.2fc "
                 "(fees %.2fc + %.2fc + buffer %.2fc) — no entry",
                 info["leg"], info["edge_cents"],
                 info["cost_floor_cents"], info["entry_fee_cents"],
                 info["exit_fee_cents"],
                 info["slippage_buffer_cents"])

    async def _tick(self, now: float) -> None:
        assert self.window is not None
        latest = self.spot_feed.latest()
        if latest is None:
            return
        spot, _ = latest
        sigma = self.spot_feed.sigma_per_second()
        self.scaler.observe_vol(sigma)
        momentum_z = self.spot_feed.momentum_z(self.cfg.momentum_lookback_seconds)
        # Fee-aware margin: refresh the cost floor's slippage buffer
        # from the rolling adverse-slippage telemetry each tick.
        self.strategy.slippage_buffer_cents = \
            self.slippage.buffer_cents(self.cfg)

        up_book, down_book = self._books_for_window()

        # Stale-data guard for NEW entries (exits still evaluated by strategy
        # only when we call it — we skip the whole tick when spot is stale,
        # since fair value itself would be unreliable).
        if self.spot_feed.age_seconds() > 3.0:
            if now - self._last_summary_ts > self.cfg.summary_log_seconds:
                log.warning("Spot feed stale (%.1fs); holding", self.spot_feed.age_seconds())
                self._last_summary_ts = now
            return

        if self._venue_blocked:
            # Fail-closed window: venue truth was unverifiable at
            # setup, so no trading on local state alone.
            if now - self._last_summary_ts > self.cfg.summary_log_seconds:
                log.error("Window blocked (venue position unverifiable); "
                          "not trading")
                self._last_summary_ts = now
            return

        balance = await self._balance()
        signal = self.strategy.evaluate(
            now_ts=now, window=self.window, up_book=up_book, down_book=down_book,
            spot=spot, sigma_per_sec=sigma, momentum_z=momentum_z,
            balance_usdc=balance,
        )
        if signal is not None:
            # Risk-reward override: evaluate (and possibly re-size) every
            # contemplated entry before it is executed. The latency
            # assessment is attached FIRST: the override keys off the
            # latency-adjusted expected return when one exists.
            if signal.kind == "BUY":
                signal.latency = self._latency_assessment(signal, spot, sigma)
                self._apply_rr_override(signal, balance)
            # Learning: remember the FIRST exit signal the model produced
            # for the open position (counterfactual exit point).
            if (signal.kind == "SELL" and self.strategy.position is not None
                    and self._first_exit_signal is None):
                self._first_exit_signal = {
                    "ts": now, "reason": _classify_exit_reason(signal.reason),
                    "reason_detail": signal.reason,
                    "price": signal.limit_price,
                    "exit_rule": signal.exit_rule,
                }
            try:
                await self._execute(signal, spot)
            except Exception as exc:
                log.error("Execution failed for %s: %s", signal.kind, exc)
                self.reporter.error(source="execution",
                                    message=f"{signal.kind} {signal.label}: {exc}")
        else:
            if self.strategy.last_skip_reason != self._last_skip_logged:
                self._last_skip_logged = self.strategy.last_skip_reason
            self._emit_confidence_skip()
            self._emit_cost_skip()

        # C1 stale-quote module (shadow/probe): evaluated after
        # the strategy's own signal handling, so a strategy order
        # this tick paces C1 through its position / open-order
        # checks. The early returns above (stale spot,
        # venue-blocked window) skip C1 too — it inherits the
        # bot's fail-closed guards.
        try:
            await self.c1.on_tick()
        except Exception as exc:
            log.error("C1 module error: %s", exc)

        # Periodic summary + greed-state change logging.
        if now - self._last_summary_ts >= self.cfg.summary_log_seconds:
            self._last_summary_ts = now
            self._log_summary(spot, sigma, momentum_z, balance)

    def _log_summary(self, spot: float, sigma: float, momentum_z: float, balance: float) -> None:
        assert self.window is not None
        from strategy import fair_prob_up

        tau = self.window.seconds_remaining()
        strike = self.window.strike or 0.0
        fair = fair_prob_up(spot, strike, sigma, max(tau, 0.0)) if strike else 0.5
        up_book, down_book = self._books_for_window()
        up_ask = up_book.best_ask() if up_book else None
        down_ask = down_book.best_ask() if down_book else None
        pos = self.strategy.position
        pos_txt = (f"{pos.label} {pos.shares:.2f} sh @ {pos.entry_price:.3f}"
                   if pos else "flat")
        log.info(
            "tick spot=%.2f strike=%.2f tau=%3.0fs fair_up=%.3f up_ask=%s down_ask=%s "
            "sigma=%.2e mom_z=%+.2f bal=$%.2f pos=%s skip=%s",
            spot, strike, tau, fair,
            f"{up_ask[0]:.3f}" if up_ask else "-",
            f"{down_ask[0]:.3f}" if down_ask else "-",
            sigma, momentum_z, balance, pos_txt,
            self.strategy.last_skip_reason or "-",
        )
        tracker = getattr(self.adapter, "latency", None)
        self.reporter.tick_status(
            cash=balance,
            position=({"label": pos.label, "shares": round(pos.shares, 2),
                       "entry_price": pos.entry_price} if pos else None),
            window_end_ts=self.window.window_end_ts,
            latency=tracker.stats() if tracker is not None else None,
        )
