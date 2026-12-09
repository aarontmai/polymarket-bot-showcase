"""
reporting.py — Trackable, machine-readable reporting for the bot.

The operator (via Muse) watches the bot through two files under `reports/`:

  * `events.jsonl` — append-only event stream, ONE JSON object per line.
    Every significant event is recorded: window opens/closes, entries,
    exits, order cancels, feed/discovery status changes, auth checks,
    errors, and a daily summary. A watcher can simply tail this file.

  * `status.json` — a single JSON object, overwritten atomically on
    every change: mode, current window + time remaining, open position,
    simulated cash, cumulative P/L, windows traded, wins, feed mode,
    adapter status, last-event timestamp. Safe to poll at any rate.

Event schema (common fields on every line):
    {"ts": <ISO-8601 UTC>, "epoch": <float>, "event": <type>, ...payload}

Event types and their payloads:
    window_open      {slug, title, strike, strike_source, start, end,
                      tick_size, min_order_size}
    window_close     {slug, result, window_pnl_usdc, cumulative_pnl_usdc}
                      result: settlement_win | settlement_loss | win |
                              loss | flat
    entry            {slug, leg (UP|DOWN), side: "buy", price, shares,
                      fair_value, edge_cents, kelly_fraction,
                      kelly_multiplier, greed: {margin_factor,
                      effective_margin_cents, kelly_multiplier,
                      tp_premium_cents}}
    exit             {slug, leg, reason (take_profit|take_profit_early|
                      stop_loss|force_close|settlement|exit), price,
                      shares, pnl_usdc, return_at_exit,
                      remaining_edge_cents (the last two only on
                      take_profit_early exits)}
    order_cancel     {slug, order_id, filled_shares, context}
    feed_status      {feed (spot|book), state (ws|rest-fallback|
                      ws-retry|down), detail}
    discovery_status {ok, detail}
    auth_check       {ok, detail}        — success/failure ONLY; never
                                            any credential material
    entry_skip_latency {slug, leg, shadow, rtt stats, delay/drift
                      estimates, raw ER, adjusted ER, floor}
    entry_skip_confidence {slug, leg, fair_value, floor, ask_price,
                      edge_cents} — an entry blocked SOLELY by the
                      MIN_ENTRY_FAIR_VALUE confidence floor (the leg's
                      model fair value was below the floor); emitted
                      deduped per (slug, leg, 30s bucket) so the skips
                      are countable without flooding the stream
    gateway_block    {slug, kind (entry_lock|pending_order|
                      turnover_cap|reentry_cooldown|round_trip_cap|
                      capital_envelope|direction_flip|capture_reentry|
                      post_stop_reentry|late_window), reason} — the
                      last three are the entry-discipline guards,
                      enforced in live AND dry-run and reported once
                      per (window, kind, leg); each also appends an
                      entry_discipline_block record to learning.jsonl
    venue_position_adopted {slug, source, venue net/avg_px/cost,
                      previous local state}
    ledger_reanchored {old {cum_pnl, day_pnl, windows_traded, wins},
                      new_baseline {cum_pnl, day_pnl, windows_traded,
                      wins}, markets {venue_slug: pnl}} — the legacy
                      local-fill-math ledger was discarded and the
                      live ledger re-based on venue finals (see
                      state.py); emitted once, when the anchor is set
    settlement_corrected {slug, provisional_estimate, spot_outcome,
                      final_pnl_usdc, delta_usdc} — a live window
                      that closed as a spot-based PROVISIONAL
                      settlement (window_close/exit events flagged
                      provisional: true, figures unbooked) has been
                      replaced by the venue's official final in the
                      ledger (H-20261123-2)
    error            {source, message}
    daily_summary    {date, windows_traded, wins, pnl_usdc,
                      cumulative_pnl_usdc}

Rotation: events.jsonl is append-only and grows ~a few MB per week of
dry-run at current verbosity; no rotation is implemented yet (see
README "Reporting & tracking").
"""

from __future__ import annotations

import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional

log = logging.getLogger("reporting")

REPORTS_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), "reports")


def _iso(ts: Optional[float] = None) -> str:
    return datetime.fromtimestamp(
        time.time() if ts is None else ts, tz=timezone.utc
    ).isoformat()


class Reporter:
    def __init__(self, reports_dir: str = REPORTS_DIR):
        self.dir = reports_dir
        os.makedirs(self.dir, exist_ok=True)
        self.events_path = os.path.join(self.dir, "events.jsonl")
        self.status_path = os.path.join(self.dir, "status.json")
        self.status: dict = {
            "mode": "dry_run",
            "adapter_status": "dry-run (simulated)",
            "current_window": None,
            "open_position": None,
            "simulated_cash": None,
            "cumulative_pnl_usdc": 0.0,
            # Where the P/L figures come from: "venue" (live ledger
            # booked from Polymarket US positions/resolutions — the
            # numbers are the venue's) or "simulated" (dry-run).
            "ledger_source": "simulated",
            "windows_traded": 0,
            "wins": 0,
            "feed_mode": {"spot": "down", "book": "down"},
            "last_event_ts": None,
            "updated_ts": _iso(),
        }
        self._write_status()

    # -- core ------------------------------------------------------------------
    def emit(self, event: str, **payload) -> None:
        now = time.time()
        record = {"ts": _iso(now), "epoch": now, "event": event}
        record.update(payload)
        try:
            with open(self.events_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(record, default=str) + "\n")
        except OSError as exc:
            log.error("reporting: could not append event %s: %s", event, exc)
        self.status["last_event_ts"] = _iso(now)
        self._write_status()

    def _write_status(self) -> None:
        self.status["updated_ts"] = _iso()
        tmp = self.status_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(self.status, fh, indent=2, default=str)
            os.replace(tmp, self.status_path)
        except OSError as exc:
            log.error("reporting: could not write status.json: %s", exc)

    def set_status(self, **fields) -> None:
        self.status.update(fields)
        self._write_status()

    # -- typed event helpers -----------------------------------------------------
    def window_open(self, *, slug: str, title: str, strike: Optional[float],
                    strike_source: str, start_ts: float, end_ts: float,
                    tick_size: float, min_order_size: float) -> None:
        self.status["current_window"] = {
            "slug": slug,
            "strike": strike,
            "strike_source": strike_source,
            "start": _iso(start_ts),
            "end": _iso(end_ts),
            "seconds_remaining": max(0.0, end_ts - time.time()),
        }
        self.emit("window_open", slug=slug, title=title, strike=strike,
                  strike_source=strike_source, start=_iso(start_ts),
                  end=_iso(end_ts), tick_size=tick_size,
                  min_order_size=min_order_size)

    def window_close(self, *, slug: str, result: str, window_pnl: float,
                     cumulative_pnl: float, windows_traded: int,
                     wins: int, outcome: Optional[str] = None,
                     final_spot: Optional[float] = None,
                     strike: Optional[float] = None,
                     recovered: bool = False,
                     provisional: bool = False) -> None:
        self.status["current_window"] = None
        self.status["open_position"] = None
        self.status["cumulative_pnl_usdc"] = round(cumulative_pnl, 4)
        self.status["windows_traded"] = windows_traded
        self.status["wins"] = wins
        # outcome/final_spot/strike ride along so the learning pipeline
        # (and any watcher) can compute counterfactuals from the stream
        # alone: outcome is the winning leg ("UP"|"DOWN") when known.
        # recovered=True marks a booking made by the startup settlement
        # recovery (the window closed while the bot was down and was
        # booked from the published resolution), so reports can tell
        # recovered bookings from live ones.
        # provisional=True marks a LIVE settlement whose figures are
        # the bot's spot-based estimate, recorded before the venue's
        # official final was published (H-20261123-2): the estimate
        # is NOT in the venue-anchored ledger and is replaced by the
        # venue final (settlement_corrected event) when it lands.
        payload: dict = {}
        if recovered:
            payload["recovered"] = True
        if provisional:
            payload["provisional"] = True
        self.emit("window_close", slug=slug, result=result,
                  window_pnl_usdc=round(window_pnl, 4),
                  cumulative_pnl_usdc=round(cumulative_pnl, 4),
                  outcome=outcome, final_spot=final_spot, strike=strike,
                  **payload)

    def learning(self, record: dict) -> None:
        """Append one post-mortem record to reports/learning.jsonl.

        Record shape (built by bot.py): window/leg identifiers, entry
        context (fair value, edge, Kelly inputs, greed state, spot vs
        strike, tau, ask at signal), exit context (reason, price,
        realized P/L), and window-close counterfactuals (P/L if held to
        settlement, P/L at the model's first exit signal, entry
        slippage, fair-value calibration flag). This dataset feeds
        later model calibration — completeness over brevity."""
        path = os.path.join(self.dir, "learning.jsonl")
        rec = {"ts": _iso(), "epoch": time.time(), "record": "trade_postmortem"}
        rec.update(record)
        try:
            with open(path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(rec, default=str) + "\n")
        except OSError as exc:
            log.error("reporting: could not append learning record: %s", exc)

    def entry(self, *, slug: str, leg: str, price: float, shares: float,
              fair_value: float, edge_cents: float,
              kelly_fraction: Optional[float],
              kelly_multiplier: Optional[float], greed: Optional[dict],
              rr_override: Optional[dict] = None,
              fair_value_raw: Optional[float] = None) -> None:
        # rr_override: the risk-reward override evaluation for this
        # entry (expected return, threshold, fired, applied, cap used)
        # — logged on EVERY entry, fired or not.
        # fair_value_raw: the model's RAW fair before the 2026-10-20
        # recalibration shrink; fair_value is the calibrated value the
        # strategy actually used. Both are recorded so calibration
        # can be tracked pre/post the fix.
        self.emit("entry", slug=slug, leg=leg, side="buy",
                  price=round(price, 4), shares=round(shares, 2),
                  fair_value=round(fair_value, 4),
                  fair_value_raw=(round(fair_value_raw, 4)
                                  if fair_value_raw is not None else None),
                  edge_cents=round(edge_cents, 2),
                  kelly_fraction=(round(kelly_fraction, 4)
                                  if kelly_fraction is not None else None),
                  kelly_multiplier=kelly_multiplier, greed=greed,
                  rr_override=rr_override)

    def exit(self, *, slug: str, leg: str, reason: str, price: float,
             shares: float, pnl: float,
             return_at_exit: Optional[float] = None,
             remaining_edge_cents: Optional[float] = None,
             exit_rule: Optional[str] = None,
             fair_at_exit: Optional[float] = None,
             persistence_seconds: Optional[float] = None,
             threshold_used: Optional[float] = None,
             bid_at_exit: Optional[float] = None,
             entry_price: Optional[float] = None,
             recovered: bool = False,
             provisional: bool = False) -> None:
        # return_at_exit / remaining_edge_cents ride along on
        # take_profit_early exits (the figures that justified banking
        # early) so watchers and post-mortems can audit the decision.
        # The exit_rule block is the exit redesign's audit trail:
        # which rule fired (stop_loss | thesis_break | take_profit |
        # take_profit_early | force_close) and the inputs it fired
        # on — fair at exit, persistence seconds accumulated
        # (persisted rules), the threshold used, and bid vs entry.
        self.emit("exit", slug=slug, leg=leg, reason=reason,
                  price=round(price, 4), shares=round(shares, 2),
                  pnl_usdc=round(pnl, 4),
                  return_at_exit=(round(return_at_exit, 4)
                                  if return_at_exit is not None else None),
                  remaining_edge_cents=(round(remaining_edge_cents, 2)
                                        if remaining_edge_cents is not None
                                        else None),
                  exit_rule=exit_rule,
                  fair_at_exit=(round(fair_at_exit, 4)
                                if fair_at_exit is not None else None),
                  persistence_seconds=(round(persistence_seconds, 2)
                                       if persistence_seconds is not None
                                       else None),
                  threshold_used=(round(threshold_used, 4)
                                  if threshold_used is not None else None),
                  bid_at_exit=(round(bid_at_exit, 4)
                               if bid_at_exit is not None else None),
                  entry_price=(round(entry_price, 4)
                               if entry_price is not None else None),
                  **({"recovered": True} if recovered else {}),
                  **({"provisional": True} if provisional else {}))

    def order_cancel(self, *, slug: Optional[str], order_id: str,
                     filled_shares: float, context: str) -> None:
        self.emit("order_cancel", slug=slug, order_id=order_id,
                  filled_shares=round(filled_shares, 2), context=context)

    def feed_status(self, *, feed: str, state: str, detail: str = "") -> None:
        mode = self.status.get("feed_mode") or {}
        if mode.get(feed) != state:
            mode[feed] = state
            self.status["feed_mode"] = mode
        self.emit("feed_status", feed=feed, state=state, detail=detail)

    def discovery_status(self, *, ok: bool, detail: str = "") -> None:
        self.emit("discovery_status", ok=ok, detail=detail)

    def auth_check(self, *, ok: bool, detail: str = "") -> None:
        """Auth verification result ONLY — never credential values."""
        self.emit("auth_check", ok=ok, detail=detail)

    def error(self, *, source: str, message: str) -> None:
        self.emit("error", source=source, message=message[:500])

    def daily_summary(self, *, date: str, windows_traded: int, wins: int,
                      pnl: float, cumulative_pnl: float) -> None:
        self.emit("daily_summary", date=date, windows_traded=windows_traded,
                  wins=wins, pnl_usdc=round(pnl, 4),
                  cumulative_pnl_usdc=round(cumulative_pnl, 4))

    def tick_status(self, *, cash: Optional[float],
                    position: Optional[dict],
                    window_end_ts: Optional[float],
                    latency: Optional[dict] = None) -> None:
        """Refresh the volatile status fields (called on the bot's
        periodic summary tick; does NOT emit an event).

        `latency`: the adapter's LatencyTracker.snapshot() — surfaces
        api_rtt_median_ms / api_rtt_p95_ms in status.json so watchers
        can see venue network conditions at a glance."""
        if cash is not None:
            self.status["simulated_cash"] = round(cash, 2)
        self.status["open_position"] = position
        if latency is not None:
            self.status["api_rtt_median_ms"] = (
                round(latency["median_ms"], 1)
                if latency.get("median_ms") is not None else None)
            self.status["api_rtt_p95_ms"] = (
                round(latency["p95_ms"], 1)
                if latency.get("p95_ms") is not None else None)
            self.status["api_rtt_samples"] = latency.get("count", 0)
        cw = self.status.get("current_window")
        if cw is not None and window_end_ts is not None:
            cw["seconds_remaining"] = max(0.0, window_end_ts - time.time())
        self._write_status()

    def entry_skip_latency(self, *, slug: str, leg: str, assessment: dict,
                           shadow: bool) -> None:
        """A live entry skipped by the latency-adjusted entry gate
        (shadow=True in dry-run: computed and logged, never blocking).
        Carries ALL gate inputs: RTT stats, delay estimate, drift
        estimate, raw ER, adjusted ER, and the floor applied."""
        self.emit("entry_skip_latency", slug=slug, leg=leg, shadow=shadow,
                  **assessment)

    def entry_skip_confidence(self, *, slug: str, leg: str,
                              fair_value: float, floor: float,
                              ask_price: Optional[float],
                              edge_cents: float,
                              fair_value_raw: Optional[float] = None) -> None:
        """An entry blocked by the confidence floor: the contemplated
        leg's model fair value was below MIN_ENTRY_FAIR_VALUE, so no
        order was contemplated regardless of edge/Kelly/greed/override.
        Carries the would-be ask and edge so the cost of the floor
        (skipped edge) is auditable. fair_value is the CALIBRATED
        fair the floor compared against; fair_value_raw is the raw
        model value before the 2026-10-20 shrink."""
        self.emit("entry_skip_confidence", slug=slug, leg=leg,
                  fair_value=round(fair_value, 4),
                  fair_value_raw=(round(fair_value_raw, 4)
                                  if fair_value_raw is not None else None),
                  floor=floor,
                  ask_price=ask_price,
                  edge_cents=round(edge_cents, 2))

    def gateway_block(self, *, slug: Optional[str], kind: str,
                      reason: str) -> None:
        """An order refused by the execution gateway (entry lock /
        anti-churn turnover, cooldown, or round-trip caps / capital
        envelope / direction flip / entry discipline: capture
        re-entry, post-stop re-entry, late-window cutoff)."""
        self.emit("gateway_block", slug=slug, kind=kind, reason=reason[:500])

    def ledger_reanchored(self, *, old: dict, new_baseline: dict,
                          markets: dict) -> None:
        """The live ledger was re-anchored: the legacy local-fill-math
        figures (`old`) were discarded and the ledger re-based on
        venue finals (`new_baseline`, from the per-market finals in
        `markets`). Emitted once, when the anchor marker is written."""
        self.emit("ledger_reanchored", old=old,
                  new_baseline=new_baseline, markets=markets)

    def venue_adopted(self, *, slug: str, venue: dict,
                      previous: Optional[dict], source: str) -> None:
        """Venue-truth adoption: the strategy's working position was
        (re)set from portfolio.positions(). `previous` is the local
        cache state it replaced (None when they agreed or local was
        flat); `source` is window_setup | pre_entry | window_close."""
        self.emit("venue_position_adopted", slug=slug, source=source,
                  venue_net=round(float(venue.get("net") or 0.0), 4),
                  venue_avg_px=venue.get("avg_px"),
                  venue_cost=venue.get("cost"),
                  previous=previous)
