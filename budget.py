"""budget.py -- the live-budget counter, extracted from bot.py in the Release 1 monolith split.

BudgetCounter owns the $1,000 training-budget stop's accounting: load/save of live_budget_state.json, the counted-market tally, booking hooks, status publication, and the counter-vs-venue drift check. Method bodies are verbatim from Bot (one adapted line: _venue_slug_start_ts calls Reconciler._gamma_epoch directly instead of Bot._gamma_epoch, so no component imports bot.py). State lives on the host Bot (see components.py); Bot keeps same-named delegating methods."""

from __future__ import annotations


import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional

from components import HostComponent
from discovery import WINDOW_SECONDS
from reconcile import Reconciler

log = logging.getLogger("bot")

# ------------------------------------- $1,000 training-budget stop
# ACCOUNTING DEFINITION (2026-12-08): the budget tally is the sum
# of VENUE-FINAL P/L over every market booked through
# _book_window (window-close finals from the venue positions row,
# venue-final corrections of provisionals, and startup-reconcile
# bookings from venue resolution activities / trade cash flows)
# whose window START is at or after the START of the window
# containing LIVE_BUDGET_ANCHOR_TS (the Dec-7 live flip,
# 2026-12-08T03:31:00Z -> anchor window start 03:30:00Z). It is
# deliberately NOT the ledger cumulative (_cum_pnl): that figure
# is re-anchored PRIOR venue activity spanning pre-flip history.
# A market counts exactly once, when its venue final books;
# provisional (spot-estimated) windows never count. Known lag:
# a fully-exited market books at window close or the next
# startup reconcile, a residual market when the venue final
# lands — the tally can trail the venue balance by the unbooked
# backlog, never lead it. Venue finals are market-level
# (ACCOUNT-level on this shared account), so since the
# 2026-12-08 fixpack every booking that originates from a
# venue scan is order-ID attributed first (see
# _finals_attribution): only the bot's own flow books, manual
# flow in the same market is quarantined, and the budget
# load path drops finals-origin counted entries that carry
# no bot-order evidence.

class BudgetCounter(HostComponent):
    @property
    def _budget_path(self) -> str:
        return os.path.join(os.path.dirname(self._state_path),
                            "live_budget_state.json")

    @staticmethod
    def _venue_slug_start_ts(slug: Optional[str]) -> Optional[float]:
        """Window start epoch for a venue slug
        (cpc-btc-updown-15m-2026-12-08-1745z) or a Gamma slug
        (btc-updown-15m-<epoch>); None when unparseable."""
        parts = (slug or "").split("-")
        for i in range(len(parts) - 3):
            if (len(parts[i]) == 4 and parts[i].isdigit()
                    and len(parts[i + 1]) == 2 and parts[i + 1].isdigit()
                    and len(parts[i + 2]) == 2 and parts[i + 2].isdigit()):
                hm = parts[i + 3].rstrip("z")
                if len(hm) == 4 and hm.isdigit():
                    try:
                        return datetime(
                            int(parts[i]), int(parts[i + 1]),
                            int(parts[i + 2]), int(hm[:2]),
                            int(hm[2:]),
                            tzinfo=timezone.utc).timestamp()
                    except ValueError:
                        return None
        epoch = Reconciler._gamma_epoch(slug)
        return float(epoch) if epoch is not None else None

    def _budget_anchor_window_start(self) -> float:
        anchor = float(self.cfg.live_budget_anchor_ts)
        return (anchor // WINDOW_SECONDS) * WINDOW_SECONDS

    def _load_budget_state(self) -> None:
        """Load (or create + seed) the budget-stop state file.
        Seeding reconciles `counted` against the restored
        _booked_windows on EVERY load, so a deploy or a hand-written
        state file can never undercount markets that already booked:
        any booked market at/after the anchor window that is not yet
        counted is counted now. A file whose anchor differs from the
        configured anchor is a NEW budget epoch: counted resets."""
        if self.cfg.dry_run or not self.cfg.live_budget_stop_enabled:
            return
        data: Optional[dict] = None
        if os.path.exists(self._budget_path):
            try:
                with open(self._budget_path, encoding="utf-8") as fh:
                    data = json.load(fh)
            except (OSError, json.JSONDecodeError) as exc:
                log.error("Budget state unreadable (%s): %s — "
                          "rebuilding from booked finals", exc,
                          self._budget_path)
                data = None
        if data is None or float(data.get("anchor_ts") or 0.0) \
                != float(self.cfg.live_budget_anchor_ts):
            if data is not None:
                log.error("Budget anchor changed (%s -> %s): counted "
                          "tally resets for the new budget epoch",
                          data.get("anchor_ts"),
                          self.cfg.live_budget_anchor_ts)
            data = {
                "anchor_ts": float(self.cfg.live_budget_anchor_ts),
                "anchor_balance_usdc": float(
                    self.cfg.live_budget_anchor_balance_usdc),
                "budget_usdc": float(self.cfg.live_budget_stop_usdc),
                "counted": {}, "triggered": False,
                "triggered_ts": None,
            }
        counted = dict(data.get("counted") or {})
        floor = self._budget_anchor_window_start()
        for slug, entry in self._booked_windows.items():
            if slug in counted:
                continue
            wstart = self._venue_slug_start_ts(slug)
            if wstart is not None and wstart >= floor:
                counted[slug] = round(
                    float(entry.get("pnl") or 0.0), 4)
        # ORDER-ID ATTRIBUTION FILTER (2026-12-08 fixpack): a counted
        # market whose booking came from the venue-finals pass (the
        # account-level resolution scan — source "reanchor", or a
        # legacy entry with no recorded source) and which has NO
        # bot-order evidence — the market is absent from the bot's
        # own entry/exit event stream and no journaled order for it
        # ever filled — is not the bot's money: it is unattributed
        # account activity (on 2026-12-08 a +$70.00 MANUAL trade of
        # The operator's was counted this way, moving the tally from the
        # bot-only -79.21 to -7.25). Drop it from the tally AND from
        # the booked ledger (so the seeding above can never re-add
        # it), quarantine it for the record, and say so loudly.
        # Bookings from the bot's own paths (window_close,
        # venue_final_correction, startup_reconcile_trades) are
        # self-evidencing and never filtered here; corroboration
        # that keeps a finals-origin entry is listed below (event
        # stream, filled journal order, anchor baseline list).
        traded_slugs = self._traded_venue_slugs()
        journal_filled = {
            entry.get("venue_slug") for entry in
            self._order_journal.values()
            if entry.get("status") in ("filled", "partial")
            and entry.get("venue_slug")}
        # The ledger anchor's baseline market list is also state
        # evidence: those markets were venue-verified when the
        # one-time reanchor migration seeded them (they predate
        # the journal and may predate the surviving event stream).
        anchor_markets = set(
            (self._ledger_anchor or {}).get("markets") or [])
        dropped: dict[str, float] = {}
        for slug in sorted(counted):
            entry = self._booked_windows.get(slug) or {}
            if entry.get("source") not in (None, "reanchor"):
                continue
            if slug in traded_slugs or slug in journal_filled \
                    or slug in anchor_markets:
                continue
            dropped[slug] = counted.pop(slug)
            self._booked_windows.pop(slug, None)
        if dropped:
            self._sync_ledger_from_booked()
            for slug, amount in sorted(dropped.items()):
                log.error("Budget attribution filter: DROPPED "
                          "counted market %s (%+.4f) — venue-finals "
                          "booking with no bot-order evidence "
                          "(unattributed account activity, NOT the "
                          "bot's P/L); removed from the tally and "
                          "the ledger", slug, amount)
                self.reporter.emit(
                    "unattributed_booking_dropped", slug=slug,
                    pnl_usdc=round(float(amount), 4),
                    source="budget_load_filter")
                self._quarantine_activity(
                    slug, float(amount),
                    reason="unattributed_final_no_bot_fills")
            self._save_state()
        data["counted"] = counted
        self._budget_state = data
        self._budget_triggered = bool(data.get("triggered"))
        self._save_budget_state()
        self._publish_budget_status()
        log.info("Budget stop: anchor %s (window start %s), counted "
                 "%d market(s), cumulative live P/L %+.4f of "
                 "-%.2f stop, triggered=%s",
                 datetime.fromtimestamp(
                     float(data["anchor_ts"]),
                     timezone.utc).isoformat(),
                 datetime.fromtimestamp(
                     floor, timezone.utc).isoformat(),
                 len(counted), self._budget_cumulative(),
                 float(data["budget_usdc"]), self._budget_triggered)
        if self._budget_triggered:
            log.error("Budget stop ALREADY TRIGGERED (state file): "
                      "live entries stay refused; exits and "
                      "settlement handling continue. Reset %s by "
                      "hand to resume.", self._budget_path)

    def _save_budget_state(self) -> None:
        if self._budget_state is None:
            return
        tmp = self._budget_path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(self._budget_state, fh, indent=2)
            os.replace(tmp, self._budget_path)
        except OSError as exc:
            log.error("Budget state: could not persist %s: %s",
                      self._budget_path, exc)

    def _budget_cumulative(self) -> float:
        if not self._budget_state:
            return 0.0
        return round(sum(float(v) for v in
                         (self._budget_state.get("counted")
                          or {}).values()), 4)

    def _publish_budget_status(self) -> None:
        """status.json surface: the flip anchor and the current
        cumulative live tally are always readable there."""
        if self._budget_state is None:
            return
        cum = self._budget_cumulative()
        budget = float(self._budget_state.get("budget_usdc")
                       or self.cfg.live_budget_stop_usdc)
        self.reporter.set_status(
            live_budget_anchor_ts=float(
                self._budget_state.get("anchor_ts") or 0.0),
            live_budget_anchor_balance_usdc=float(
                self._budget_state.get("anchor_balance_usdc") or 0.0),
            live_budget_stop_usdc=budget,
            live_budget_cumulative_pnl_usdc=cum,
            live_budget_remaining_usdc=round(budget + cum, 4),
            live_budget_counted_markets=len(
                self._budget_state.get("counted") or {}),
            live_budget_triggered=self._budget_triggered,
            budget_stop_active=self._budget_triggered)

    def _budget_on_booking(self, venue_slug: str, pnl: float) -> None:
        """_book_window hook: count a newly booked venue final
        toward the budget tally and fire the stop on the crossing
        booking. Exactly-once per slug (the counted dict is the
        record); pre-anchor markets never count."""
        if self.cfg.dry_run or not self.cfg.live_budget_stop_enabled \
                or self._budget_state is None:
            return
        counted = self._budget_state.setdefault("counted", {})
        if venue_slug in counted:
            return
        wstart = self._venue_slug_start_ts(venue_slug)
        if wstart is None or wstart < self._budget_anchor_window_start():
            return
        counted[venue_slug] = round(float(pnl), 4)
        cum = self._budget_cumulative()
        budget = float(self._budget_state.get("budget_usdc")
                       or self.cfg.live_budget_stop_usdc)
        crossed = not self._budget_triggered and cum <= -budget
        if crossed:
            self._budget_triggered = True
            self._budget_state["triggered"] = True
            self._budget_state["triggered_ts"] = time.time()
        self._save_budget_state()
        self._publish_budget_status()
        if crossed:
            log.error("BUDGET STOP TRIGGERED: cumulative live P/L "
                      "%+.4f reached the -%.2f training-budget stop "
                      "(anchor %s, balance at flip $%.2f, %d markets "
                      "counted; crossing booking %s %+.4f). The bot "
                      "flips ITSELF to paper behavior in-process: "
                      "live entries stop; exits and settlement "
                      "handling continue.",
                      cum, budget,
                      datetime.fromtimestamp(
                          float(self._budget_state["anchor_ts"]),
                          timezone.utc).isoformat(),
                      float(self._budget_state.get(
                          "anchor_balance_usdc") or 0.0),
                      len(counted), venue_slug, pnl)
            self.reporter.error(
                source="budget_stop",
                message=(f"training-budget stop triggered: "
                         f"cumulative live P/L {cum:+.2f} <= "
                         f"-{budget:.2f} from the live flip; live "
                         f"entries stopped in-process (paper "
                         f"behavior), exits/settlement continue"))
            self.reporter.emit(
                "budget_stop_triggered",
                anchor_ts=float(self._budget_state["anchor_ts"]),
                anchor_balance_usdc=float(
                    self._budget_state.get("anchor_balance_usdc")
                    or 0.0),
                budget_usdc=budget,
                cumulative_live_pnl_usdc=cum,
                counted_markets=len(counted),
                crossing_slug=venue_slug,
                crossing_pnl_usdc=round(float(pnl), 4),
                mode="live")

    def _budget_stopped(self) -> bool:
        return (not self.cfg.dry_run
                and self.cfg.live_budget_stop_enabled
                and self._budget_triggered)

    async def _check_budget_drift(self) -> None:
        """BUDGET DRIFT ALARM (2026-12-08 fixpack): compare the
        budget counter's IMPLIED balance (anchor balance +
        cumulative counted P/L) against a fresh venue balance read.

        The operator trades manually on this same account, so drift is
        EXPECTED — it is not an error and NEVER halts anything. The
        alarm exists so a counter that silently absorbs (or loses)
        money is seen within one cadence instead of at the next
        manual balance check: beyond BUDGET_DRIFT_THRESHOLD_USDC it
        emits a loud budget_drift_alert event carrying the drift,
        the quarantined-activity total since the anchor (the part
        of the drift unattributed/manual activity explains), and
        the unexplained remainder. Status fields are published on
        every check, alert or not. Balance-read failure skips the
        check silently (the reconcile stats already count venue
        read failures)."""
        if self.cfg.dry_run or self._budget_state is None:
            return
        getter = getattr(self.adapter, "get_available_balance", None)
        if getter is None:
            return
        try:
            balance = await getter()
        except Exception as exc:
            log.error("Budget drift check: balance read raised: %s",
                      exc)
            return
        if balance is None:
            return
        anchor_balance = float(
            self._budget_state.get("anchor_balance_usdc") or 0.0)
        anchor_ts = float(self._budget_state.get("anchor_ts") or 0.0)
        cumulative = self._budget_cumulative()
        implied = round(anchor_balance + cumulative, 4)
        drift = round(float(balance) - implied, 4)
        quarantined = self._quarantined_total_since(anchor_ts)
        unexplained = round(drift - quarantined, 4)
        threshold = float(self.cfg.budget_drift_threshold_usdc)
        self.reporter.set_status(
            budget_drift_usdc=drift,
            budget_drift_implied_balance_usdc=implied,
            budget_drift_venue_balance_usdc=round(float(balance), 4),
            budget_drift_quarantined_usdc=quarantined,
            budget_drift_unexplained_usdc=unexplained,
            budget_drift_checked_ts=time.time())
        if abs(drift) > threshold:
            explained = abs(unexplained) <= threshold
            log.error("BUDGET DRIFT ALERT: venue balance %.2f vs "
                      "counter-implied %.2f (anchor %.2f + counted "
                      "%+.4f) — drift %+.2f; quarantined activity "
                      "since anchor %+.2f explains %s; unexplained "
                      "%+.2f. Informational only — no halt.",
                      float(balance), implied, anchor_balance,
                      cumulative, drift, quarantined,
                      "it" if explained else "only part of it",
                      unexplained)
            self.reporter.emit(
                "budget_drift_alert",
                drift_usdc=drift,
                venue_balance_usdc=round(float(balance), 4),
                implied_balance_usdc=implied,
                anchor_balance_usdc=anchor_balance,
                cumulative_pnl_usdc=cumulative,
                quarantined_since_anchor_usdc=quarantined,
                unexplained_usdc=unexplained,
                explained_by_quarantine=explained,
                threshold_usdc=threshold)
