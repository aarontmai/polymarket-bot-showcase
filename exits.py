"""exits.py -- exit/cancel execution helpers, extracted from bot.py in the Release 1 monolith split.

ExitManager owns the cancel-verification path (Fix 2), the exit escalation ladder, unconfirmed-exit alerting, unverifiable-order freezing, and TTL cancels; _OpenOrderState and _classify_exit_reason also live here (bot.py re-exports both, so existing imports from bot are unchanged). Method bodies are verbatim from Bot. State lives on the host Bot (see components.py); Bot keeps same-named delegating methods."""

from __future__ import annotations


import asyncio
import logging
import time
from typing import Optional

from components import HostComponent
from execution import OrderResult
from strategy import Signal

log = logging.getLogger("bot")

class _OpenOrderState:
    def __init__(self, result: OrderResult, signal: Signal):
        self.order_id = result.order_id
        self.signal = signal
        # NOTE: fills already reported by place_limit_order are NOT yet
        # applied to the strategy — _execute applies them via
        # _apply_fill_delta(state, result.filled_shares, ...), which diffs
        # against this counter. Initializing it to result.filled_shares
        # (the original bug) made that delta 0 forever: the position never
        # opened, the strategy re-entered every tick, and the adapter
        # drained the simulated cash on duplicate fills.
        self.applied_filled = 0.0
        self.avg_price = result.avg_price
        # Phase 2 telemetry: when the order was placed (order-to-fill
        # latency is measured to the first fill application) and
        # whether a maker fill has already been counted for it.
        self.placed_ts = time.time()
        self.maker_counted = False

def _classify_exit_reason(reason_text: str) -> str:
    text = (reason_text or "").lower()
    # "take-profit-early" contains "take-profit" — test it first.
    if "take-profit-early" in text:
        return "take_profit_early"
    if "take-profit" in text:
        return "take_profit"
    if "thesis-break" in text:
        return "thesis_break"
    if "stop-loss" in text:
        return "stop_loss"
    if "force-close" in text:
        return "force_close"
    return "exit"

class ExitManager(HostComponent):
    # --------------------------------- cancel verification (Fix 2)
    def _venue_correct_cancel(self, order_id: str,
                              state: _OpenOrderState,
                              final: OrderResult,
                              venue: dict) -> Optional[OrderResult]:
        """Positions cross-check of a cancel read (venue-
        reconciliation spec, Fix 2): the venue positions record is
        authoritative for what we HOLD, so it can correct — or
        confirm — what a cancel read claims about an order's fills.

        The order's implied TOTAL fill follows from the position
        delta on its leg: local state already contains the order's
        APPLIED fills (state.applied_filled), so

            implied_total = applied + (venue_leg - local_leg)   BUY
            implied_total = applied + (local_leg - venue_leg)   SELL

        (one working order at a time — gateway pacing — makes the
        leg's unaccounted delta this order's). Returns:
          * a CORRECTED, confirmed OrderResult when the venue proves
            the order filled MORE than the cancel read claims (the
            2026-12-07 secret fill: cancels reported 0.0 against a
            real 28.4 sh position — such an order is filled-
            unobserved, NEVER dead, and its reservation is never
            released on the cancel's say-so);
          * a confirmed copy of the read when the venue AGREES with
            it (cancelled_verified_flat when it claims no new fills);
          * None when the venue can neither correct nor confirm —
            the caller keeps verifying / freezes the leg."""
        eps = self.cfg.venue_guard_epsilon_shares
        leg = state.signal.label
        canon = self.gateway.canonical_position(venue, eps)
        venue_leg = canon[1] if canon is not None and canon[0] == leg \
            else 0.0
        pos = self.strategy.position
        local_leg = pos.shares if pos is not None and pos.label == leg \
            else 0.0
        applied = state.applied_filled
        if state.signal.kind == "BUY":
            implied = applied + (venue_leg - local_leg)
        else:
            implied = applied + (local_leg - venue_leg)
        implied = min(max(implied, 0.0), float(state.signal.shares))
        claimed = float(final.filled_shares)
        if implied > claimed + eps:
            avg = final.avg_price
            if state.signal.kind == "BUY":
                avg = float(venue.get("avg_px") or 0.0) or avg
            if not avg:
                avg = state.avg_price or state.signal.limit_price
            corrected = OrderResult(
                order_id=order_id,
                status=("filled" if implied
                        >= float(state.signal.shares) - eps
                        else "partial"),
                filled_shares=round(implied, 4), avg_price=avg,
                fee_paid=final.fee_paid,
                message=(f"cancel read claimed {claimed:.2f} sh; "
                         f"venue positions prove {implied:.2f} sh — "
                         f"corrected from venue truth"),
                confirmed=True, venue_corrected=True)
            log.error("CANCEL VERIFY %s: order %s claimed %.2f sh "
                      "filled but the venue holds %.2f sh of %s "
                      "(local %.2f) — order was FILLED-UNOBSERVED; "
                      "corrected total %.2f sh @ %.3f from the "
                      "positions record", state.signal.kind, order_id,
                      claimed, venue_leg, leg, local_leg, implied, avg)
            self.reporter.emit(
                "cancel_venue_corrected",
                slug=self._current_venue_slug()
                or (self.window.slug if self.window else None),
                order_id=order_id, side=state.signal.kind, leg=leg,
                claimed_filled=claimed, corrected_filled=round(
                    implied, 4), venue_leg_shares=venue_leg,
                local_leg_shares=local_leg)
            return corrected
        if not final.confirmed \
                and abs(implied - claimed) <= eps:
            # The venue agrees with the read's fill totals: the read
            # is venue-consistent even though its own confirmation
            # flag failed (cancelled_verified_flat when it claims no
            # fills beyond those already applied).
            return OrderResult(
                order_id=order_id, status=final.status,
                filled_shares=final.filled_shares,
                avg_price=final.avg_price, fee_paid=final.fee_paid,
                message=(f"{final.message} [verified against venue "
                         f"positions]"), confirmed=True)
        return None

    async def _cancel_and_verify(self, order_id: str,
                                 state: Optional[_OpenOrderState],
                                 *, context: str) -> tuple[OrderResult, bool]:
        """Cancel an order and VERIFY its terminal state (Fix 2 +
        exit-path redundancy). Channels, in order:
          1. the cancel call's own read;
          2. bounded order read-back retries (adapter
             .get_order_status) while the result is unconfirmed;
          3. the venue positions record (live, when the order's
             state object is available): corrects a read that
             under-reports fills, or confirms a read the venue
             agrees with. For an EXIT this is the second,
             independent confirmation channel — position delta —
             alongside the order read-back.
        Returns (final_result, verified). verified=False means NO
        channel could establish the order's fate: the caller must
        NOT mark the order dead, release its reservation as flat,
        or book an exit from it — the leg freezes instead (see
        _freeze_unverifiable_order). Fail-closed accounting: an
        unconfirmed exit is never booked as exited."""
        final = await self.adapter.cancel_order(order_id)
        if not final.confirmed:
            reader = getattr(self.adapter, "get_order_status", None)
            retries = max(0, int(self.cfg.cancel_verify_retries))
            for attempt in range(1, retries + 1):
                if reader is None:
                    break
                await asyncio.sleep(
                    float(self.cfg.cancel_verify_delay_seconds))
                try:
                    status = await reader(order_id)
                except Exception as exc:
                    log.warning("Cancel verify (%s): read-back %d "
                                "for %s raised: %s", context, attempt,
                                order_id, exc)
                    status = None
                if status is not None:
                    log.info("Cancel verify (%s): order %s verified "
                             "by read-back attempt %d -> %s, filled "
                             "%.2f sh", context, order_id, attempt,
                             status.status, status.filled_shares)
                    final = status
                    break
        verified = bool(final.confirmed)
        if not self.cfg.dry_run and state is not None \
                and self.window is not None:
            venue = await self._fetch_venue_position()
            if venue is not None:
                corrected = self._venue_correct_cancel(
                    order_id, state, final, venue)
                if corrected is not None:
                    final = corrected
                    verified = True
            elif not verified:
                log.error("Cancel verify (%s): order %s unverifiable "
                          "— cancel read unconfirmed AND the venue "
                          "positions record unreadable", context,
                          order_id)
        return final, verified

    def _emit_exit_unconfirmed(self, token_id: str, info: dict,
                               *, context: str) -> None:
        """Loud, never-silent surfacing of an exit whose fill could
        not be confirmed by either channel. The position stays under
        management and the exit keeps being retried (strategy re-
        signals + the escalation ladder) until it fills or the
        window settles — the 2026-12-07 trade-1 failure was an exit
        silently deferred until it rode to settlement (-$16.00)."""
        pos = self.strategy.position
        remaining = (pos.shares if pos is not None
                     and pos.token_id == token_id else 0.0)
        log.error("EXIT UNCONFIRMED (%s): %s exit order %s — fills "
                  "unverifiable by read-back AND position delta; "
                  "%.2f sh still open; retrying until fill or "
                  "settlement", context, info.get("leg"),
                  info.get("order_id"), remaining)
        self.reporter.emit(
            "exit_unconfirmed",
            slug=self._current_venue_slug()
            or (self.window.slug if self.window else None),
            window=self.window.slug if self.window else None,
            leg=info.get("leg"), token_id=token_id,
            order_id=info.get("order_id"),
            shares_remaining=round(remaining, 4),
            exit_attempts=self._exit_attempts.get(token_id, 0),
            tau_seconds=(round(self.window.seconds_remaining(), 1)
                         if self.window is not None else None),
            context=context,
            mode=("dry_run" if self.cfg.dry_run else "live"))

    def _note_exit_progress(self, state: _OpenOrderState) -> None:
        """Exit-ladder bookkeeping, called when an exit order
        RESOLVES (TTL / window-roll): if the position is closed, the
        token's ladder + unconfirmed state clears; if shares remain,
        the attempt count rises so the next placement escalates."""
        if state.signal.kind != "SELL":
            return
        token = state.signal.token_id
        pos = self.strategy.position
        eps = self.cfg.venue_guard_epsilon_shares
        if pos is None or pos.token_id != token or pos.shares <= eps:
            self._exit_attempts.pop(token, None)
            self._exit_unconfirmed.pop(token, None)
        else:
            self._exit_attempts[token] = \
                self._exit_attempts.get(token, 0) + 1

    def _apply_exit_ladder(self, signal: Signal) -> None:
        """Exit escalation ladder (EXECUTION only — the exit
        decision, rule, and shares are the strategy's and never
        change here): the FIRST exit placement for a position uses
        the signal's price (patient). A placement after an earlier
        exit order resolved without closing the position crosses
        progressively, keyed to seconds-to-close: EXIT_LADDER_CROSS_
        TICKS below the bid inside the marketable horizon,
        EXIT_LADDER_SWEEP_TICKS inside the sweep horizon, and the
        0.01 floor inside the force-close horizon. Live only —
        paper's simulated fills have no read-back failure mode to
        escalate against."""
        if self.window is None:
            return
        attempts = self._exit_attempts.get(signal.token_id, 0)
        if attempts <= 0:
            return
        tau = self.window.seconds_remaining()
        tick = self.window.tick_size or 0.01
        bid = signal.exit_bid_price
        if bid is None:
            up_book, down_book = self._books_for_window()
            book = up_book if signal.label == "UP" else down_book
            best = book.best_bid() if book is not None else None
            bid = best[0] if best else None
        if bid is None:
            return
        if tau <= float(self.cfg.force_close_seconds):
            new_price = 0.01
            rung = "floor_sweep"
        elif tau <= float(self.cfg.exit_ladder_sweep_seconds):
            new_price = max(0.01, bid
                            - int(self.cfg.exit_ladder_sweep_ticks)
                            * tick)
            rung = "sweep"
        elif tau <= float(self.cfg.exit_ladder_marketable_seconds):
            new_price = max(0.01, bid
                            - int(self.cfg.exit_ladder_cross_ticks)
                            * tick)
            rung = "marketable"
        else:
            return  # still in the patient zone: the signal price stands
        new_price = round(new_price, 6)
        if new_price < signal.limit_price - 1e-9:
            old = signal.limit_price
            signal.limit_price = new_price
            log.error("EXIT LADDER: SELL %s attempt %d at tau=%.0fs "
                      "— limit %.3f -> %.3f (rung=%s, bid %.3f)",
                      signal.label, attempts + 1, tau, old,
                      new_price, rung, bid)
            self.reporter.emit(
                "exit_escalated", slug=self.window.slug,
                leg=signal.label, attempt=attempts + 1,
                tau_seconds=round(tau, 1), rung=rung,
                old_limit_price=old, new_limit_price=new_price,
                bid_at_signal=bid)

    async def _freeze_unverifiable_order(self, order_id: str,
                                         state: _OpenOrderState,
                                         final: OrderResult, *,
                                         context: str) -> None:
        """An order whose cancel could not be verified by ANY
        channel: do NOT mark it dead and do NOT book from its read.
        Its fate is carried by a LEG FREEZE (gateway) instead of the
        window-wide entry lock — the frozen leg refuses further
        entries for the rest of the window; the other leg, all
        exits, and settlement handling continue. If the order later
        proves filled, the fill surfaces through venue adoption
        (continuous reconciliation / pre-entry / close), which owns
        its accounting. Membership in _open_orders ends here:
        adoption is no longer deferred for this order."""
        token = state.signal.token_id
        reason = (f"cancel unverifiable for order {order_id} "
                  f"({context}): {final.message or final.status}")
        if not self.cfg.dry_run:
            key = self._gateway_keys.pop(order_id, None)
            if key is not None:
                self.gateway.release_lock(key)
                self.gateway.resolve_working(key)
            self.gateway.release_lock(order_id)
            self.gateway.freeze_leg(token, reason)
        self._journal_resolve(order_id, final)
        log.error("LEG FREEZE (%s): %s — leg %s closed to entries "
                  "for the rest of the window; fills, if any, will "
                  "surface via venue adoption", context, reason,
                  state.signal.label)
        self.reporter.emit(
            "leg_entry_frozen",
            slug=self._current_venue_slug()
            or (self.window.slug if self.window else None),
            window=self.window.slug if self.window else None,
            leg=state.signal.label, token_id=token,
            order_id=order_id, side=state.signal.kind,
            reason=reason, context=context,
            mode=("dry_run" if self.cfg.dry_run else "live"))
        self.reporter.error(source="cancel_verify", message=reason)
        if state.signal.kind == "SELL":
            pos = self.strategy.position
            if pos is not None and pos.token_id == token:
                info = {"leg": state.signal.label,
                        "order_id": order_id,
                        "first_ts": time.time(),
                        "last_ts": time.time()}
                self._exit_unconfirmed[token] = info
                self._exit_attempts[token] = \
                    self._exit_attempts.get(token, 0) + 1
                self._emit_exit_unconfirmed(token, info,
                                            context=context)
        self._open_orders.pop(order_id, None)

    async def _ttl_cancel(self, order_id: str, spot_getter) -> None:
        try:
            await asyncio.sleep(self.cfg.order_ttl_seconds)
            # The order STAYS in _open_orders while its cancel read
            # resolves: venue adoption is deferred for as long as the
            # order is a member (see _adopt_venue_position), so this
            # read is the only channel that can apply the fill —
            # exactly once. Membership ends only after the fill delta
            # has been applied.
            state = self._open_orders.get(order_id)
            if state is None:
                return
            final, verified = await self._cancel_and_verify(
                order_id, state, context="ttl")
            if not verified:
                # Never mark an unverifiable order dead or book from
                # its read: the leg freezes and venue adoption owns
                # whatever fill actually landed.
                await self._freeze_unverifiable_order(
                    order_id, state, final, context="ttl")
                return
            self._gateway_confirm_cancel(order_id, final)
            log.info("TTL cancel %s after %.0fs: final filled %.2f sh%s",
                     order_id, self.cfg.order_ttl_seconds,
                     final.filled_shares,
                     " (venue-corrected)" if final.venue_corrected
                     else "")
            self.reporter.order_cancel(
                slug=self.window.slug if self.window else None,
                order_id=order_id, filled_shares=final.filled_shares,
                context="ttl")
            await self._apply_fill_delta(state, final.filled_shares,
                                         final.avg_price or state.avg_price,
                                         spot_getter())
            self._open_orders.pop(order_id, None)
            self._note_exit_progress(state)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            # Abandon the order's own resolution path: dropping
            # membership lets venue adoption (the remaining channel)
            # recover the true position on the next placement check,
            # so the fill is still applied exactly once — by adoption
            # — never by both.
            self._open_orders.pop(order_id, None)
            log.error("TTL cancel failed for %s: %s", order_id, exc)
            self.reporter.error(source="ttl_cancel",
                                message=f"{order_id}: {exc}")

    def _gateway_confirm_cancel(self, order_id: str, final: OrderResult) -> None:
        """Fold a cancel read (TTL or window-roll) into the gateway's
        entry-lock state: a confirmed read releases the order's lock
        and folds its final fill totals into the gateway's anti-churn
        accounting; an unconfirmed one keeps/engages the lock (fills
        still unknown). The placed-orders journal is resolved here
        too — this funnel is the one place every cancel resolution
        passes through, so the journal can never drift from the
        gateway's view of an order's fate."""
        self._journal_resolve(order_id, final)
        if self.cfg.dry_run:
            # Lock accounting is live-only. (The gateway object exists
            # in dry-run — it holds the entry-discipline state — but no
            # dry-run order ever routes through it.)
            return
        key = self._gateway_keys.pop(order_id, None)
        if final.confirmed:
            if key is not None:
                self.gateway.confirm(key, final)
            self.gateway.confirm(order_id)
        elif key is not None:
            self.gateway.note_result(key, final)
        else:
            self.gateway.note_unconfirmed(
                order_id, f"cancel read unconfirmed: {final.message}")
