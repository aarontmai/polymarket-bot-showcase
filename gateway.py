"""Execution gateway — the single choke point for LIVE order placement.

Every live order the bot places goes through ExecutionGateway.place().
The gateway enforces three invariants, in order, before an order is
allowed to reach the venue adapter:

  (i) ENTRY LOCK — no new order while any prior order for the current
      window is in an unconfirmed state (create in flight, read-back
      failed, reconciliation inconclusive, or TTL not yet resolved).
      An order's fills must be KNOWN — via create read-back, cancel
      read, or a venue position delta — before the next entry. This is
      the direct fix for the 2026-10-17 stacking failure (see
      reports/forensics-2026-10-17.md): fills that were not applied
      locally made the strategy re-signal and stack orders against
      the venue's netted position until it had traded ~2,900 shares
      on a $500 bankroll.

  (ii) WINDOW CAPITAL ENVELOPE — cumulative committed capital this
      window can never exceed the applicable cap ($500, or $1,000 when
      the RR override fired for the contemplated entry). Committed
      capital is measured from the ADOPTED VENUE position cost
      (portfolio.positions cost), never from local bookkeeping —
      PLUS the intended cost of any WORKING entry orders (see (x)):
      an unresolved order's capital is committed until its fills
      are known, so a stack of working orders cannot slip past the
      envelope while their fills are unknown.

  (x) PENDING-ORDER PACING — no new BUY entry while ANY order for
      the current window is still working (placed, fills not final:
      status open/partial, or an unconfirmed result whose fate is
      not yet established). The entry lock (i) alone did NOT cover
      this: it engages only on UNCONFIRMED results, so an order
      that read back cleanly as "open, 0 filled" left the gate
      wide open and the next tick placed a second order — the
      2026-11-23 live incident, where two ~$25 taker orders filled
      for $50.75 against a $25 position cap (H-20261123-3). A
      working order resolves when its cancel read (TTL or window
      roll) confirms its final fills via confirm(); until then its
      full intended cost also counts toward (ii). Exits (SELL) are
      never blocked by pacing — a position can always be flattened.

  (iii) SINGLE-POSITION INVARIANT — an entry may only add to or reduce
      the adopted net position. A direction flip must first flatten
      (confirmed flat at the venue) before the other side may open.

On top of the three invariants, the gateway enforces ANTI-CHURN
limits (entries only — exits are never blocked by them). The rebuilt
bot obeyed the envelope yet still churned: flatten -> re-enter
cycles, each legal on its own, bled fees and spread (~2,100 shares
bought / ~1,960 sold in the 13:00 PT window on 2026-10-17, which lost
$85.00 INSIDE the $500 envelope). Per window:

  (iv) CUMULATIVE TURNOVER CAP — the sum of every entry's CONFIRMED
      filled cost (re-entries after flats count in full). New entries
      block once turnover reaches WINDOW_TURNOVER_CAP_USDC. The RR
      override does NOT lift this cap: it exists to stop fee bleed.
  (v) RE-ENTRY COOLDOWN — after any exit/flatten fill, new entries
      block for REENTRY_COOLDOWN_SECONDS.
  (vi) MAX ROUND TRIPS — after MAX_ROUND_TRIPS_PER_WINDOW completed
      entry->flatten cycles, no new entries this window.

Fill accounting for (iv)-(vi) is delta-based per order key and counts
CONFIRMED fills only (create read-back at place time, or the cancel
read that resolves the order): an unconfirmed fill is not turnover
until its fate is known — the same "fills must be KNOWN" discipline
as the entry lock.

On top of the anti-churn limits, the gateway carries ENTRY
DISCIPLINE state (per window; reset in begin_window), driven by exit
fills that bot.py reports through note_capture_exit /
note_stop_exit as they are applied:

  (vii) CAPTURE RE-ENTRY GUARD — after a full-value capture exit
      (bid >= FULL_VALUE_CAPTURE_BID) on a leg, that leg is CLOSED
      for the rest of the window: no new entry on the same token.
      Post-mortems 2026-10-17/18: capture -> re-enter at 0.95-0.978
      -> capture again churned repeatedly, each cycle risking ~97c
      to make <= 3c, locking small losses and forfeiting +$15-67 per
      window vs holding. The capture itself is good (one window it
      saved +$125.00 vs holding); only the re-entry loop is the
      defect. The opposite leg stays open.
  (viii) POST-STOP RE-ENTRY GUARD — after a stop_loss or
      thesis_break exit on a leg, that leg is closed for the rest
      of the window. A thesis that broke does not un-break minutes
      later inside the same 15 minutes. Take-profit / capture exits
      do NOT trigger this guard (capture has (vii); ordinary TP
      re-entry stays governed by (iv)-(vi)).
  (ix) LATE-WINDOW ENTRY CUTOFF — no NEW entries when less than
      LATE_ENTRY_CUTOFF_SECONDS remain in the window. Evidence: the
      -$147.87 window of 2026-10-18 — 196 sh re-bought at 0.51 with
      ~63 s left after a stop-out, fair at the floor, momentum
      negative -> -$100 straight to settlement. A fresh position
      opened that late has no time to be right in any way that pays
      for its spread/fees. (The strategy separately refuses entries
      in the final NO_TRADE_FINAL_SECONDS=60 s; this widens the
      no-entry zone at the choke point, where refusals are counted.)

Unlike (i)-(vi), the discipline checks (vii)-(ix) are enforced in
BOTH modes: live through assert_can_enter / place (bot.py's
_place_via_gateway), dry-run through bot.py consulting the same
check_* methods before simulated placement — the discipline state
and its refusals stay in one place. Exits are never blocked by
(vii)-(ix) either: they apply to BUY entries only.

The gateway also owns VENUE-TRUTH ADOPTION: converting a
portfolio.positions() snapshot for the target slug into the strategy's
working position (the operator's directive: "keep the buy and bot sells
merged" — the bot manages the venue's NET position, with the venue's
avgPx as cost basis). Local state.json is a cache; the venue is the
authority, and bot.py re-adopts at window setup and before entries.

Dry-run placement never routes through the gateway (simulated
accounting is self-consistent); dry-run uses the gateway only as the
holder of the entry-discipline state and checks above.
"""
from __future__ import annotations

import itertools
import logging
import time
from typing import Optional

from strategy import Position

log = logging.getLogger("gateway")

_EPS = 1e-9


class GatewayBlocked(Exception):
    """A gateway invariant refused an order. `kind` is one of
    entry_lock | pending_order | leg_already_filled | leg_frozen |
    position_cap |
    turnover_cap | reentry_cooldown |
    round_trip_cap | capital_envelope | direction_flip |
    capture_reentry | post_stop_reentry | late_window."""

    def __init__(self, kind: str, reason: str):
        super().__init__(reason)
        self.kind = kind
        self.reason = reason


class ExecutionGateway:
    def __init__(self, cfg):
        self.cfg = cfg
        self._unconfirmed: dict[str, str] = {}
        self._counter = itertools.count(1)
        # Committed capital this window, from the ADOPTED venue
        # position's cost (|cost| of the net position). Synced on
        # every adoption; never from local fill bookkeeping.
        self.window_committed_usd: float = 0.0
        self.window_slug: Optional[str] = None
        # --- anti-churn state (per window; reset in begin_window) ---
        # Cumulative committed capital: sum of every ENTRY's confirmed
        # filled cost this window (re-entries count in full).
        self.window_turnover_usd: float = 0.0
        # Completed entry->flatten cycles this window.
        self.window_round_trips: int = 0
        # Timestamp of the most recent exit/flatten fill (cooldown).
        self._last_exit_fill_ts: Optional[float] = None
        # True while a position cycle is open (an entry fill landed,
        # or adoption found a position, and no flat sync since).
        self._position_open: bool = False
        # Per-order fill accounting for turnover/cooldown: the side
        # recorded at place() time, and how many filled shares have
        # already been folded in (delta-based, so a fill reported by
        # both the create read-back and the cancel read counts once).
        self._order_side: dict[str, str] = {}
        self._order_noted_filled: dict[str, float] = {}
        # --- pending-order pacing state (per window; reset in
        # begin_window) — orders placed through place() whose fills
        # are not yet final (invariant x): gateway key ->
        # {"side", "order_id", "intended_usd", "filled_usd"}.
        # intended_usd is the order's full intended cost (shares x
        # limit price); filled_usd accumulates CONFIRMED fills via
        # note_fill. An entry resolves (and leaves this dict) when a
        # cancel read confirms its final fills via confirm().
        self._working: dict[str, dict] = {}
        # --- entry-discipline state (per window; reset in
        # begin_window) — token ids of legs closed to re-entry:
        # _capture_closed by a full-value capture exit (vii),
        # _stop_closed by a stop_loss / thesis_break exit (viii).
        # Fed by bot.py via note_capture_exit / note_stop_exit as
        # exit fills are applied (place-time, TTL cancel read, and
        # window-roll cancel read all flow through the same fill
        # application point, in both modes).
        self._capture_closed_tokens: set[str] = set()
        self._stop_closed_tokens: set[str] = set()
        # --- reconciled-fill position-cap state (per window; reset
        # in begin_window) — 2026-12-07 double-fill fix: token ids
        # with at least one CONFIRMED BUY fill this window (place
        # read-back, TTL / window-roll cancel read, or venue
        # adoption), the accumulated confirmed BUY cost per token,
        # and each order key's token (recorded at place() time).
        # MAX_POSITION_SIZE_USDC was previously enforced ONLY as a
        # per-order sizing cap in Strategy; nothing checked the
        # AGGREGATE position cost, so a second, independently sized
        # entry stacked onto a just-reconciled fill and breached
        # the cap (2026-12-08 0630z window: two DOWN fills,
        # 45.35 sh / $33.19 vs the $25 cap).
        self._filled_entry_tokens: set[str] = set()
        self._entry_fill_cost: dict[str, float] = {}
        self._order_token: dict[str, str] = {}
        # --- leg-freeze state (per window; reset in begin_window) —
        # cancel verification (spec Fix 2, 2026-12-08): token ids
        # frozen to further ENTRIES because an order on that leg
        # could not be verified terminal (cancel read unconfirmed
        # after bounded retries AND the venue positions record
        # unreadable or disagreeing). A freeze is leg-scoped — the
        # rest of the window keeps trading — unlike the window-wide
        # entry lock, which is reserved for orders whose placement
        # result itself is unconfirmed. Value: the freeze reason.
        # Cleared at window roll, or early by bot.py when continuous
        # reconciliation establishes that the venue agrees with local
        # state (the order provably never landed).
        self._frozen_tokens: dict[str, str] = {}

    # -- window lifecycle ------------------------------------------------

    def begin_window(self, slug: str, venue: Optional[dict]) -> int:
        """Start a window: clear entry locks, reset the anti-churn
        counters, set the envelope baseline from the venue position.
        Returns the number of stale locks cleared (bot.py logs an
        error if > 0 — a lock surviving to a window boundary means an
        order's fate was never established inside its own window)."""
        stale = len(self._unconfirmed)
        if stale:
            log.error("Gateway: %d unconfirmed order(s) carried over at "
                      "window roll (cleared): %s", stale,
                      list(self._unconfirmed.values()))
        self._unconfirmed.clear()
        if self._working:
            log.error("Gateway: %d working order(s) carried over at "
                      "window roll (cleared): %s", len(self._working),
                      [w["order_id"] or k
                       for k, w in self._working.items()])
            self._working.clear()
        self.window_slug = slug
        self.window_turnover_usd = 0.0
        self.window_round_trips = 0
        self._last_exit_fill_ts = None
        self._position_open = False
        self._order_side.clear()
        self._order_noted_filled.clear()
        self._capture_closed_tokens.clear()
        self._stop_closed_tokens.clear()
        if self._frozen_tokens:
            log.info("Gateway: clearing %d leg freeze(s) at window "
                     "roll: %s", len(self._frozen_tokens),
                     list(self._frozen_tokens.values()))
            self._frozen_tokens.clear()
        self._filled_entry_tokens.clear()
        self._entry_fill_cost.clear()
        self._order_token.clear()
        self.sync_venue(venue)
        return stale

    def sync_venue(self, venue: Optional[dict]) -> None:
        """Refresh the envelope baseline from a venue position read,
        and advance the round-trip cycle tracker: a read that finds
        the market FLAT after a cycle was open completes one round
        trip. None (read failed) leaves all state untouched — unknown
        is not zero, and unknown is not flat."""
        if venue is None:
            return
        self.window_committed_usd = abs(float(venue.get("cost") or 0.0))
        net = float(venue.get("net") or 0.0)
        eps = float(getattr(self.cfg, "venue_guard_epsilon_shares", 0.05))
        if abs(net) > eps:
            self._position_open = True
        elif self._position_open:
            self.window_round_trips += 1
            self._position_open = False
            # The open cycle's accumulated entry cost is closed
            # with it; a later re-entry starts a fresh accumulation
            # (the turnover cap still guards churn across cycles).
            self._entry_fill_cost.clear()
            log.info("Gateway: round trip completed (%d this window)",
                     self.window_round_trips)

    # -- venue-truth adoption ---------------------------------------------

    # -- canonical position form -------------------------------------------
    @staticmethod
    def canonical_position(venue: Optional[dict],
                           eps: float) -> Optional[tuple[str, float]]:
        """THE canonical position: (leg, absolute shares).

        Venue snapshots are YES-signed (net > 0 = long UP, net < 0 =
        long DOWN); local positions are (leg, absolute shares). Every
        comparison between a local position and a venue snapshot —
        adoption divergence, the divergence fuse, exit verification —
        goes through this form, so a DOWN position the venue reports
        as net=-N compares EQUAL to a local DOWN position of N shares.
        (2026-10-21 incident, incidents.md Class 6: a cross-form
        comparison declared a healthy DOWN position 'diverged',
        tripped the entries fuse, and overwrote the position's entry
        price, disarming its stop-loss.)"""
        if venue is None:
            return None
        net = float(venue.get("net") or 0.0)
        if abs(net) <= eps:
            return None
        return ("UP", net) if net > 0 else ("DOWN", -net)

    @staticmethod
    def positions_diverged(local, venue: Optional[dict], *,
                           eps_shares: float,
                           price_tol: float) -> bool:
        """Canonical divergence test between a local Position (or
        None) and a venue snapshot dict: leg, absolute shares, and
        entry price, all in canonical leg terms. The venue's avgPx is
        the held leg's OWN average price (see adopt) — it is compared
        directly against the local entry price, never mirrored."""
        canon = ExecutionGateway.canonical_position(venue, eps_shares)
        if (local is None) != (canon is None):
            if canon is not None:
                return True
            return local is not None and local.shares > eps_shares
        if local is None:
            return False
        label, shares = canon
        return (local.label != label
                or abs(local.shares - shares) > eps_shares
                or abs(local.entry_price
                       - float(venue.get("avg_px") or 0.0)) > price_tol)

    def adopt(self, venue: dict, *, up_token_id: str, down_token_id: str,
              entry_spot: float, now: float) -> Optional[Position]:
        """Convert a venue position snapshot into the strategy's
        working position (merged-position directive).

        Venue quantities are YES-signed (net > 0 = long UP, net < 0 =
        long DOWN), but avgPx and cost are reported in the HELD
        LEG's own price terms: for an unexited position,
        cost == |net| x avgPx is exactly the cash that established
        it (verified against the account balance moves of
        2026-10-20/21). The adopted entry price is therefore avgPx
        for BOTH legs. Mirroring it for DOWN (1 - avgPx) was the
        Class 6 defect: it fabricated a wrong entry price (0.26 for
        a 0.74 leg) that tripped the divergence check and disarmed
        the stop-loss. Also syncs the capital envelope baseline
        from the venue cost."""
        self.sync_venue(venue)
        avg_px = float(venue.get("avg_px") or 0.0)
        eps = float(getattr(self.cfg, "venue_guard_epsilon_shares", 0.05))
        canon = self.canonical_position(venue, eps)
        if canon is None:
            return None
        label, shares = canon
        # An adopted venue position IS a reconciled fill: close the
        # leg to further entries and seed its accumulated cost for
        # the aggregate position-cap check.
        token = up_token_id if label == "UP" else down_token_id
        self._filled_entry_tokens.add(token)
        self._entry_fill_cost[token] = max(
            self._entry_fill_cost.get(token, 0.0),
            abs(float(venue.get("cost") or 0.0)))
        return Position(
            token_id=up_token_id if label == "UP" else down_token_id,
            label=label, shares=shares, entry_price=avg_px,
            entry_spot=entry_spot, opened_ts=now)

    # -- entry lock --------------------------------------------------------

    def lock_engaged(self) -> bool:
        return bool(self._unconfirmed)

    def pending(self) -> list[str]:
        return list(self._unconfirmed.values())

    def next_key(self, slug: str) -> str:
        return f"{slug}#{next(self._counter)}"

    def note_unconfirmed(self, key: str, detail: str) -> None:
        self._unconfirmed[key] = detail
        log.error("Gateway entry lock ENGAGED (%s): %s", key, detail)

    def confirm(self, key: str, result=None) -> None:
        """Mark an order's fill state as KNOWN (read-back, cancel read,
        or venue position delta). Releases that lock. When the
        confirming read carries fill totals (`result`), they are
        folded into the anti-churn accounting (delta-based — see
        note_fill). A call carrying a `result` is a RESOLVING read
        (a cancel read reporting the order's final fills): it also
        ends the order's working state (invariant x)."""
        if self._unconfirmed.pop(key, None) is not None:
            log.info("Gateway entry lock released (%s)", key)
        if result is not None:
            if self._working.pop(key, None) is not None:
                log.info("Gateway: working order resolved (%s)", key)
            if getattr(result, "confirmed", False):
                self.note_fill(key, filled_shares=result.filled_shares,
                               avg_price=result.avg_price)

    def note_fill(self, key: str, *, filled_shares: float,
                  avg_price: float, now: Optional[float] = None) -> None:
        """Fold CONFIRMED fills for one order into the anti-churn
        accounting. Delta-based per key: only shares not previously
        noted count, so a fill reported by both the create read-back
        and the resolving cancel read is accounted exactly once.

        BUY fills add filled x avg_price to the window turnover and
        open a position cycle; SELL (exit) fills stamp the re-entry
        cooldown clock. The order's side was recorded at place()
        time; unknown keys are ignored (their fills still surface via
        venue adoption)."""
        side = self._order_side.get(key)
        if side is None:
            return
        prev = self._order_noted_filled.get(key, 0.0)
        delta = float(filled_shares) - prev
        self._order_noted_filled[key] = max(prev, float(filled_shares))
        if delta <= _EPS:
            return
        working = self._working.get(key)
        if working is not None:
            working["filled_usd"] += delta * float(avg_price or 0.0)
        if side == "BUY":
            self.window_turnover_usd += delta * float(avg_price or 0.0)
            self._position_open = True
            # Reconciled-fill bookkeeping (2026-12-07 fix): a BUY
            # fill confirmed by ANY path (this note_fill is the
            # single funnel — place read-backs, cancel reads via
            # confirm(), and direct note_result calls all land
            # here) closes the leg to further entries while its
            # position cycle is open, and accumulates toward the
            # aggregate MAX_POSITION_SIZE_USDC check.
            token = self._order_token.get(key)
            if token is not None:
                self._filled_entry_tokens.add(token)
                self._entry_fill_cost[token] = (
                    self._entry_fill_cost.get(token, 0.0)
                    + delta * float(avg_price or 0.0))
        elif side == "SELL":
            self._last_exit_fill_ts = (now if now is not None
                                       else time.time())

    def note_result(self, key: str, result) -> None:
        """Fold an OrderResult into the lock state: unconfirmed
        results engage the lock; confirmed results release any lock
        held under their key/order id. Confirmed fills are also
        folded into the anti-churn accounting (unconfirmed ones are
        NOT — their shares are unknown until a cancel read or venue
        delta confirms them)."""
        if not getattr(result, "confirmed", True):
            self.note_unconfirmed(
                key, f"order {result.order_id or '(no id)'} "
                     f"status={result.status}: {result.message}")
        else:
            self.note_fill(key, filled_shares=result.filled_shares,
                           avg_price=result.avg_price)
            self.confirm(key)
            if result.order_id:
                self.confirm(result.order_id)

    # -- leg freeze (cancel verification, Fix 2) ----------------------------

    def freeze_leg(self, token_id: Optional[str], reason: str) -> None:
        """Freeze one leg to further entries (BUY) for the rest of
        the window: an order on this leg could not be verified
        terminal, so its fill state is UNKNOWN and stacking another
        entry on the leg is refused — but the freeze is leg-scoped:
        the opposite leg and all exits stay available, and no
        window-wide entry lock is engaged for this order."""
        if not token_id:
            return
        if token_id not in self._frozen_tokens:
            self._frozen_tokens[token_id] = reason
            log.error("Gateway: leg %s... FROZEN to entries for this "
                      "window: %s", token_id[:12], reason)

    def unfreeze_leg(self, token_id: Optional[str]) -> bool:
        """Lift a leg freeze (continuous reconciliation established
        that the venue agrees with local state — the unverifiable
        order provably never landed). Returns True when a freeze
        was actually lifted."""
        if token_id and self._frozen_tokens.pop(token_id, None) is not None:
            log.info("Gateway: leg %s... UNFROZEN (venue agreement "
                     "re-established)", token_id[:12])
            return True
        return False

    def leg_frozen_reason(self, token_id: Optional[str]) -> Optional[str]:
        if token_id is None:
            return None
        return self._frozen_tokens.get(token_id)

    def check_leg_frozen(self, token_id: Optional[str]) -> Optional[str]:
        reason = self.leg_frozen_reason(token_id)
        if reason is None:
            return None
        return (f"leg frozen: an order on leg {str(token_id)[:12]}... "
                f"could not be verified terminal ({reason}) — leg "
                f"closed to entries until the window rolls or "
                f"reconciliation verifies it flat")

    def release_lock(self, key: str) -> None:
        """Drop an order's entry-lock entry WITHOUT folding fills
        (the cancel-verification freeze path: the order's fate is
        being carried by the leg freeze instead of the window-wide
        lock, so the lock must not ALSO block the other leg)."""
        if self._unconfirmed.pop(key, None) is not None:
            log.info("Gateway entry lock released (%s) — carried by "
                     "leg freeze instead", key)

    def resolve_working(self, key: str) -> None:
        """End an order's WORKING (pacing) state WITHOUT folding
        fills: used by the leg-freeze path, where the order's fills
        are unknown (an unverifiable cancel) and will surface — if
        they exist — through venue adoption, which has its own
        accounting (gateway.adopt seeds the leg's fill cost)."""
        if self._working.pop(key, None) is not None:
            log.info("Gateway: working order %s retired unverified "
                     "(leg freeze carries its fate)", key)

    # -- pending-order pacing (x) -------------------------------------------

    def working_orders(self) -> list[str]:
        """Descriptions of orders still working (fills not final)."""
        return [f"order {w['order_id'] or key} ({w['side']}, "
                f"intended ${w['intended_usd']:.2f}, confirmed filled "
                f"${w['filled_usd']:.2f})"
                for key, w in self._working.items()]

    def working_committed_usd(self) -> float:
        """Capital committed by WORKING entry orders: each unresolved
        BUY order's intended cost minus its CONFIRMED filled cost.
        Until an order resolves, its unfilled remainder may still
        fill at the venue, so it counts in full against the envelope
        (invariant ii/x). Working SELLs commit no new capital."""
        return sum(max(0.0, w["intended_usd"] - w["filled_usd"])
                   for w in self._working.values()
                   if w["side"] == "BUY")

    def check_pending_order(self) -> Optional[str]:
        """Invariant (x): any order still working blocks new entries."""
        if self._working:
            return ("pending order(s) still working — fills not "
                    "final: " + "; ".join(self.working_orders()))
        return None

    # -- invariants ---------------------------------------------------------

    def envelope_cap(self, override_fired: bool) -> float:
        if override_fired:
            return float(self.cfg.rr_override_cap_usdc)
        return float(self.cfg.live_capital_cap_usdc)

    def check_envelope(self, additional_usd: float,
                       override_fired: bool) -> Optional[str]:
        cap = self.envelope_cap(override_fired)
        working = self.working_committed_usd()
        projected = (self.window_committed_usd + working
                     + max(0.0, additional_usd))
        if projected > cap + _EPS:
            return (f"window capital envelope: committed "
                    f"${self.window_committed_usd:.2f} + working "
                    f"${working:.2f} + new "
                    f"${additional_usd:.2f} = ${projected:.2f} exceeds "
                    f"cap ${cap:.2f}")
        return None

    def cap_headroom_usd(self, token_id: Optional[str]) -> float:
        """Remaining aggregate-cap room for a new BUY on this leg
        — the exact complement of check_position_cap: the cap
        minus the accumulated confirmed BUY cost for the leg (or
        the venue-synced position cost, whichever is larger)
        minus this leg's still-working BUY commitments. C1's
        sizing reads this; check_position_cap remains the
        enforcing check at placement time."""
        if token_id is None:
            return 0.0
        base = self._entry_fill_cost.get(token_id, 0.0)
        if self._position_open:
            base = max(base, self.window_committed_usd)
        working = sum(
            max(0.0, w["intended_usd"] - w["filled_usd"])
            for k, w in self._working.items()
            if w["side"] == "BUY"
            and self._order_token.get(k) == token_id)
        cap = float(self.cfg.max_position_size_usdc)
        return max(0.0, cap - base - working)

    def check_leg_already_filled(
            self, token_id: Optional[str]) -> Optional[str]:
        """Reconciled-fill leg closure (2026-12-07 fix): once a leg
        has a CONFIRMED BUY fill this window — however it surfaced
        (read-back, TTL cancel, venue adoption) — and that fill's
        position cycle is still open, the leg is closed to further
        entries. A confirmed flatten (venue sync) re-opens it,
        subject to the other invariants. Without this, an evaluation
        that computed its signal while flat could place its order
        the moment a pending order's lock released, stacking a
        second position on the fill that had just reconciled."""
        if token_id is None:
            return None
        if token_id in self._filled_entry_tokens and self._position_open:
            return ("leg already has a reconciled fill this window "
                    "and its position cycle is still open — window "
                    "closed to further entries for this leg")
        return None

    def check_position_cap(self, token_id: Optional[str],
                           additional_usd: float) -> Optional[str]:
        """Aggregate MAX_POSITION_SIZE_USDC check (2026-12-07 fix):
        the cap binds the TOTAL cost of the position a new entry
        would add to — accumulated confirmed BUY cost for the leg
        (or the venue-synced position cost, whichever is larger)
        plus this leg's still-working BUY commitments plus the new
        order — not just the new order's own size, which is all
        Strategy's sizing cap ever saw."""
        if token_id is None:
            return None
        base = self._entry_fill_cost.get(token_id, 0.0)
        if self._position_open:
            base = max(base, self.window_committed_usd)
        working = sum(
            max(0.0, w["intended_usd"] - w["filled_usd"])
            for k, w in self._working.items()
            if w["side"] == "BUY"
            and self._order_token.get(k) == token_id)
        cap = float(self.cfg.max_position_size_usdc)
        projected = base + working + max(0.0, additional_usd)
        if projected > cap + _EPS:
            return (f"position cap: accumulated ${base:.2f} + "
                    f"working ${working:.2f} + new "
                    f"${additional_usd:.2f} = ${projected:.2f} "
                    f"exceeds MAX_POSITION_SIZE_USDC ${cap:.2f}")
        return None

    @staticmethod
    def check_direction(*, current: Optional[Position], side: str,
                        label: str) -> Optional[str]:
        """Single-position invariant. Holding label L (long L tokens):
        BUY L adds, SELL L reduces — both fine. Any order on the OTHER
        label while a position is open is a flip (or a second,
        offsetting position) and is refused until the position is
        confirmed flat at the venue."""
        if current is None or current.shares <= _EPS:
            return None
        if label == current.label:
            return None
        return (f"direction flip refused: holding {current.shares:.2f} "
                f"{current.label}; {side} {label} requires a confirmed "
                f"flatten first")

    # -- anti-churn checks (entries only) --------------------------------------

    def check_turnover(self) -> Optional[str]:
        """Cumulative window turnover cap. Deliberately NOT lifted by
        the RR override (override_fired is not even a parameter): the
        cap exists to stop fee bleed from churn, not to size risk."""
        cap = float(self.cfg.window_turnover_cap_usdc)
        if self.window_turnover_usd >= cap:
            return (f"window turnover cap: cumulative committed "
                    f"${self.window_turnover_usd:.2f} reached cap "
                    f"${cap:.2f} — no new entries this window")
        return None

    def check_cooldown(self, now: Optional[float] = None) -> Optional[str]:
        if self._last_exit_fill_ts is None:
            return None
        cooldown = float(self.cfg.reentry_cooldown_seconds)
        if cooldown <= 0:
            return None
        remaining = cooldown - ((now if now is not None else time.time())
                                - self._last_exit_fill_ts)
        if remaining > _EPS:
            return (f"re-entry cooldown: {remaining:.0f}s left of "
                    f"{cooldown:.0f}s after the last exit fill")
        return None

    def check_round_trips(self) -> Optional[str]:
        limit = int(self.cfg.max_round_trips_per_window)
        if self.window_round_trips >= limit:
            return (f"round-trip cap: {self.window_round_trips} "
                    f"completed entry->flatten cycles reached the "
                    f"limit of {limit} this window")
        return None

    # -- entry discipline (vii)-(ix): notes + checks -------------------------

    def note_capture_exit(self, slug: Optional[str], token_id: str) -> None:
        """Record that a full-value capture exit fill was applied on
        `token_id` in the current window: the leg is closed to
        re-entry for the rest of the window (invariant vii). Called
        by bot.py from the fill-application path, so place-time
        fills, TTL cancel-read fills, and window-roll fills — in
        live (venue) and dry-run modes alike — all register.
        Idempotent (repeat deltas of one exit re-note harmlessly)."""
        if not token_id:
            return
        if token_id not in self._capture_closed_tokens:
            self._capture_closed_tokens.add(token_id)
            log.info("Gateway: leg %s... closed to re-entry for window "
                     "%s (full-value capture exit)", token_id[:12], slug)

    def note_stop_exit(self, slug: Optional[str], token_id: str) -> None:
        """Record that a stop_loss / thesis_break exit fill was
        applied on `token_id` in the current window: the leg is
        closed to re-entry for the rest of the window (invariant
        viii). Same call path and idempotence as note_capture_exit.
        Take-profit / capture exits never call this — they do not
        trigger the post-stop guard."""
        if not token_id:
            return
        if token_id not in self._stop_closed_tokens:
            self._stop_closed_tokens.add(token_id)
            log.info("Gateway: leg %s... closed to re-entry for window "
                     "%s (stop/thesis-break exit)", token_id[:12], slug)

    def capture_closed(self, token_id: Optional[str]) -> bool:
        return token_id is not None and token_id in self._capture_closed_tokens

    def stop_closed(self, token_id: Optional[str]) -> bool:
        return token_id is not None and token_id in self._stop_closed_tokens

    def check_capture_reentry(self, token_id: Optional[str]) -> Optional[str]:
        if self.capture_closed(token_id):
            return (f"capture re-entry guard: leg {str(token_id)[:12]}... "
                    f"was exited by full-value capture this window — "
                    f"closed to re-entry until the window rolls "
                    f"(capture->re-enter churn guard)")
        return None

    def check_post_stop_reentry(self, token_id: Optional[str]) -> Optional[str]:
        if self.stop_closed(token_id):
            return (f"post-stop re-entry guard: leg {str(token_id)[:12]}... "
                    f"was exited by stop-loss/thesis-break this window — "
                    f"closed to re-entry until the window rolls")
        return None

    def check_late_window(self, seconds_remaining: Optional[float]) -> Optional[str]:
        """No NEW entries inside the final LATE_ENTRY_CUTOFF_SECONDS.
        None (remaining time unknown) does not block — callers always
        know their window, so None only appears in partial tests."""
        if seconds_remaining is None:
            return None
        cutoff = float(self.cfg.late_entry_cutoff_seconds)
        if seconds_remaining < cutoff:
            return (f"late-window entry cutoff: {seconds_remaining:.0f}s "
                    f"remaining < {cutoff:.0f}s cutoff — no new entries "
                    f"this late in the window")
        return None

    def assert_can_enter(self, *, side: str, label: str,
                         current: Optional[Position],
                         additional_usd: float,
                         override_fired: bool,
                         now: Optional[float] = None,
                         token_id: Optional[str] = None,
                         seconds_remaining: Optional[float] = None) -> None:
        """All invariants, in order. Raises GatewayBlocked.

        The anti-churn checks (turnover / cooldown / round trips) and
        the entry-discipline checks (late window / capture re-entry /
        post-stop re-entry) apply to ENTRIES (side == "BUY") only:
        exits are never blocked by them, so a position can always be
        flattened. `token_id` / `seconds_remaining` feed the
        discipline checks; omitting them skips those checks."""
        if self.lock_engaged():
            raise GatewayBlocked(
                "entry_lock",
                "entry lock engaged — unconfirmed order(s): "
                + "; ".join(self.pending()))
        if side == "BUY":
            reason = self.check_pending_order()
            if reason:
                raise GatewayBlocked("pending_order", reason)
            reason = self.check_leg_already_filled(token_id)
            if reason:
                raise GatewayBlocked("leg_already_filled", reason)
            reason = self.check_leg_frozen(token_id)
            if reason:
                raise GatewayBlocked("leg_frozen", reason)
            reason = self.check_position_cap(token_id, additional_usd)
            if reason:
                raise GatewayBlocked("position_cap", reason)
            reason = self.check_turnover()
            if reason:
                raise GatewayBlocked("turnover_cap", reason)
            reason = self.check_cooldown(now)
            if reason:
                raise GatewayBlocked("reentry_cooldown", reason)
            reason = self.check_round_trips()
            if reason:
                raise GatewayBlocked("round_trip_cap", reason)
            reason = self.check_late_window(seconds_remaining)
            if reason:
                raise GatewayBlocked("late_window", reason)
            reason = self.check_capture_reentry(token_id)
            if reason:
                raise GatewayBlocked("capture_reentry", reason)
            reason = self.check_post_stop_reentry(token_id)
            if reason:
                raise GatewayBlocked("post_stop_reentry", reason)
        reason = self.check_envelope(additional_usd, override_fired)
        if reason:
            raise GatewayBlocked("capital_envelope", reason)
        reason = self.check_direction(current=current, side=side, label=label)
        if reason:
            raise GatewayBlocked("direction_flip", reason)

    # -- the choke point -----------------------------------------------------

    async def place(self, adapter, *, key: str, side: str, label: str,
                    current: Optional[Position], additional_usd: float,
                    override_fired: bool, place_kwargs: dict,
                    now: Optional[float] = None,
                    token_id: Optional[str] = None,
                    seconds_remaining: Optional[float] = None):
        """Check invariants, place via the adapter, fold the result
        into the lock state. Returns the adapter's OrderResult.
        Raises GatewayBlocked before any venue call when an invariant
        refuses the order."""
        self.assert_can_enter(side=side, label=label, current=current,
                              additional_usd=additional_usd,
                              override_fired=override_fired, now=now,
                              token_id=token_id,
                              seconds_remaining=seconds_remaining)
        # Record the side BEFORE placement so the result's fills (and
        # any later confirming cancel read) fold into the anti-churn
        # accounting under this key.
        self._order_side[key] = side
        if token_id is not None:
            self._order_token[key] = token_id
        result = await adapter.place_limit_order(**place_kwargs)
        self.register_result(
            key, side=side, result=result,
            intended_usd=(float(place_kwargs.get("shares") or 0.0)
                          * float(place_kwargs.get("limit_price")
                                  or 0.0)))
        return result

    def register_result(self, key: str, *, side: str, result,
                        intended_usd: float,
                        token_id: Optional[str] = None) -> None:
        """Fold a placement result into the lock / pacing / anti-
        churn state. The single funnel for place() AND for bot.py's
        idempotent-reuse path, where an equivalent order already
        resting at the venue is ADOPTED (found via the placed-orders
        journal + venue open orders) instead of placed a second
        time: the adopted order must pace entries and fold its fills
        exactly as if this call had placed it."""
        self._order_side[key] = side
        if token_id is not None:
            self._order_token[key] = token_id
        self.note_result(key, result)
        # Pending-order pacing (x): a result whose fills are NOT final
        # — status open/partial (still working at the venue), or an
        # unconfirmed result whose fate is unknown — registers the
        # order as WORKING. It blocks further entries and its intended
        # cost counts against the envelope until a cancel read
        # resolves it via confirm(). Terminal results (filled /
        # cancelled / rejected with confirmed fills) never register.
        if result.status in ("open", "partial") \
                or not getattr(result, "confirmed", True):
            self._working[key] = {
                "side": side,
                "order_id": result.order_id or "",
                "intended_usd": float(intended_usd or 0.0),
                "filled_usd": (float(result.filled_shares or 0.0)
                               * float(result.avg_price or 0.0)),
            }
            log.info("Gateway: order %s working (%s, intended $%.2f) — "
                     "entries paced until it resolves",
                     result.order_id or key, side,
                     self._working[key]["intended_usd"])
