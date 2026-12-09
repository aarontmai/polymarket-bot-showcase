"""C1 stale-quote module (Study 20261208-c1-shadow — GRADUATED).

The venue's served book state changes on a ~30 s metronome
(maker-schedule study): after a sharp spot move, the favored side's
ask sits at its pre-move level until the next venue refresh, and the
book then re-centers by a median ~13c, following the move ~88% of the
time. The shadow replay (1,823 scored events, both chronological
halves, net of Polymarket US taker fees after the 70% API rebate,
after a competition haircut) put the conservative next-refresh
capture leg at +$2..+$3 per $25 signal. This module is that
rule, built fail-closed:

  * Signal: |60 s spot return| >= C1_MOVE_BPS within a live window
    with C1_MIN_TAU_SECONDS < tau <= C1_MAX_TAU_SECONDS. The tau
    floor keeps C1 out of the late window, where the winner's book
    is one-sided / withdrawn (maker-study C2) — C1 never stacks
    with that illiquidity.
  * Action (probe mode): an IOC limit BUY on the favored leg priced
    AT the prevailing best ask from the bot's own book cache —
    never above it. The published-book-vs-matching-engine risk
    named by the study becomes a non-fill, never a worse fill.
  * Sizing shares the window's aggregate cap with regular entries:
    size = min(gateway cap headroom for the leg, C1_MAX_SIZE_USDC),
    further capped at the quoted ask size. Any open position or any
    unresolved order in the window blocks C1; a C1 fill lands in
    the gateway's fill accounting (note_fill) exactly like a
    regular fill, so it consumes regular headroom in return (and a
    regular fill likewise consumes C1's).
  * Exit is the study's leg (b): sell into the first venue
    book-state change after entry at a marketable limit, or after
    C1_MAX_HOLD_SECONDS, whichever comes first. ONE attempt: if the
    position survives it, the bot's standard exit rules own the
    position from there, unchanged. Holding to settlement is never
    the default.
  * Modes (C1_MODE): off (default — inert), shadow (full signal +
    would-be order logging with the counterfactual refresh capture,
    NO orders), probe (real IOC orders; the parent flips this).

Book-state-change detection (the build's Step 0): USBookFeed polls
the venue book every ~1 s and invokes
snapshot_callback(slug, up_token, down_token, yes_bids, yes_offers,
transact_time) on every poll. bot.py chains this module's
on_book_snapshot in after the recorder's callback; a CHANGE in
transact_time for the venue slug is a venue book-state change — the
recorder's us_book segments (the study's tape) are written from this
same callback, so the module sees exactly the states the study
scored. Spot-move detection runs off the websocket SpotFeed's sample
buffer (price_at_or_before), the same buffer vol/momentum use.

The host is the Bot, duck-typed: this module never imports bot.py.
Every failure path is fail-closed: uncertainty about book state,
cap headroom, or an unresolved prior order means no C1 action, with
a (deduped) c1_skip event logged.
"""

import logging
import math
import time
from typing import Optional

from strategy import Signal

log = logging.getLogger("c1")

# Net taker fee coefficient per share-unit (Polymarket US API taker
# Theta 0.0695, 70% rebated) — the study's constant, used only for
# the shadow mode's counterfactual capture estimate.
NET_FEE_COEF = 0.02085

# Grace for a probe placement to resolve into a position before it
# is declared unconfirmed (the bot's own order TTL is 5 s; IOC
# results are terminal at read-back, so this is generous).
PENDING_TIMEOUT_SECONDS = 6.0

# After a refresh-exit attempt, this long with the position still
# open means the standard exit rules own it (handoff).
HANDOFF_GRACE_SECONDS = 3.0


def _best(levels):
    """First level of a [{price, size}, ...] list, or None."""
    if not levels:
        return None
    lvl = levels[0]
    try:
        return float(lvl["price"]), float(lvl["size"])
    except (KeyError, TypeError, ValueError):
        return None


class C1Trader:
    """Stale-quote signal + (probe) execution, hosted by the Bot."""

    def __init__(self, host, *, now_fn=None):
        self.host = host
        self._now = now_fn or time.time
        self._slug: Optional[str] = None        # discovery slug
        # venue slug -> {"tt", "ts", "up_ask", "up_bid", "down_ask",
        #               "down_bid"} from the US book snapshot callback
        self._book_state: dict = {}
        # venue slug -> wall ts of the last transact_time CHANGE
        self._refresh_ts: dict = {}
        self._last_signal_ts: dict = {}         # discovery slug -> ts
        self._skip_keys: set = set()            # (slug, reason) dedupe
        # shadow mode: open would-be trade awaiting its refresh
        self._shadow: Optional[dict] = None
        # probe mode: placement awaiting a fill / open C1 position
        self._pending: Optional[dict] = None
        self._position: Optional[dict] = None

    # ------------------------------------------------------------ config

    @property
    def _cfg(self):
        return self.host.cfg

    @property
    def _mode(self) -> str:
        return (getattr(self._cfg, "c1_mode", "off") or "off").lower()

    # ------------------------------------------------------------ events

    def _emit(self, event: str, **fields) -> None:
        try:
            self.host.reporter.emit(event, slug=self._slug, **fields)
        except Exception:
            pass

    def _learn(self, record: dict) -> None:
        try:
            self.host.reporter.learning(record)
        except Exception:
            pass

    def _skip(self, reason: str, **fields) -> None:
        """Fail-closed refusal, deduped per (window, reason) — the
        tick loop re-evaluates continuously, and one event per
        decision keeps the stream auditable (the bot's discipline
        blocks use the same convention)."""
        key = (self._slug, reason)
        if key in self._skip_keys:
            return
        self._skip_keys.add(key)
        self._emit("c1_skip", reason=reason, mode=self._mode, **fields)
        self._learn({"record": "c1_skip", "window_slug": self._slug,
                     "reason": reason, "mode": self._mode, **fields})
        log.info("C1 skip (%s): %s", self._mode, reason)

    # ------------------------------------------------- book-state feed

    def on_book_snapshot(self, venue_slug, yes_bids, yes_offers,
                         transact_time) -> None:
        """Chained US book snapshot callback (see module docstring).

        Runs in the book feed's task: cheap, sync, never raises.
        A transact_time change for the slug records a venue refresh.
        """
        try:
            up_ask = _best(yes_offers)
            up_bid = _best(yes_bids)
            # DOWN book is the YES book mirrored through 1 - p.
            down_ask = ((round(1.0 - yes_bids[0]["price"], 4),
                         float(yes_bids[0]["size"]))
                        if yes_bids else None)
            down_bid = ((round(1.0 - yes_offers[0]["price"], 4),
                         float(yes_offers[0]["size"]))
                        if yes_offers else None)
            prev = self._book_state.get(venue_slug)
            if (transact_time is not None and prev is not None
                    and prev.get("tt") is not None
                    and transact_time != prev["tt"]):
                self._refresh_ts[venue_slug] = self._now()
            self._book_state[venue_slug] = {
                "tt": transact_time, "ts": self._now(),
                "up_ask": up_ask, "up_bid": up_bid,
                "down_ask": down_ask, "down_bid": down_bid,
            }
        except Exception:
            pass

    def _venue_slug(self) -> Optional[str]:
        fn = getattr(self.host, "_current_venue_slug_us", None)
        if fn is not None:
            try:
                slug = fn()
                if slug:
                    return slug
            except Exception:
                pass
        return self._slug

    # ------------------------------------------------------------ window

    def _roll(self, slug: str) -> None:
        if self._position is not None:
            self._emit("c1_position_closed", reason="window_roll",
                       leg=self._position["label"])
        self._slug = slug
        self._skip_keys.clear()
        self._shadow = None
        self._pending = None
        self._position = None

    # ------------------------------------------------------------ tick

    async def on_tick(self) -> None:
        mode = self._mode
        if mode not in ("shadow", "probe"):
            return
        window = self.host.window
        if window is None:
            return
        now = self._now()
        if window.slug != self._slug:
            self._roll(window.slug)
        await self._manage(now, mode)
        if (self._position is not None or self._pending is not None
                or self._shadow is not None):
            return
        await self._detect(now, mode)

    # -------------------------------------------------------- management

    async def _manage(self, now: float, mode: str) -> None:
        if mode == "shadow":
            self._manage_shadow(now)
            return
        # probe: resolve a pending placement into a position
        if self._pending is not None:
            pend = self._pending
            pos = self.host.strategy.position
            if pos is not None and pos.label == pend["label"] and \
                    getattr(pos, "token_id", pend["token_id"]) \
                    == pend["token_id"]:
                self._position = {
                    "label": pend["label"], "token_id": pend["token_id"],
                    "entry_ts": pend["ts"], "exit_attempted": False,
                    "exit_attempt_ts": None,
                }
                self._pending = None
                self._emit("c1_filled", leg=pend["label"],
                           shares=round(pos.shares, 4),
                           entry_price=pos.entry_price)
            elif pos is not None:
                self._emit("c1_entry_unconfirmed", leg=pend["label"],
                           reason="superseded_by_other_position")
                self._pending = None
            elif not self.host._open_orders and \
                    now - pend["ts"] > PENDING_TIMEOUT_SECONDS:
                # IOC results are terminal at read-back and the bot's
                # TTL flow resolves anything else within ~5 s: no
                # position and no working order means the placement
                # was refused by a gate or filled nothing.
                self._emit("c1_entry_unconfirmed", leg=pend["label"],
                           reason="no_fill_or_refused")
                self._pending = None
            return
        if self._position is None:
            return
        c1pos = self._position
        pos = self.host.strategy.position
        if pos is None:
            # Closed — by our refresh exit or by the standard rules;
            # either way the bot's own exit event/post-mortem is the
            # record. Nothing further for C1 to do.
            self._position = None
            return
        if c1pos["exit_attempted"]:
            if now - (c1pos["exit_attempt_ts"] or now) \
                    > HANDOFF_GRACE_SECONDS:
                self._emit("c1_exit_handoff", leg=c1pos["label"],
                           reason="position_survived_refresh_exit")
                log.info("C1: position survived the refresh exit — "
                         "standard exit rules own it from here")
                self._position = None
            return
        vslug = self._venue_slug()
        refreshed = self._refresh_ts.get(vslug, 0.0) > c1pos["entry_ts"]
        held = now - c1pos["entry_ts"]
        if refreshed or held >= float(self._cfg.c1_max_hold_seconds):
            await self._attempt_exit(
                now, "refresh" if refreshed else "max_hold")

    def _manage_shadow(self, now: float) -> None:
        sh = self._shadow
        if sh is None:
            return
        vslug = self._venue_slug()
        refreshed = self._refresh_ts.get(vslug, 0.0) > sh["ts"]
        timed_out = now - sh["ts"] >= float(self._cfg.c1_max_hold_seconds)
        if not (refreshed or timed_out):
            return
        bid = None
        if refreshed:
            state = self._book_state.get(vslug) or {}
            raw = state.get("up_bid" if sh["label"] == "UP"
                            else "down_bid")
            bid = raw[0] if raw else None
        if bid is None:
            up_book, down_book = self.host._books_for_window()
            book = up_book if sh["label"] == "UP" else down_book
            best = book.best_bid() if book is not None else None
            bid = best[0] if best else None
        ev = None
        if bid is not None:
            ask = sh["ask"]
            ev = round(bid - ask - NET_FEE_COEF * ask * (1.0 - ask)
                       - NET_FEE_COEF * bid * (1.0 - bid), 4)
        fields = {"leg": sh["label"], "ask_stale": sh["ask"],
                  "shares": sh["shares"], "bid_next": bid,
                  "ev_b_share_net": ev,
                  "exit_trigger": "refresh" if refreshed else "max_hold",
                  "held_seconds": round(now - sh["ts"], 1)}
        self._emit("c1_shadow_exit", **fields)
        self._learn({"record": "c1_shadow_exit",
                     "window_slug": self._slug, **fields})
        self._shadow = None

    async def _attempt_exit(self, now: float, trigger: str) -> None:
        host = self.host
        c1pos = self._position
        pos = host.strategy.position
        c1pos["exit_attempted"] = True
        c1pos["exit_attempt_ts"] = now
        up_book, down_book = host._books_for_window()
        book = up_book if c1pos["label"] == "UP" else down_book
        best = book.best_bid() if book is not None else None
        if best is None:
            self._emit("c1_exit_handoff", leg=c1pos["label"],
                       reason="no_bid_at_refresh_exit")
            return
        bid_price = best[0]
        latest = host.spot_feed.latest()
        spot = latest[0] if latest else 0.0
        signal = Signal(
            kind="SELL", label=c1pos["label"],
            token_id=c1pos["token_id"], limit_price=bid_price,
            shares=pos.shares, usdc=round(pos.shares * bid_price, 4),
            fair=bid_price, edge_cents=0.0, reason="c1_refresh_capture",
            exit_rule="c1_refresh_exit", exit_bid_price=bid_price,
            c1=True)
        self._emit("c1_exit_attempt", leg=c1pos["label"],
                   price=bid_price, shares=round(pos.shares, 4),
                   trigger=trigger)
        log.info("C1 EXIT (%s): SELL %s %.2f sh @ bid %.3f",
                 trigger, c1pos["label"], pos.shares, bid_price)
        await host._execute(signal, spot)

    # --------------------------------------------------------- detection

    async def _detect(self, now: float, mode: str) -> None:
        host = self.host
        cfg = self._cfg
        window = host.window
        tau = window.seconds_remaining()
        if tau <= float(cfg.c1_min_tau_seconds) \
                or tau > float(cfg.c1_max_tau_seconds):
            return  # tau band is continuous state, not a failure
        last = self._last_signal_ts.get(window.slug, 0.0)
        if now - last < float(cfg.c1_spacing_seconds):
            return
        latest = host.spot_feed.latest()
        if latest is None:
            self._skip("no_spot")
            return
        spot, spot_ts = latest
        if now - spot_ts > 3.0:
            self._skip("stale_spot", spot_age_seconds=round(now - spot_ts, 2))
            return
        p_prev = host.spot_feed.price_at_or_before(spot_ts - 60.0)
        if p_prev is None or p_prev <= 0:
            return  # warm-up: <60 s of spot history — not a failure
        ret_bps = (spot / p_prev - 1.0) * 1e4
        if abs(ret_bps) < float(cfg.c1_move_bps):
            return
        label = "UP" if ret_bps > 0 else "DOWN"
        token = window.token_for(label)

        # ---- fail-closed gauntlet (any doubt -> no action) ----
        if host.strategy.position is not None:
            self._skip("position_open", leg=label)
            return
        if host._open_orders:
            self._skip("unresolved_order", leg=label,
                       open_orders=len(host._open_orders))
            return
        gateway = host.gateway
        if gateway is not None:
            if gateway.lock_engaged():
                self._skip("entry_lock", leg=label)
                return
            reason = gateway.check_leg_already_filled(token)
            if reason:
                self._skip("leg_already_filled", leg=label)
                return
            reason = gateway.check_leg_frozen(token)
            if reason:
                self._skip("leg_frozen", leg=label)
                return
        up_book, down_book = host._books_for_window()
        meta = host._books_meta or {}
        if meta.get("source") != "us":
            self._skip("book_source", leg=label,
                       source=meta.get("source"))
            return
        book = up_book if label == "UP" else down_book
        if book is None:
            self._skip("no_book", leg=label)
            return
        if book.age_seconds() > float(cfg.entry_max_book_age_seconds):
            self._skip("stale_book", leg=label,
                       book_age_seconds=round(book.age_seconds(), 2))
            return
        best_ask = book.best_ask()
        if best_ask is None:
            self._skip("no_ask", leg=label)
            return
        ask_price, ask_size = best_ask
        if ask_price <= 0 or ask_price >= 1.0 or ask_size <= 0:
            self._skip("bad_ask", leg=label, ask=ask_price)
            return

        # ---- sizing: the gateway's aggregate cap is authoritative ----
        if gateway is not None:
            headroom = gateway.cap_headroom_usd(token)
        else:
            headroom = float(cfg.max_position_size_usdc)
        size_usdc = min(headroom, float(cfg.c1_max_size_usdc))
        shares = math.floor(min(size_usdc / ask_price, ask_size) * 100) / 100
        min_shares = float(getattr(window, "min_order_size", 0.0) or 0.0)
        if shares <= 0 or (min_shares and shares < min_shares):
            self._skip("headroom_too_small", leg=label,
                       headroom_usdc=round(headroom, 2),
                       ask=ask_price, shares=shares)
            return
        cost = round(shares * ask_price, 4)

        vslug = self._venue_slug()
        state = self._book_state.get(vslug) or {}
        fields = {
            "leg": label, "ret60_bps": round(ret_bps, 2),
            "ask": ask_price, "ask_size": ask_size,
            "shares": shares, "size_usdc": cost,
            "tau_seconds": round(tau, 1), "spot": spot,
            "tt_state": state.get("tt"),
        }
        self._last_signal_ts[window.slug] = now
        self._emit("c1_signal", mode=mode, **fields)
        self._learn({"record": "c1_signal", "window_slug": window.slug,
                     "mode": mode, **fields})
        log.info("C1 SIGNAL (%s): %s ret60 %+.1f bps — lift %.2f sh "
                 "@ %.3f ($%.2f)", mode, label, ret_bps, shares,
                 ask_price, cost)

        if mode == "shadow":
            self._shadow = {"label": label, "ask": ask_price,
                            "shares": shares, "ts": now}
            return

        # ---- probe: real IOC lift through the bot's entry path ----
        signal = Signal(
            kind="BUY", label=label, token_id=token,
            limit_price=ask_price, shares=shares, usdc=cost,
            fair=ask_price, edge_cents=0.0, reason="c1_stale_quote",
            ask_price=ask_price, execution_style="taker",
            rr_override={"applied": False, "c1": True},
            c1=True, time_in_force="IOC")
        self._pending = {"label": label, "token_id": token, "ts": now,
                         "shares": shares, "ask": ask_price}
        await host._execute(signal, spot)
