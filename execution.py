"""
execution.py — Execution adapters.

The strategy talks to ONE interface (ExecutionAdapter) with two
implementations:

  * DryRunAdapter — FULLY WORKING. Simulates orders against the live
    public order book (book.py): marketable limit orders fill by walking
    the visible book, the rest rest until the TTL cancel, exactly like
    the live flow. Runs the identical Kelly/greed sizing path as live, so
    dry-run results reflect real sizing behavior. This is the default
    (DRY_RUN=true).

  * PolymarketUSAdapter — IMPLEMENTED 2026-10-17 against the official
    Polymarket US docs (docs.polymarket.us) and the official
    `polymarket-us` Python SDK (v2.4.1; method/field surface read from
    the installed package, not guessed). Verified facts it is built on:
      - Base URL https://api.polymarket.us; auth = Ed25519 keypair
        (Key ID + Secret Key from polymarket.us/developer); the SDK
        signs requests itself (raw REST would use X-PM-Access-Key /
        X-PM-Timestamp / X-PM-Signature; signature = Ed25519 over
        timestamp + method + path, timestamps within 30 s — docs
        "Authentication" page).
      - The venue trades by market SLUG. Order intents:
        BUY_LONG (buy YES/Up), BUY_SHORT (buy NO/Down),
        SELL_LONG (sell YES/Up), SELL_SHORT (sell NO/Down).
      - CRITICAL pricing rule (docs + SDK guides): `price.value` ALWAYS
        refers to the YES side, whatever the intent. Buying Down at p
        means BUY_SHORT with YES price (1 - p); this adapter converts in
        exactly one place (`_intent_and_yes_price`) and converts fill
        prices back the same way.
      - Time-in-force offered: GTC / GTD / IOC / FOK. We place GTC and
        enforce the bot's 5-second TTL with an explicit cancel (the same
        client-side TTL design as dry-run).
      - Order object reports cumQuantity (filled shares), state
        (ORDER_STATE_*), avgPx (YES-side Amount) and
        commissionNotionalTotalCollected — enough for exact final-fill
        reads after a cancel.
      - Balances come from Account.balances(): a list of UserBalance
        per currency. Sizing uses ONLY the USD row's `buyingPower` —
        see get_available_balance for why the other fields lie.
      - API latency through this VM's egress proxy is high (~18 s for a
        balances call), so the SDK client is built with timeout=60 s
        (SDK default is 30 s) and every orders.create is timed. A
        create that fails ambiguously (timeout / connection error /
        5xx / missing order id) is NEVER blind-retried: the adapter
        reconciles via orders.list (adopt the landed order, or confirm
        it absent) before reporting any outcome — see
        _reconcile_create. (Motivating incident: 2026-10-17, the bot's
        first live create raised "Request timed out" under the 30 s
        default; the order had in fact never landed, verified manually
        — but the bot could not know that without reconciliation.)
    Remaining ambiguities are flagged AMBIGUOUS(US-DOCS) inline and in
    the README rather than guessed silently.

    Live trading stays OFF by default: main.py refuses LIVE unless
    DRY_RUN=false AND credentials are present AND this adapter is
    complete (LIVE_IMPLEMENTED=True). Flipping DRY_RUN is the operator's
    explicit decision.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Optional

import netutil  # noqa: F401 — the SDK's HTTP layer needs the sanitized proxy env
from book import BookCache, OrderBook
from callbudget import CallBudget
from config import Config
from discovery import MarketWindow
from fillsim import BookSeries, simulate_fill
from latency import LatencyTracker
from strategy import Position

log = logging.getLogger("execution")

# --- Polymarket US SDK error classification (create ambiguity) --------------
# A create that fails with a transport error or a server error may or
# may not have reached the matching engine — its outcome is AMBIGUOUS
# and must be reconciled via orders.list before any verdict. A 4xx-class
# rejection (bad request, auth, permission, not found, rate limit) is
# definitive: the venue refused the order, nothing landed.
try:
    from polymarket_us import APIConnectionError as _SdkConnectionError
    from polymarket_us import InternalServerError as _SdkServerError

    _AMBIGUOUS_CREATE_ERROR_TYPES: tuple = (_SdkConnectionError, _SdkServerError)
except Exception:  # SDK surface changed — fall back to class-name matching
    _AMBIGUOUS_CREATE_ERROR_TYPES = ()

_AMBIGUOUS_CREATE_ERROR_NAMES = {
    "APITimeoutError", "APIConnectionError", "InternalServerError",
}


def _is_ambiguous_create_error(exc: BaseException) -> bool:
    if _AMBIGUOUS_CREATE_ERROR_TYPES and isinstance(exc, _AMBIGUOUS_CREATE_ERROR_TYPES):
        return True
    return any(cls.__name__ in _AMBIGUOUS_CREATE_ERROR_NAMES
               for cls in type(exc).__mro__)


@dataclass
class OrderResult:
    order_id: str
    status: str            # filled | partial | open | cancelled | rejected
    filled_shares: float = 0.0
    avg_price: float = 0.0
    fee_paid: float = 0.0
    message: str = ""
    # Gateway contract: False means the order's true fill state is NOT
    # known (read-back failed, or an ambiguous create whose absence
    # could not be confirmed). The execution gateway keeps its entry
    # lock engaged while any result is unconfirmed — stacking orders
    # on unknown fill state is exactly the 2026-10-17 failure mode.
    confirmed: bool = True
    # Cancel verification (2026-12-08): True when this result's fill
    # totals were CORRECTED from the venue positions record because
    # the order read-back disagreed with what the venue actually
    # holds (the 2026-12-07 secret-fill shape: cancels reported
    # filled_shares=0.0 against a real 28.4 sh position). Set only by
    # Bot._cancel_and_verify; the totals are venue truth, confirmed.
    venue_corrected: bool = False


@dataclass
class _OpenOrder:
    order_id: str
    instrument_id: str
    side: str              # BUY | SELL
    limit_price: float
    shares: float
    filled_shares: float = 0.0
    fill_cost: float = 0.0  # sum(filled * price), for VWAP
    fee_paid: float = 0.0
    # CLASS 11 FIX (2026-11-23): the exact cash this order reserved at
    # placement. cancel_order releases THIS amount in full, whatever
    # the fill outcome — the pre-fix code recomputed the release as
    # (shares - filled_shares) * limit_price at cancel time, so any
    # portion that had filled kept its reservation forever.
    reserved_amount: float = 0.0
    placed_ts: float = field(default_factory=time.time)


class ExecutionAdapter(ABC):
    """Venue interface. `instrument_id` is the Up/Down leg identifier from
    discovery (the global token id today); adapters map it to whatever
    the venue needs (for Polymarket US: market slug + side intent)."""

    LIVE_IMPLEMENTED: bool = False

    @abstractmethod
    async def place_limit_order(
        self, *, window: MarketWindow, label: str, instrument_id: str,
        side: str, limit_price: float, shares: float,
        time_in_force: Optional[str] = None,
    ) -> OrderResult:
        ...

    @abstractmethod
    async def cancel_order(self, order_id: str) -> OrderResult:
        """Cancel and return the FINAL fill totals for the order."""
        ...

    @abstractmethod
    async def get_available_balance(self) -> float:
        ...

    async def get_market_position(self, slug: str) -> Optional[dict]:
        """Venue-truth position for one market slug:
        {"qty_bought", "qty_sold", "net"} in YES-side shares, or None
        when the venue reports no position (or the venue has no such
        concept, e.g. dry-run's bot-exclusive simulated account — the
        venue-truth guard then has nothing to reconcile against).
        Live implementations raise on transport failure so the caller
        can fail closed."""
        return None

    async def get_order_status(self, order_id: str) -> Optional["OrderResult"]:
        """Read back one order's CURRENT state (cancel verification /
        exit confirmation channel). Returns a CONFIRMED OrderResult,
        or None when the read failed or the venue has no such surface
        (dry-run) — None means UNKNOWN, never 'no fills'."""
        return None

    async def find_open_order(self, *, slug: str, label: str, side: str,
                              limit_price: float, shares: float,
                              tick_size: float,
                              window_start_ts: float) -> Optional["OrderResult"]:
        """Idempotent-placement lookup: find an EXISTING open order
        at the venue equivalent to the contemplated one (same market,
        intent, price, quantity, created inside this window) — e.g.
        an order this bot placed before a restart whose journal entry
        is still working. Returns its confirmed OrderResult, or None
        when no equivalent open order exists OR the lookup is
        unsupported/failed (callers treat None conservatively)."""
        return None

    async def settle_position(self, position: Position, won: bool) -> None:
        """Called at window end if a position is still open. Default: log
        only (the real venue settles automatically)."""
        log.warning("Position still open at window end: %s %.2f sh (won=%s)",
                    position.label, position.shares, won)


# ---------------------------------------------------------------------------
# Dry-run adapter (simulation against the live public book)
# ---------------------------------------------------------------------------

class DryRunAdapter(ExecutionAdapter):
    LIVE_IMPLEMENTED = False  # simulation by definition

    def __init__(self, cfg: Config, book_cache: BookCache,
                 pricing_cache: Optional[BookCache] = None):
        self.cfg = cfg
        self.cache = book_cache
        # CLASS 9 STOP-EXECUTION REWRITE (2026-10-27): the strategy
        # prices exits off the PRICING book (the US venue book when
        # fresh, else the global fallback — bot._books_for_window),
        # but this adapter used to fill every order by walking the
        # GLOBAL book only. When the two books disagreed by >1c, a
        # stop SELL at (US bid - 1c) found no global bids and sat
        # unfilled while the market collapsed — the 2026-10-27 18:45
        # window's stop sat 97s and filled 25c under threshold
        # (persistence 108.85s). SELLs now walk the pricing book when
        # it is fresh for the token (same staleness rule the strategy
        # uses); BUYs keep the global-book walk (entry-side fill
        # realism is a separate quant question, not this change).
        self.pricing_cache = pricing_cache
        self.cash: float = cfg.dry_run_starting_balance_usdc
        self._reserved: float = 0.0     # cash reserved by resting BUY orders
        self._orders: dict[str, _OpenOrder] = {}
        # CLASS 17 FIX (2026-11-23): sellable shares per instrument,
        # built ONLY from this adapter's own BUY fills (plus positions
        # seeded via note_restored_position after a restart). A SELL
        # fill credits cash for at most the shares the sim actually
        # holds, so duplicate exit orders for one position close —
        # the strategy re-signals take-profit/capture exits every
        # tick while one rests, and each duplicate used to "fill" in
        # full against the book and re-credit the full proceeds
        # (incidents.md Class 17: a TP with ~11 exit events credited
        # ~11x its true proceeds). Presence of a key marks an open
        # position episode for the instrument.
        self._inventory: dict[str, float] = {}
        # PHASE 1 REALISTIC FILLS (prompt 01, 2026-11-08): with
        # PAPER_FILL_MODEL=realistic (default), fills come from
        # fillsim.simulate_fill over the US book's snapshot HISTORY
        # (both BUY and SELL — superseding the Class 9 SELL-only
        # pricing-book walk, which remains the legacy behavior).
        # The history is fed by the pricing cache's snapshot listener;
        # orders resolve at their TTL cancel read, exactly like
        # deferred live fills (bot.py already handles place-time 0 +
        # cancel-time fills as a first-class path). "legacy" keeps
        # every behavior below this comment exactly as it was.
        self.fill_model = (cfg.paper_fill_model
                           if cfg.paper_fill_model in ("realistic", "legacy")
                           else "realistic")
        self._series: dict[str, BookSeries] = {}
        if pricing_cache is not None:
            pricing_cache.snapshot_listener = self._note_book_snapshot
        # Present for interface uniformity with the live adapter; the
        # dry-run makes no venue calls, so it stays empty and the
        # latency gate runs in shadow mode on the default RTT.
        self.latency = LatencyTracker(cfg.latency_stats_window)
        # Same uniformity for the item-8 venue-call budget: the
        # dry-run adapter makes no venue calls, so it holds None and
        # bot.py's budget wiring (deferred events, US book poller)
        # simply does not engage in paper mode.
        self.call_budget = None

    @property
    def fill_basis(self) -> str:
        """The fill_basis stamped on post-mortems (edge_report
        --fill-basis separates the eras by this string)."""
        return self.fill_model

    def _note_book_snapshot(self, book: OrderBook) -> None:
        series = self._series.get(book.asset_id)
        if series is None:
            series = self._series[book.asset_id] = BookSeries()
        series.add(book.last_update_ts, book.bids, book.asks)
        # Orders resolve within seconds; keep 15 min of history.
        series.prune_before(book.last_update_ts - 900.0)

    def _sim_delay_seconds(self) -> float:
        """Phase 1 rule 1.2 delay: the live p95 create RTT when the
        tracker knows one, else PAPER_FILL_DELAY_MS."""
        p95 = self.latency.p95_seconds("create")
        if p95 is not None:
            return p95
        return self.cfg.paper_fill_delay_ms / 1000.0

    # -- helpers ---------------------------------------------------------------
    def _fee(self, price: float, shares: float) -> float:
        """Polymarket-style formula fee: coeff * p * (1-p) * shares.
        Zero unless FEE_TAKER_COEFF is configured (see config.py TODO)."""
        return self.cfg.fee_taker_coeff * price * (1.0 - price) * shares

    async def get_available_balance(self) -> float:
        return max(0.0, self.cash - self._reserved)

    def _fill_book(self, instrument_id: str, side: str) -> Optional["OrderBook"]:
        """The book a fill walks. SELLs (exits) walk the PRICING book
        when it is fresh for the token — the book the strategy priced
        the exit from, so a marketable stop limit fills at placement
        instead of waiting for the global book to agree with the US
        book. BUYs and stale/absent pricing books use the global
        cache, exactly as before."""
        if side == "SELL" and self.pricing_cache is not None:
            book = self.pricing_cache.get(instrument_id)
            if (book is not None
                    and book.age_seconds() <= self.cfg.us_book_stale_seconds
                    and book.best_bid() is not None):
                return book
        return self.cache.get(instrument_id)

    # -- orders ------------------------------------------------------------------
    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares,
                                time_in_force=None) -> OrderResult:
        # time_in_force is accepted for interface parity with the
        # live adapter; the simulator's TTL-cancel flow owns order
        # expiry here (IOC is a live-path concept).
        order_id = f"dry-{uuid.uuid4().hex[:12]}"
        order = _OpenOrder(order_id, instrument_id, side, limit_price, shares)
        self._orders[order_id] = order

        if self.fill_model == "realistic":
            # No fill is computed at placement: the order is matched
            # at its cancel read against the first US snapshot at or
            # after placed_ts + delay (fillsim rules). Reserve cash
            # for the full BUY, as the legacy path does for its
            # unfilled remainder.
            if side == "BUY":
                order.reserved_amount = shares * limit_price
                self._reserved += order.reserved_amount
            log.info(
                "DRY(realistic) %s %s %s %.2f sh @ limit %.3f -> open "
                "(fill evaluated at cancel; delay %.2fs)",
                side, label, window.slug, shares, limit_price,
                self._sim_delay_seconds())
            return OrderResult(order_id, "open", 0.0, 0.0, 0.0,
                               "dry-run realistic (deferred to cancel)")

        book = self._fill_book(instrument_id, side)
        filled, vwap = 0.0, 0.0
        if book is not None:
            filled, vwap, _ = book.walk(side, limit_price, shares)
            if filled > 0:
                self._apply_fill(order, filled, vwap)
        status = (
            "filled" if order.filled_shares >= shares - 1e-9
            else "partial" if order.filled_shares > 0
            else "open"
        )
        # Reserve cash for the unfilled remainder of a BUY so concurrent
        # sizing can't double-spend the same simulated balance.
        if side == "BUY" and order.filled_shares < shares:
            order.reserved_amount = (shares - order.filled_shares) * limit_price
            self._reserved += order.reserved_amount
        log.info(
            "DRY %s %s %s %.2f sh @ limit %.3f -> %s (filled %.2f @ %.3f, fee $%.4f)",
            side, label, window.slug, shares, limit_price, status,
            order.filled_shares, self._avg(order),
            order.fee_paid,
        )
        return OrderResult(order_id, status, order.filled_shares,
                           self._avg(order), order.fee_paid, "dry-run")

    def _avg(self, order: _OpenOrder) -> float:
        return order.fill_cost / order.filled_shares if order.filled_shares > 0 else 0.0

    def _release_reservation(self, order: _OpenOrder) -> None:
        """CLASS 11 FIX (2026-11-23): release the order's FULL original
        reservation at cancel, regardless of how much filled. The
        pre-fix release was (shares - filled_shares) * limit_price
        computed AFTER any cancel-time fill, so the filled portion's
        reservation leaked permanently: the available balance
        (cash - _reserved) was debited once by the reservation and
        again by the fill's cash debit — ~2x cost per entry — until a
        restart zeroed _reserved and the balance jumped by ~the sum
        of the process's entry costs (incidents.md Class 11, solved
        to the cent 2026-11-10)."""
        if order.reserved_amount:
            self._reserved = max(0.0, self._reserved - order.reserved_amount)
            order.reserved_amount = 0.0

    def note_restored_position(self, instrument_id: str,
                               shares: float) -> None:
        """Seed sellable inventory for a position restored from
        persisted state after a restart (bot.reconcile_persisted_
        position). The fresh adapter never saw the original BUY
        fills; without the seed, the Class 17 inventory cap would
        treat the restored position's exit as unbacked."""
        if shares > 0:
            self._inventory[instrument_id] = (
                self._inventory.get(instrument_id, 0.0) + shares)

    def _apply_fill(self, order: _OpenOrder, filled: float, vwap: float,
                    fee: Optional[float] = None) -> None:
        if order.side == "SELL":
            # CLASS 17 FIX (2026-11-23): credit at most the shares
            # the sim holds for this instrument. An instrument with
            # no open episode (a position this adapter never bought —
            # e.g. restored state whose seed was missed) credits its
            # first sale in full ONCE and opens the episode empty, so
            # a duplicate of that sale still credits nothing.
            held = self._inventory.get(order.instrument_id)
            if held is not None and filled > held:
                if fee is not None and filled > 0:
                    fee = fee * held / filled
                filled = held
            if filled <= 0:
                return
        fee = self._fee(vwap, filled) if fee is None else fee
        order.filled_shares += filled
        order.fill_cost += filled * vwap
        order.fee_paid += fee
        if order.side == "BUY":
            self.cash -= filled * vwap + fee
            self._inventory[order.instrument_id] = (
                self._inventory.get(order.instrument_id, 0.0) + filled)
        else:
            self.cash += filled * vwap - fee
            if order.instrument_id in self._inventory:
                self._inventory[order.instrument_id] -= filled
            else:
                self._inventory[order.instrument_id] = 0.0

    async def cancel_order(self, order_id: str) -> OrderResult:
        order = self._orders.pop(order_id, None)
        if order is None:
            return OrderResult(order_id, "cancelled", message="unknown order")
        if self.fill_model == "realistic":
            return self._cancel_realistic(order)
        # MAKER RESTING-FILL SIMULATION (Phase 2, 2026-10-20): a
        # resting BUY whose limit is at/through the book's best ask
        # by cancel time is deemed to have been hit during its rest
        # (a taker crossed down to our bid); it fills AT OUR LIMIT
        # (the maker price) up to the ask depth at that level. The
        # pre-Phase-2 simplification ("resting size never fills") is
        # kept for everything else — in particular SELLs (exits are
        # taker by design) and BUYs the book never traded down to.
        if order.side == "BUY" and order.filled_shares < order.shares:
            book = self.cache.get(order.instrument_id)
            best = book.best_ask() if book is not None else None
            if best is not None and best[0] <= order.limit_price + 1e-9:
                depth = sum(s for p, s in book.asks.items()
                            if p <= order.limit_price + 1e-9)
                qty = min(order.shares - order.filled_shares, depth)
                if qty > 0:
                    self._apply_fill(order, qty, order.limit_price)
                    log.info("DRY maker fill %s: %.2f sh @ %.3f "
                             "(book traded down to the resting bid)",
                             order_id, qty, order.limit_price)
        # CLASS 11 FIX: release the full original reservation (the
        # pre-fix code released only the post-maker-fill remainder,
        # leaking the maker-filled portion — see _release_reservation).
        self._release_reservation(order)
        # Simulation simplification (documented): apart from the
        # maker case above, resting size does NOT fill during the TTL
        # window — the marketable portion filled (or didn't) at
        # placement. Real books may fill resting orders; the live
        # adapter reports true fills from the venue instead.
        log.info("DRY cancel %s: final filled %.2f/%.2f sh @ %.3f",
                 order_id, order.filled_shares, order.shares, self._avg(order))
        return OrderResult(order_id, "cancelled", order.filled_shares,
                           self._avg(order), order.fee_paid, "dry-run TTL cancel")

    def _cancel_realistic(self, order: _OpenOrder) -> OrderResult:
        """Phase 1: resolve a realistic-mode order at its cancel read
        by matching it against the US book snapshot series (fillsim).
        Fees are the venue taker formula (US_FEE_COEFFICIENT) on every
        filled portion, always — rule 1.4."""
        series = self._series.get(order.instrument_id)
        outcome = simulate_fill(
            series, side=order.side, limit_price=order.limit_price,
            shares=order.shares, signal_ts=order.placed_ts,
            delay_seconds=self._sim_delay_seconds(),
            stale_seconds=self.cfg.us_book_stale_seconds,
            queue_fraction=self.cfg.paper_queue_fraction,
            fee_coeff=self.cfg.us_fee_coefficient,
            until_ts=time.time())
        if outcome.filled_shares > 0:
            self._apply_fill(order, outcome.filled_shares, outcome.vwap,
                             fee=outcome.fee)
        # CLASS 11 FIX: release the full original reservation — the
        # pre-fix code released only the unfilled remainder, so every
        # filled share's reservation leaked (see _release_reservation).
        self._release_reservation(order)
        log.info("DRY(realistic) cancel %s: %s — filled %.2f/%.2f sh @ %.3f "
                 "(taker %.2f, resting %.2f, fee $%.4f)",
                 order.order_id, outcome.reason, order.filled_shares,
                 order.shares, self._avg(order), outcome.taker_shares,
                 outcome.resting_shares, order.fee_paid)
        return OrderResult(order.order_id, "cancelled", order.filled_shares,
                           self._avg(order), order.fee_paid,
                           f"dry-run realistic ({outcome.reason})")

    async def settle_position(self, position: Position, won: bool) -> None:
        payout = position.shares * 1.0 if won else 0.0
        self.cash += payout
        # The position episode is over (CLASS 17 bookkeeping): drop
        # the instrument's sellable inventory so a later position on
        # the same token starts from its own BUY fills.
        self._inventory.pop(position.token_id, None)
        log.info("DRY settle %s %.2f sh won=%s -> payout $%.2f, cash $%.2f",
                 position.label, position.shares, won, payout, self.cash)


# ---------------------------------------------------------------------------
# Polymarket US adapter (IMPLEMENTED against docs.polymarket.us + SDK 2.4.1)
# ---------------------------------------------------------------------------

_INTENTS = {
    ("BUY", "UP"): "ORDER_INTENT_BUY_LONG",
    ("BUY", "DOWN"): "ORDER_INTENT_BUY_SHORT",
    ("SELL", "UP"): "ORDER_INTENT_SELL_LONG",
    ("SELL", "DOWN"): "ORDER_INTENT_SELL_SHORT",
}

_STATE_MAP = {
    "ORDER_STATE_FILLED": "filled",
    "ORDER_STATE_PARTIALLY_FILLED": "partial",
    "ORDER_STATE_NEW": "open",
    "ORDER_STATE_PENDING_NEW": "open",
    "ORDER_STATE_PENDING_RISK": "open",
    "ORDER_STATE_PENDING_REPLACE": "open",
    "ORDER_STATE_PENDING_CANCEL": "open",
    "ORDER_STATE_CANCELED": "cancelled",
    "ORDER_STATE_EXPIRED": "cancelled",
    "ORDER_STATE_REJECTED": "rejected",
    "ORDER_STATE_REPLACED": "open",
}


def _intent_and_yes_price(side: str, label: str, leg_price: float,
                          tick_size: float) -> tuple[str, str]:
    """THE one place YES-side price conversion happens.

    Polymarket US prices every order off the YES (Up) side: for the Down
    leg, the YES price is (1 - leg_price). Returns (intent, price_str)
    with the price quantized to the market tick.
    """
    intent = _INTENTS[(side, label)]
    yes_price = leg_price if label == "UP" else 1.0 - leg_price
    tick = Decimal(str(tick_size)) if tick_size and tick_size > 0 else Decimal("0.001")
    quantized = (Decimal(str(yes_price)) / tick).quantize(Decimal("1")) * tick
    decimals = max(0, -tick.as_tuple().exponent)
    return intent, f"{quantized:.{decimals}f}"


def _leg_price_from_yes(yes_value: str | float, label: str) -> float:
    """Convert a venue-reported YES-side price back to the leg's price."""
    p = float(yes_value)
    return p if label == "UP" else 1.0 - p


def _venue_order_kind(order: dict) -> str:
    """Classify ONE execution leg's order in a venue TRADE activity,
    mirroring tools/forensics.py's side_kind (payload-only tiers; the
    bot-order-id tier is unavailable at this layer, and the AUTOMATIC
    fingerprint covers every bot order — the bot always trades via
    API with an explicit ORDER_INTENT_*):

      "manual"       - this account's app order (MANUAL indicator)
      "counterparty" - intent and/or indicator UNDEFINED: in this
                       account's activity view the counterparty's
                       order carries no owner attributes
      "apibot"       - AUTOMATIC indicator (the bot's family)
      "unknown"      - no fingerprint fields at all (legacy payloads
                       and test fixtures)
    """
    moi = order.get("manualOrderIndicator")
    if moi == "MANUAL_ORDER_INDICATOR_MANUAL":
        return "manual"
    if order.get("intent") == "ORDER_INTENT_UNDEFINED" \
            or moi == "MANUAL_ORDER_INDICATOR_UNDEFINED":
        return "counterparty"
    if moi == "MANUAL_ORDER_INDICATOR_AUTOMATIC":
        return "apibot"
    return "unknown"


def _account_order_for_trade(trade: dict) -> dict:
    """The account's OWN order from a venue TRADE activity, or {}
    when it cannot be determined (the caller then skips the activity
    rather than guessing).

    A TRADE activity carries BOTH executions - aggressor and
    passive - and exactly one of them is this account's order; the
    bot's fills are passive whenever a taker crossed its resting
    limit, which is routine for entries and TP exits. Selection
    mirrors tools/forensics.py's classify_fill hierarchy: apibot >
    manual, where a MANUAL leg paired against an AUTOMATIC leg is
    the counterparty's app trade, never the account's. When no leg
    carries an account fingerprint, the account side is taken by
    elimination: a leg fingerprinted counterparty (UNDEFINED)
    cannot be the account's, so a single remaining leg is the
    account's - this also preserves the legacy single-leg payload
    shape. If both legs remain (or none), the side is undetermined.
    """
    legs: list[dict] = []
    for role in ("aggressorExecution", "passiveExecution"):
        order = (trade.get(role) or {}).get("order") or {}
        if order:
            legs.append(order)
    if not legs:
        return {}
    kinds = [_venue_order_kind(o) for o in legs]
    for want in ("apibot", "manual"):
        cands = [o for o, k in zip(legs, kinds) if k == want]
        if len(cands) == 1:
            return cands[0]
        if len(cands) > 1:
            return {}
    rest = [o for o, k in zip(legs, kinds) if k != "counterparty"]
    if len(rest) == 1:
        return rest[0]
    return {}


def us_market_slug(window: MarketWindow) -> str:
    """The Polymarket US *market* slug for a discovery window.

    VERIFIED read-only against the US public API (2026-10-17): the US
    series uses DIFFERENT slugs from global Gamma. The US *event* slug
    is `btc-updown-15m-<YYYY-MM-DD>-<HHMM>z` (UTC window start) and its
    single market's slug — the identifier orders are placed against —
    prefixes that with `cpc-`:
        cpc-btc-updown-15m-2026-10-17-1845z
    The market's outcomes are "Yes"/"No" (Yes = the long/Up side),
    marketSides mark Yes as long=true, minimumTradeQty is 0.01 (so the
    strategy's 2dp fractional shares are acceptable), tick 0.01, and the
    market publishes feeCoefficient 0.0695 (the taker Theta).
    """
    start = window.window_start  # tz-aware UTC datetime from discovery
    return f"cpc-btc-updown-15m-{start:%Y-%m-%d}-{start:%H%M}z"


class PolymarketUSAdapter(ExecutionAdapter):
    """Live execution on Polymarket US via the official `polymarket-us`
    SDK. The SDK client is synchronous; every call is wrapped in
    asyncio.to_thread so the bot's event loop never blocks.

    `client` is injectable for unit tests (a fake SDK client); in
    production it is constructed from the .env Ed25519 credentials.
    Credentials are passed to the SDK constructor only — never logged.
    """

    LIVE_IMPLEMENTED = True

    # SDK request timeout. The SDK default (30 s) is too short for this
    # VM's egress proxy: a read-only balances call took ~18 s end-to-end
    # on 2026-10-17, and the bot's first live orders.create died with
    # "Request timed out". 60 s gives slow-but-healthy calls room to
    # complete; genuinely lost creates are handled by reconciliation,
    # not by retrying.
    SDK_TIMEOUT_SECONDS = 60.0

    # Bounded automatic retry, enforced BY THE SDK (polymarket-us
    # _retry.py): retries apply ONLY to idempotent methods (GET/HEAD/
    # OPTIONS/DELETE) on transient failures (timeouts, connection
    # errors, 408/409/429/5xx) with exponential backoff + jitter.
    # Order placement (POST) is NEVER auto-retried — the API has no
    # idempotency key, so a retried create could double a position;
    # ambiguous creates go through _reconcile_create instead. We pass
    # the value explicitly rather than relying on the SDK default.
    SDK_MAX_RETRIES = 2

    # Create reconciliation: after an ambiguous create failure, poll
    # orders.list for this long before concluding the order is absent.
    RECONCILE_WINDOW_SECONDS = 30.0
    RECONCILE_POLL_SECONDS = 3.0
    # A listed order counts as "ours" if it was created no earlier than
    # this many seconds before we sent the create (clock-skew grace).
    RECONCILE_RECENCY_GRACE_SECONDS = 15.0

    def __init__(self, cfg: Config, client=None):
        missing = cfg.missing_live_credentials()
        if missing:
            raise ValueError(f"Polymarket US credentials missing: {', '.join(missing)}")
        self.cfg = cfg
        if client is None:
            from polymarket_us import PolymarketUS

            client = PolymarketUS(
                key_id=cfg.us_api_key_id,
                secret_key=cfg.us_secret_key,
                api_base_url=cfg.us_api_base_url,
                timeout=self.SDK_TIMEOUT_SECONDS,
                max_retries=self.SDK_MAX_RETRIES,
            )
        self._client = client
        # Venue round-trip telemetry (latency.py): every SDK call this
        # adapter makes is timed into this tracker; bot.py reads the
        # rolling median/p95 for status.json and the entry gate.
        self.latency = LatencyTracker(cfg.latency_stats_window)
        # Phase 2 item 8: venue-call token budget (callbudget.py).
        # Every SDK call in this adapter acquires under its priority
        # class before dispatch (see _timed and place_limit_order).
        # Disabled -> a budget with an effectively infinite refill, so
        # the acquire path is identical and never waits.
        self.call_budget = CallBudget(
            capacity=(cfg.call_budget_capacity
                      if cfg.call_budget_enabled else 1e9),
            refill_per_sec=(cfg.call_budget_refill_per_sec
                            if cfg.call_budget_enabled else 1e9),
            reserve_tokens=cfg.call_budget_reserve_tokens)
        # Instance-level so tests can shrink the reconciliation window.
        self.reconcile_window_seconds = self.RECONCILE_WINDOW_SECONDS
        self.reconcile_poll_seconds = self.RECONCILE_POLL_SECONDS
        # order_id -> {"slug", "label"} so cancels can supply the
        # marketSlug the SDK cancel call requires, and fill prices can
        # be converted back to the traded leg.
        self._orders: dict[str, dict] = {}
        log.info("PolymarketUSAdapter ready (SDK client constructed; "
                 "live trading still gated by DRY_RUN in main.py).")

    # -- helpers ---------------------------------------------------------------
    async def _timed(self, method: str, fn, *args):
        """Run one blocking SDK call in a thread, timing it into the
        latency tracker. ALL venue calls in this adapter go through
        here (or through place_limit_order's explicit create timing),
        so the rolling RTT stats reflect real network conditions.

        Threading: every SDK call already runs via asyncio.to_thread —
        the SDK client is synchronous/httpx-based, and a hung call
        occupies a worker thread, never the strategy's event loop.
        The 60 s SDK timeout bounds how long a thread can be held."""
        # Phase 2 item 8: budget acquisition under the method's
        # priority class (exits never wait; see callbudget.py).
        await self.call_budget.acquire(self._call_class(method))
        started = time.monotonic()
        try:
            return await asyncio.to_thread(fn, *args)
        finally:
            self.latency.record(method, time.monotonic() - started)

    # SDK method name -> call-budget priority class (item 8). The
    # create in place_limit_order bypasses _timed and acquires
    # explicitly under ENTRY or EXIT according to the order side.
    _METHOD_CLASS = {
        "cancel": "exit",
        "positions": "reconciliation",
        "retrieve": "reconciliation",
        "list": "reconciliation",
        "finals": "reconciliation",
        "trade_cashflows": "reconciliation",
        "balances": "telemetry",
        "create": "entry",
    }

    @classmethod
    def _call_class(cls, method: str) -> str:
        return cls._METHOD_CLASS.get(method, "telemetry")

    async def warmup(self) -> None:
        """Pre-warm the SDK's pooled connection at startup: one real
        read-only call pays the TLS + proxy CONNECT cost now instead
        of on the first order. The SDK owns its httpx client (single
        shared instance, keep-alive pooling inherent — httpx default
        keep-alive expiry 5 s); there is no supported option to inject
        a client or tune pool limits, so a warm-up call plus the
        periodic ping (bot.py) is the available connection hygiene."""
        try:
            await self.get_available_balance()
            stats = self.latency.stats()
            log.info("US adapter warm-up complete (RTT median %s ms, p95 %s ms)",
                     stats["median_ms"] if stats else "?",
                     stats["p95_ms"] if stats else "?")
        except Exception as exc:
            log.warning("US adapter warm-up call failed (continuing): %s", exc)

    async def ping(self) -> None:
        """Lightweight read-only latency probe (balances). bot.py calls
        this when no venue call has happened recently, keeping both
        the RTT stats fresh and the pooled connection warm."""
        try:
            await self.get_available_balance()
        except Exception as exc:
            log.debug("US latency ping failed: %s", exc)

    async def get_market_position(self, slug: str) -> Optional[dict]:
        """Venue truth for one market: client.portfolio.positions().

        Returns {"qty_bought", "qty_sold", "net", "avg_px", "cost",
        "realized"} (floats), an all-zero dict when the venue reports
        no position row for the slug, or None when the read failed
        (unknown — callers must fail closed for ENTRIES, never treat
        None as empty). Terms: the QUANTITIES are YES-signed
        (net > 0 = long Yes/UP, net < 0 = long No/DOWN), while
        avg_px and cost are in the HELD LEG's own price terms —
        cost is the cash that established the residual and equals
        |net| x avg_px for an unexited position (verified against
        balance moves, 2026-10-20/21). Do NOT mirror avg_px for a
        DOWN position; see gateway.ExecutionGateway.adopt."""
        try:
            resp = await self._timed(
                "positions", self._client.portfolio.positions,
                {"market": slug})
        except Exception as exc:
            log.error("US positions read for %s failed: %s", slug, exc)
            return None
        positions = resp.get("positions", {}) if isinstance(resp, dict) else {}
        for pos in (positions.values() if isinstance(positions, dict) else []):
            meta = pos.get("marketMetadata") or {}
            if meta.get("slug") != slug:
                continue
            def _amt(key: str) -> float:
                v = (pos.get(key) or {}).get("value")
                return float(v) if v is not None else 0.0
            def _dec(key: str) -> float:
                v = pos.get(key)
                return float(v) if v not in (None, "") else 0.0
            return {
                "qty_bought": _dec("qtyBoughtDecimal"),
                "qty_sold": _dec("qtySoldDecimal"),
                "net": _dec("netPositionDecimal"),
                "avg_px": _amt("avgPx"),
                "cost": _amt("cost"),
                "realized": _amt("realized"),
            }
        return {"qty_bought": 0.0, "qty_sold": 0.0, "net": 0.0,
                "avg_px": 0.0, "cost": 0.0, "realized": 0.0}

    # How deep the market-finals scan pages the DESC activity stream.
    # Each page is 100 activities; the bot's churn generates hundreds
    # per day, so 15 pages (~1,500) reaches back several days. Paced:
    # the venue rate-limits (Cloudflare 1015) when paged too fast —
    # the same pacing tools/forensics.py uses.
    FINALS_MAX_PAGES = 15
    FINALS_PAGE_PAUSE_SECONDS = 0.7

    async def get_market_finals(self) -> Optional[dict]:
        """Venue FINAL P/L per settled market: {venue_slug: pnl} from
        ACTIVITY_TYPE_POSITION_RESOLUTION activities. A resolution's
        afterPosition.realized is the market's TOTAL realized P/L —
        closed flow plus the settlement adjustment on the residual —
        i.e. the market's final figure (validated to the cent against
        positions snapshots in reports/forensics-2026-10-17.md).
        This is the venue-anchored ledger's source for markets the
        bot did not book at window close (e.g. it was down).

        Returns None when the read fails — callers fail closed for
        accounting (keep the last anchored state), never guess.
        Bounded scan; markets resolved beyond the scan depth are
        missed (bot.py logs what it books)."""
        try:
            return await self._timed("finals", self._fetch_market_finals)
        except Exception as exc:
            log.error("US market-finals scan failed: %s", exc)
            return None

    def _fetch_market_finals(self) -> dict:
        finals: dict[str, float] = {}
        cursor = None
        for _page in range(self.FINALS_MAX_PAGES):
            params = {"limit": 100, "sortOrder": "SORT_ORDER_DESCENDING"}
            if cursor:
                params["cursor"] = cursor
            resp = self._client.portfolio.activities(params)
            acts = resp.get("activities", []) if isinstance(resp, dict) else []
            for act in acts:
                if act.get("type") != "ACTIVITY_TYPE_POSITION_RESOLUTION":
                    continue
                res = act.get("positionResolution") or {}
                slug = res.get("marketSlug") or ""
                after = res.get("afterPosition") or {}
                val = (after.get("realized") or {}).get("value")
                if slug and val is not None and slug not in finals:
                    finals[slug] = float(val)
            cursor = resp.get("nextCursor") if isinstance(resp, dict) else None
            eof = resp.get("eof") if isinstance(resp, dict) else True
            if eof or not cursor or not acts:
                break
            time.sleep(self.FINALS_PAGE_PAUSE_SECONDS)
        return finals

    async def get_market_trade_cashflows(self) -> Optional[dict]:
        """Per-market P/L reconstructed from TRADE activities:
        {venue_slug: {"pnl", "net_qty", "orders"}}.

        Why this exists (2026-10-20 live incident, RC3): a market
        the account fully exits before settlement gets NO
        ACTIVITY_TYPE_POSITION_RESOLUTION (net position at
        resolution is zero — nothing to resolve), so the finals scan
        above can never see it. Its true final is nevertheless fully
        determined by its fills: for each order, the FINAL activity
        snapshot (greatest cumQuantity; partial-fill snapshots of the
        same order are superseded states, never summed) contributes
        cash -(qty x avgPx) - commission for ORDER_SIDE_BUY and
        +(qty x avgPx) - commission for ORDER_SIDE_SELL, in YES-side
        terms. Summed over the market's orders that is the exact
        cash result — validated against the venue balance for the
        2026-10-20 2015z market: reconstructed -$78.3408 vs the
        observed balance move -$78.34.

        Each TRADE activity carries BOTH executions (aggressor and
        passive) and exactly one of them is this account's order; the
        account's order is picked from the two legs by owner
        fingerprint (_account_order_for_trade, mirroring
        tools/forensics.py) - a fill where the bot was the passive
        side is otherwise invisible, and the counterparty's leg must
        never be counted as account flow.

        `net_qty` is the signed YES-side remainder (buys - sells);
        callers must only treat `pnl` as a market FINAL when
        |net_qty| ~ 0 — a nonzero remainder means a residual existed
        whose settlement payout is not in the trade flow (such
        markets do get a resolution activity and belong to the
        finals path). Returns None when the read fails."""
        try:
            return await self._timed("trade_cashflows",
                                     self._fetch_market_trade_cashflows)
        except Exception as exc:
            log.error("US trade-cashflow scan failed: %s", exc)
            return None

    def _collect_order_states(self) -> dict:
        """Latest-known state of every account order in the TRADE
        activity scan: {(slug, order_id): (cum_qty, commission, side,
        avg_px, kind)} — `kind` is the venue owner fingerprint of the
        account's order (_venue_order_kind: "apibot" | "manual" |
        "unknown"), which the bot's order-ID attribution uses to tell
        its own flow from the account's manual flow in the same
        market. Shared by the cashflow aggregate and the per-order
        detail below so both read the venue exactly the same way."""
        orders: dict[tuple[str, str],
                     tuple[float, float, str, float, str]] = {}
        cursor = None
        for _page in range(self.FINALS_MAX_PAGES):
            params = {"limit": 100, "sortOrder": "SORT_ORDER_DESCENDING"}
            if cursor:
                params["cursor"] = cursor
            resp = self._client.portfolio.activities(params)
            acts = resp.get("activities", []) if isinstance(resp, dict) else []
            for act in acts:
                if act.get("type") != "ACTIVITY_TYPE_TRADE":
                    continue
                trade = act.get("trade") or {}
                # The account's order may be in EITHER execution
                # leg (aggressor or passive) - see
                # _account_order_for_trade. Reading only the
                # aggressor leg misses every maker fill and counts
                # the counterparty's order in its place. An activity
                # whose account side cannot be determined is skipped
                # (empty order -> no slug/id below), never guessed.
                order = _account_order_for_trade(trade)
                slug = order.get("marketSlug") or ""
                order_id = order.get("id") or ""
                if not slug or not order_id:
                    continue
                try:
                    qty = float(order.get("cumQuantity") or 0)
                    avg_px = float((order.get("avgPx") or {}).get("value") or 0)
                    fee = float((order.get(
                        "commissionNotionalTotalCollected") or {}).get(
                            "value") or 0)
                except (TypeError, ValueError):
                    continue
                side = str(order.get("side") or "")
                key = (slug, order_id)
                prev = orders.get(key)
                # Keep the most-final snapshot: greatest filled qty,
                # then greatest commission total (both are cumulative
                # and monotonic over an order's life).
                if prev is None or (qty, fee) > (prev[0], prev[1]):
                    orders[key] = (qty, fee, side, avg_px,
                                   _venue_order_kind(order))
            cursor = resp.get("nextCursor") if isinstance(resp, dict) else None
            eof = resp.get("eof") if isinstance(resp, dict) else True
            if eof or not cursor or not acts:
                break
            time.sleep(self.FINALS_PAGE_PAUSE_SECONDS)
        return orders

    @staticmethod
    def _order_cashflow(qty: float, fee: float, side: str,
                        avg_px: float) -> tuple[float, float]:
        """(pnl, signed YES-side net qty) of one order's final state,
        in the cashflow convention of _fetch_market_trade_cashflows."""
        if side == "ORDER_SIDE_BUY":
            return -(qty * avg_px) - fee, qty
        if side == "ORDER_SIDE_SELL":
            return (qty * avg_px) - fee, -qty
        return 0.0, 0.0

    def _fetch_market_trade_cashflows(self) -> dict:
        markets: dict[str, dict] = {}
        for (slug, _oid), (qty, fee, side, avg_px, _kind) in \
                self._collect_order_states().items():
            if qty <= 0:
                continue
            pnl, net = self._order_cashflow(qty, fee, side, avg_px)
            if side not in ("ORDER_SIDE_BUY", "ORDER_SIDE_SELL"):
                continue
            entry = markets.setdefault(
                slug, {"pnl": 0.0, "net_qty": 0.0, "orders": 0})
            entry["pnl"] += pnl
            entry["net_qty"] += net
            entry["orders"] += 1
        return markets

    async def get_market_order_detail(self) -> Optional[dict]:
        """Per-ORDER trade detail for ORDER-ID ATTRIBUTION
        (2026-12-08 fixpack): {venue_slug: {"orders": {order_id:
        {"pnl", "net_qty", "qty", "kind"}}}} over the same TRADE
        activity scan as get_market_trade_cashflows, WITHOUT
        aggregating across orders.

        Why this exists: the market-level finals (resolution
        activities) and cashflow aggregates are ACCOUNT-level — on
        this shared account they include the operator's manual fills in the
        same market. On 2026-12-08 the startup reconcile booked a
        +$70.00 manual-trade final into the bot's ledger and budget
        counter for a market the bot never filled in. Attribution
        therefore happens per order: bot.py books only the flow of
        orders it can tie to its own order journal / event records,
        and quarantines the rest. Returns None when the read fails —
        callers fail closed (no unattributed booking that pass)."""
        try:
            return await self._timed("order_detail",
                                     self._fetch_market_order_detail)
        except Exception as exc:
            log.error("US market order-detail scan failed: %s", exc)
            return None

    def _fetch_market_order_detail(self) -> dict:
        markets: dict[str, dict] = {}
        for (slug, oid), (qty, fee, side, avg_px, kind) in \
                self._collect_order_states().items():
            if qty <= 0:
                continue
            pnl, net = self._order_cashflow(qty, fee, side, avg_px)
            entry = markets.setdefault(slug, {"orders": {}})
            entry["orders"][oid] = {
                "pnl": pnl, "net_qty": net, "qty": qty, "kind": kind}
        return markets

    def _order_result_from(self, order: dict, label: str,
                           fallback_status: str = "open") -> OrderResult:
        filled = float(order.get("cumQuantity") or 0)
        avg_yes = (order.get("avgPx") or {}).get("value")
        avg_price = (_leg_price_from_yes(avg_yes, label)
                     if avg_yes is not None and filled > 0 else 0.0)
        fee_amt = (order.get("commissionNotionalTotalCollected") or {}).get("value")
        status = _STATE_MAP.get(order.get("state", ""), fallback_status)
        if status == "cancelled" and filled > 0:
            status = "partial"
        return OrderResult(
            order_id=str(order.get("id", "")),
            status=status,
            filled_shares=filled,
            avg_price=avg_price,
            fee_paid=float(fee_amt) if fee_amt is not None else 0.0,
        )

    async def _retrieve_order(self, order_id: str) -> dict:
        resp = await self._timed("retrieve", self._client.orders.retrieve,
                                  order_id)
        return resp.get("order", {}) if isinstance(resp, dict) else {}

    # -- create reconciliation ------------------------------------------------
    def _match_landed_order(self, orders: list, *, slug: str, intent: str,
                            yes_price: str, shares: float,
                            sent_at: float,
                            include_tracked: bool = False) -> Optional[dict]:
        """Find OUR just-created order among the venue's open orders.

        A candidate must match on market slug, intent, YES-side price
        and quantity, must not be an order we already track, must not
        be in a rejected state, and must have been created at/after
        (sent_at - grace). Timestamps that cannot be parsed do not
        disqualify a candidate (the other four fields + recency of the
        poll itself carry the match). If several candidates match, the
        most recently created wins and a warning is logged.

        include_tracked=True (idempotent-placement lookups): orders
        this adapter instance already tracks are ALSO candidates —
        after a bot restart the adapter is fresh and tracks nothing,
        but within one process a journal-reuse check must be able to
        see an order whose placement bookkeeping was interrupted
        after the adapter registered it.
        """
        price_target = float(yes_price)
        matches: list[tuple[float, dict]] = []
        for order in orders:
            if not isinstance(order, dict):
                continue
            order_id = str(order.get("id", ""))
            if not order_id or (order_id in self._orders
                                and not include_tracked):
                continue
            if order.get("marketSlug") != slug:
                continue
            if order.get("intent") != intent:
                continue
            if str(order.get("state", "")) == "ORDER_STATE_REJECTED":
                continue
            price_amt = order.get("price") or {}
            price_val = price_amt.get("value") if isinstance(price_amt, dict) else price_amt
            try:
                if price_val is None or abs(float(price_val) - price_target) > 0.0051:
                    continue
                if abs(float(order.get("quantity") or 0) - shares) > 0.011:
                    continue
            except (TypeError, ValueError):
                continue
            created_ts = 0.0
            for field_name in ("createTime", "insertTime"):
                raw_ts = order.get(field_name)
                if isinstance(raw_ts, str) and raw_ts:
                    try:
                        created_ts = datetime.fromisoformat(
                            raw_ts.replace("Z", "+00:00")).timestamp()
                        break
                    except ValueError:
                        created_ts = 0.0
            if created_ts and created_ts < sent_at - self.RECONCILE_RECENCY_GRACE_SECONDS:
                continue
            matches.append((created_ts, order))
        if not matches:
            return None
        if len(matches) > 1:
            log.warning("Reconcile: %d candidate orders match %s %s @ %s — "
                        "adopting the most recent", len(matches), slug,
                        intent, yes_price)
        matches.sort(key=lambda item: item[0])
        return matches[-1][1]

    async def _reconcile_create(self, *, slug: str, label: str, intent: str,
                                yes_price: str, shares: float,
                                sent_at: float) -> tuple[Optional[OrderResult], bool]:
        """Determine whether an ambiguously-failed create landed.

        Polls orders.list (open orders for this market slug) until a
        matching order appears or the reconciliation window elapses.
        Returns (OrderResult, True) when a landed order was adopted —
        the result is built through the same _order_result_from path as
        a clean create, the order is tracked in self._orders, and the
        bot's normal TTL-cancel flow manages it from there. Returns
        (None, confirmed) otherwise, where `confirmed` is True only if
        at least one poll succeeded — i.e. absence was actually
        observed, not merely unproven because the API was unreachable.

        NOTE: orders.list returns OPEN orders. An order that filled
        completely and left the open book before the first poll would
        not be found here; its fills would surface in the account
        balance/positions rather than as an adoptable order. This is a
        known limitation of the venue's open-orders surface.
        """
        deadline = time.monotonic() + self.reconcile_window_seconds
        attempts = 0
        confirmed = False
        while True:
            attempts += 1
            try:
                resp = await self._timed("list", self._client.orders.list,
                                         {"slugs": [slug]})
                confirmed = True
                orders = resp.get("orders", []) if isinstance(resp, dict) else []
                match = self._match_landed_order(
                    orders, slug=slug, intent=intent, yes_price=yes_price,
                    shares=shares, sent_at=sent_at)
                if match is not None:
                    order_id = str(match.get("id", ""))
                    self._orders[order_id] = {"slug": slug, "label": label}
                    result = self._order_result_from(match, label)
                    result.order_id = order_id
                    result.message = ("create outcome ambiguous; order "
                                      "adopted via orders.list reconciliation")
                    log.warning(
                        "US create RECONCILED on poll %d: adopted order %s "
                        "(%s %s) status=%s filled=%.2f — TTL flow owns it now",
                        attempts, order_id, intent, slug, result.status,
                        result.filled_shares)
                    return result, True
            except Exception as exc:
                log.warning("Reconcile poll %d for %s failed: %s",
                            attempts, slug, exc)
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(self.reconcile_poll_seconds, remaining))
        log.error("US create reconciliation exhausted for %s %s @ %s after "
                  "%d poll(s): no matching order (absence %s)",
                  intent, slug, yes_price, attempts,
                  "confirmed" if confirmed else "NOT confirmed — list polls failed")
        return None, confirmed

    # -- orders ------------------------------------------------------------------
    async def place_limit_order(self, *, window, label, instrument_id, side,
                                limit_price, shares,
                                time_in_force=None) -> OrderResult:
        # The US venue keys markets by SLUG — its own slug format, NOT
        # discovery's Gamma slug (see us_market_slug). instrument_id
        # (the global token id) is intentionally unused.
        slug = us_market_slug(window)
        intent, yes_price = _intent_and_yes_price(
            side, label, limit_price, window.tick_size)
        _tif_map = {"IOC": "TIME_IN_FORCE_IMMEDIATE_OR_CANCEL",
                    "FOK": "TIME_IN_FORCE_FILL_OR_KILL",
                    "GTD": "TIME_IN_FORCE_GOOD_TILL_DATE",
                    "GTC": "TIME_IN_FORCE_GOOD_TILL_CANCEL"}
        tif = _tif_map.get((time_in_force or "GTC").upper(),
                           time_in_force or
                           "TIME_IN_FORCE_GOOD_TILL_CANCEL")
        params = {
            "marketSlug": slug,
            "intent": intent,
            "type": "ORDER_TYPE_LIMIT",
            "price": {"value": yes_price, "currency": "USD"},
            # Fractional quantities are fine on this market: the venue
            # publishes minimumTradeQty 0.01 (verified read-only).
            "quantity": shares,
            # GTC + client-side cancel implements the bot's 5s TTL, same
            # as dry-run (no native 5s expiry exists on either venue).
            "tif": tif,
        }
        sent_at = time.time()
        create_started = time.monotonic()
        resp = None
        create_exc: Optional[Exception] = None
        try:
            await self.call_budget.acquire(
                "exit" if side == "SELL" else "entry")
            resp = await asyncio.to_thread(self._client.orders.create, params)
        except Exception as exc:  # classified below; never blind-retried
            create_exc = exc
        create_elapsed = time.monotonic() - create_started
        # The create call is timed explicitly (its elapsed time is also
        # logged) rather than via _timed; record it for the entry gate.
        self.latency.record("create", create_elapsed)
        order_id = str(resp.get("id", "")) if isinstance(resp, dict) else ""
        if create_exc is not None or not order_id:
            ambiguous = create_exc is None or _is_ambiguous_create_error(create_exc)
            if not ambiguous:
                # Definitive venue rejection (4xx class): nothing landed.
                log.error("US order create rejected (%s %s %s) in %.2fs: %s",
                          side, label, slug, create_elapsed, create_exc)
                return OrderResult(order_id="", status="rejected",
                                   message=f"create failed: {create_exc}")
            # Ambiguous outcome: the request may have reached the
            # matching engine (timeout / connection error / 5xx, or a
            # response with no order id). DO NOT retry the create — a
            # retry could double the position. Reconcile against the
            # venue's open orders instead: adopt the order if it landed,
            # report rejected only if its absence is confirmed.
            log.error("US order create AMBIGUOUS (%s %s %s) after %.2fs: %s "
                      "— reconciling via orders.list, NOT retrying",
                      side, label, slug, create_elapsed,
                      create_exc or "create returned no order id")
            adopted, confirmed = await self._reconcile_create(
                slug=slug, label=label, intent=intent, yes_price=yes_price,
                shares=shares, sent_at=sent_at)
            if adopted is not None:
                return adopted
            detail = ("order confirmed absent after reconciliation"
                      if confirmed else
                      "reconciliation INCONCLUSIVE (orders.list unreachable)")
            reason = (f"create failed ambiguously: {create_exc}"
                      if create_exc is not None
                      else "create returned no order id")
            # confirmed=False when reconciliation was inconclusive: the
            # order may have landed, so the gateway entry lock must
            # stay engaged until venue truth resolves it.
            return OrderResult(order_id="", status="rejected",
                               message=f"{reason}; {detail}",
                               confirmed=confirmed)
        log.info("US orders.create round-trip %.2fs (%s %s %s)",
                 create_elapsed, side, label, slug)
        self._orders[order_id] = {"slug": slug, "label": label}
        # Read back the authoritative order state (immediate fills,
        # cumQuantity, avgPx, state) rather than trusting the create
        # response's execution list alone.
        try:
            order = await self._retrieve_order(order_id)
        except Exception as exc:
            log.warning("US order %s read-back failed: %s", order_id, exc)
            # Fills UNKNOWN: confirmed=False keeps the gateway entry
            # lock engaged until the TTL cancel's read (or a venue
            # position delta) establishes the truth.
            return OrderResult(order_id=order_id, status="open",
                               message="read-back failed; TTL cancel will reconcile",
                               confirmed=False)
        result = self._order_result_from(order, label)
        result.order_id = order_id
        log.info("US %s %s %s %.2f sh @ leg %.3f (YES %s, intent %s) -> %s "
                 "filled=%.2f @ %.3f fee=$%.4f",
                 side, label, slug, shares, limit_price, yes_price, intent,
                 result.status, result.filled_shares, result.avg_price,
                 result.fee_paid)
        return result

    async def cancel_order(self, order_id: str) -> OrderResult:
        meta = self._orders.get(order_id)
        if meta is None:
            return OrderResult(order_id=order_id, status="cancelled",
                               message="unknown order (no slug on file)")
        try:
            await self._timed("cancel", self._client.orders.cancel,
                              order_id, {"marketSlug": meta["slug"]})
        except Exception as exc:
            log.warning("US cancel for %s failed: %s", order_id, exc)
        # Final fill totals come from the order object after the cancel.
        try:
            order = await self._retrieve_order(order_id)
            result = self._order_result_from(order, meta["label"],
                                             fallback_status="cancelled")
            result.order_id = order_id
            if result.status == "open":
                result.status = "cancelled"
            return result
        except Exception as exc:
            log.error("US order %s post-cancel read failed: %s", order_id, exc)
            # Fills after the cancel attempt are UNKNOWN — unconfirmed.
            return OrderResult(order_id=order_id, status="cancelled",
                               message=f"post-cancel read failed: {exc}",
                               confirmed=False)

    async def get_order_status(self, order_id: str) -> Optional[OrderResult]:
        """Cancel-verification read-back: the order's current state
        from the venue, as a CONFIRMED OrderResult. None when the
        order is unknown to this adapter instance (no slug/label on
        file — e.g. placed by a previous process) or the read failed:
        UNKNOWN, never 'no fills'."""
        meta = self._orders.get(order_id)
        if meta is None:
            return None
        try:
            order = await self._retrieve_order(order_id)
        except Exception as exc:
            log.warning("US order %s status read failed: %s",
                        order_id, exc)
            return None
        if not order:
            return None
        result = self._order_result_from(order, meta["label"])
        result.order_id = order_id
        return result

    async def find_open_order(self, *, slug: str, label: str, side: str,
                              limit_price: float, shares: float,
                              tick_size: float,
                              window_start_ts: float) -> Optional[OrderResult]:
        """Idempotent placement (2026-12-08): one open-orders read
        for the market; an order equivalent to the contemplated one
        (same intent / YES price / quantity, created inside this
        window) is returned as a confirmed OrderResult so the caller
        can ADOPT it instead of placing a second economic order.
        None when no equivalent exists or the read failed — the
        caller treats both conservatively (no second placement while
        a journal entry says an equivalent order may be working)."""
        intent, yes_price = _intent_and_yes_price(
            side, label, limit_price, tick_size)
        try:
            resp = await self._timed("list", self._client.orders.list,
                                     {"slugs": [slug]})
        except Exception as exc:
            log.warning("US open-orders lookup for %s failed: %s",
                        slug, exc)
            return None
        orders = resp.get("orders", []) if isinstance(resp, dict) else []
        match = self._match_landed_order(
            orders, slug=slug, intent=intent, yes_price=yes_price,
            shares=shares, sent_at=window_start_ts,
            include_tracked=True)
        if match is None:
            return None
        order_id = str(match.get("id", ""))
        self._orders[order_id] = {"slug": slug, "label": label}
        result = self._order_result_from(match, label)
        result.order_id = order_id
        log.warning("US idempotent lookup: equivalent open order %s "
                    "found for %s %s @ %s — adopting instead of "
                    "placing a duplicate", order_id, intent, slug,
                    yes_price)
        return result

    async def get_available_balance(self) -> float:
        """The balance ALL live sizing keys off: the USD row's
        `buyingPower` field from Account.balances() — and nothing else.

        buyingPower is the venue's own figure for capital deployable
        into new orders, already net of reservations and holds. The
        sibling fields have different semantics and must NOT be used
        for sizing — the 2026-10-17 live snapshot shows why:
        currentBalance was $1,060.00, but $725.00 of it was a deposit
        reservation and $275.00 a bonus reservation (bonusHold
        $380.00, availableToWithdraw $0.00), while buyingPower was
        $1000.00. Sizing off currentBalance would treat held money as
        tradeable; assetAvailable likewise ignores order reservations
        that buyingPower already nets out.

        Fail-closed: if there is no USD row or its buyingPower is
        missing, return 0.0 (no balance -> no buys) rather than falling
        back to a field with the wrong semantics.

        Note the layering: bot.py subtracts capital already committed
        from this figure and applies LIVE_CAPITAL_CAP_USDC ($500) on
        top, so the hard cap binds well below buyingPower in practice.
        """
        resp = await self._timed("balances", self._client.account.balances)
        balances = resp.get("balances", []) if isinstance(resp, dict) else []
        for bal in balances:
            if str(bal.get("currency", "")).upper() != "USD":
                continue
            val = bal.get("buyingPower")
            if isinstance(val, dict):  # Amount-shaped, defensively
                val = val.get("value")
            if val is None:
                log.warning("US balances: USD row has no buyingPower — "
                            "reporting 0.0 (fail-closed)")
                return 0.0
            return float(val)
        log.warning("US balances: no USD balance row — reporting 0.0 "
                    "(fail-closed)")
        return 0.0

    async def settle_position(self, position: Position, won: bool) -> None:
        # The US venue settles automatically at resolution; nothing to
        # book locally (the bot's reporting layer records the outcome).
        log.info("US settle: %s %.2f sh won=%s (venue settles automatically)",
                 position.label, position.shares, won)
