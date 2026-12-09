"""
usbook.py — Polymarket US venue book feed (Phase 2, 2026-10-20).

WHY: the strategy historically priced entries/exits off the GLOBAL
Polymarket CLOB book — a documented stand-in for the book the bot
actually trades against. The US venue publishes its own book for
the exact cpc- market being traded (SDK: markets.book / markets.bbo,
verified empirically 2026-10-20 against live markets), so the ask
the strategy sees is now the ask it will actually hit.

Shape (verified): GET book -> {"marketData": {"bids": [...],
"offers": [...], "state": ..., "transactTime": ...}} where each
level is {"px": {"value": "0.58"}, "qty": "1501.25"} in YES-side
terms (Yes = the Up leg). "offers" is the ask side. One-sided books
are normal near settlement (offers empty, bestAsk null in BBO).

Mapping into the bot's per-token BookCache:
  * UP token   <- bids/offers as-is.
  * DOWN token <- mirrored: bids from offers (price 1 - px), asks
    from bids (price 1 - px) — buying No at (1 - yes_bid) is
    selling Yes at the bid, and vice versa.

The feed polls REST (no US market WebSocket client exists in the
SDK surface the bot uses) at US_BOOK_POLL_SECONDS for the CURRENT
window only. Failures are reported through the status callback
(bot turns them into feed_status events); the strategy falls back
to the global book whenever this cache is stale (bot._books_for_
window), with a loud degraded-mode log — never silently.

Publication lag (2026-10-21, incidents.md Class 7): the venue
creates each window's cpc- market slightly AFTER the boundary —
23 "market not found" episodes in the event history, recovering
in ~71 s typically. "Not found" is therefore a PENDING state,
not an error: it is reported distinctly and retried at the BASE
poll cadence (the generic failure backoff, which stretches to
60 s, was measurably delaying recovery — one window's book only
went live 314 s in). Genuine errors keep the exponential backoff.
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Callable, Optional

log = logging.getLogger("usbook")


def _is_rate_limit(exc: BaseException) -> bool:
    """True for venue rate-limit responses: HTTP 429, Cloudflare
    1015 (the US-book ban signature, incident Class 16), or any
    'rate limit' / 'too many requests' wording."""
    text = str(exc).lower()
    return ("429" in text or "1015" in text or "rate limit" in text
            or "rate_limit" in text or "too many requests" in text)


def _levels(raw) -> list[dict]:
    """Venue levels [{px: {value}, qty}] -> snapshot dicts the
    OrderBook consumes ([{"price": float, "size": float}])."""
    out = []
    for lvl in raw or []:
        try:
            px = lvl.get("px") or {}
            price = float(px.get("value") if isinstance(px, dict)
                          else px)
            size = float(lvl.get("qty") or 0)
        except (TypeError, ValueError):
            continue
        if size > 0:
            out.append({"price": price, "size": size})
    return out


def parse_us_book(resp) -> Optional[tuple[list[dict], list[dict]]]:
    """A markets.book response -> (yes_bids, yes_offers) snapshot
    lists, or None when the payload carries no usable marketData."""
    if not isinstance(resp, dict):
        return None
    md = resp.get("marketData")
    if not isinstance(md, dict):
        return None
    return _levels(md.get("bids")), _levels(md.get("offers"))


def mirror(levels: list[dict]) -> list[dict]:
    """YES-side levels -> the complementary NO-side levels
    (price 1 - p, same size), rounded to the venue's 2dp grid."""
    return [{"price": round(1.0 - lvl["price"], 4), "size": lvl["size"]}
            for lvl in levels]


class USBookFeed:
    """Polls the US venue book for the current window's market and
    maintains a BookCache in per-token terms (see module docstring).

    slug_cb()   -> the current venue (cpc-) market slug or None
    tokens_cb() -> (up_token_id, down_token_id) or None
    """

    def __init__(self, cfg, client, cache, *, slug_cb, tokens_cb):
        self.cfg = cfg
        self.client = client
        self.cache = cache
        self._slug_cb = slug_cb
        self._tokens_cb = tokens_cb
        self.status_callback: Optional[Callable[[str, str], None]] = None
        # Optional per-snapshot callback (Phase 0 recorder, wired by
        # bot.py): fn(slug, up_token, down_token, yes_bids, yes_offers,
        # transact_time) for every successfully parsed snapshot.
        self.snapshot_callback: Optional[Callable] = None
        # Optional venue-call budget (Phase 2 item 8, wired by bot.py
        # from the live adapter): polls acquire as telemetry. None =
        # unbudgeted (paper mode with a standalone read-only client).
        self.call_budget = None
        self._state: str = ""
        self._failures = 0
        self._pending = 0
        # Phase 2.4 (prompt 01): dedicated rate-limit backoff state.
        # Grows multiplicatively on 429/1015 responses, dominates the
        # poll delay while active, and decays on success.
        self._rl_backoff = 0.0
        self.last_ok_ts: float = 0.0

    def _delay_after(self, exc: Optional[BaseException], *,
                     base: float) -> float:
        """Sleep duration after a poll outcome (Phase 2.4).

        Rate-limit responses (HTTP 429, Cloudflare 1015, 'rate
        limit' / 'too many requests' text) grow _rl_backoff
        (5 s -> 10 -> 20 -> 40 -> 60 s cap) and the delay is at
        least the backoff. Other errors do not shrink an active
        backoff. Success halves it (to zero below 1 s) and polls at
        the base cadence."""
        if exc is not None and _is_rate_limit(exc):
            self._rl_backoff = (5.0 if self._rl_backoff <= 0.0
                                else min(60.0, self._rl_backoff * 2.0))
            return max(base, self._rl_backoff)
        if exc is None:
            self._rl_backoff /= 2.0
            if self._rl_backoff < 1.0:
                self._rl_backoff = 0.0
            return base
        return max(base, self._rl_backoff)

    def _set_state(self, state: str, detail: str = "") -> None:
        if state != self._state:
            self._state = state
            if self.status_callback is not None:
                self.status_callback(state, detail)

    async def _poll_once(self) -> bool:
        slug = self._slug_cb()
        tokens = self._tokens_cb()
        if not slug or not tokens:
            return False
        if self.call_budget is not None:
            await self.call_budget.acquire("telemetry")
        resp = await asyncio.to_thread(self.client.markets.book, slug)
        parsed = parse_us_book(resp)
        if parsed is None:
            raise RuntimeError(f"book response for {slug} had no "
                               f"marketData")
        yes_bids, yes_offers = parsed
        up_token, down_token = tokens
        if self.snapshot_callback is not None:
            try:
                md = resp.get("marketData") if isinstance(resp, dict) else {}
                self.snapshot_callback(
                    slug, up_token, down_token, yes_bids, yes_offers,
                    md.get("transactTime") if isinstance(md, dict) else None)
            except Exception:
                pass
        self.cache.register(up_token).apply_snapshot(yes_bids,
                                                     yes_offers)
        # DOWN (No) book is the YES book mirrored through 1 - p:
        # No bids are filled by selling Yes at the offer, No asks by
        # buying Yes at the bid.
        self.cache.register(down_token).apply_snapshot(
            mirror(yes_offers), mirror(yes_bids))
        self.last_ok_ts = time.time()
        return True

    async def run(self) -> None:
        log.info("US book feed starting (poll %.1fs)",
                 self.cfg.us_book_poll_seconds)
        while True:
            delay = self.cfg.us_book_poll_seconds
            try:
                ok = await self._poll_once()
                if ok:
                    self._failures = 0
                    self._pending = 0
                    self._set_state("ok")
                else:
                    self._set_state("idle", "no active window")
                delay = self._delay_after(None, base=delay)
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if "not found" in str(exc).lower():
                    # Venue publication lag (see module docstring):
                    # the market does not exist YET. Pending, not an
                    # error — retry at the base cadence so recovery
                    # lands within one poll of publication, and do
                    # not feed the failure backoff.
                    self._pending += 1
                    self._set_state("pending", f"{exc}")
                    delay = self._delay_after(exc, base=delay)
                    if self._pending == 1 or self._pending % 30 == 0:
                        log.warning("US book: market not published "
                                    "yet (%d polls) — retrying at "
                                    "base cadence; strategy falls "
                                    "back to the global book meanwhile",
                                    self._pending)
                else:
                    self._failures += 1
                    self._pending = 0
                    self._set_state("error", f"{exc}")
                    if self._failures == 1 or self._failures % 30 == 0:
                        log.error("US book poll failed (%d consecutive): "
                                  "%s — strategy falls back to the "
                                  "global book while this persists",
                                  self._failures, exc)
                    # Failure backoff (rate-limit respect): the venue
                    # 429s when polled too hard — after consecutive
                    # failures the interval backs off exponentially
                    # to a 60 s cap; explicit 429/1015 responses grow
                    # the dedicated rate-limit backoff on top (2.4).
                    delay = min(60.0, delay * (2 ** min(self._failures, 3)))
                    delay = self._delay_after(exc, base=delay)
            await asyncio.sleep(delay)
