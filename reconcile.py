"""reconcile.py -- reconciliation, extracted from bot.py in the Release 1 monolith split.

Reconciler owns the venue-truth accounting machinery: the booking primitive, startup/continuous ledger reconciliation, order-ID attribution and quarantine, settlement recovery, persisted-position reconcile, venue-position adoption (divergence handling), and the self-audit. Method bodies are verbatim from Bot. State lives on the host Bot (see components.py); Bot keeps same-named delegating methods."""

from __future__ import annotations


import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Optional

from components import HostComponent
from discovery import WINDOW_SECONDS
from execution import DryRunAdapter, us_market_slug
from strategy import Position

log = logging.getLogger("bot")

# --------------------------------- order-ID attribution (fixpack)
# The venue's market-level figures (resolution finals, positions
# rows, cashflow aggregates) are ACCOUNT-level: this account is
# shared, and the operator trades manually in the same markets. On
# 2026-12-08 the startup reconcile booked a +$70.00 manual-trade
# final for the 2200z market — a market the bot had only placed
# an UNFILLED order in — into the bot's ledger and budget
# counter. From this fixpack forward, reconstruction books only
# flow that ties to the bot's OWN orders, per the venue's
# per-order trade detail (execution.get_market_order_detail):
# an order is the bot's when its venue order ID is in the
# placed-orders journal, or — for pre-journal flow — when the
# market is in the bot's own entry/exit event stream AND the
# venue fingerprints the order AUTOMATIC ("apibot"). The operator's
# manual orders fingerprint MANUAL and are never the bot's.
# Anything else is quarantined (below), never booked.

class Reconciler(HostComponent):
    def _book_window(self, venue_slug: str, pnl: float, *, source: str,
                     date: Optional[str] = None) -> bool:
        """Book one market's venue FINAL into the ledger. Exactly-once
        per slug (a restart, a reconcile pass, or a late window close
        can never double-count). Returns True when newly booked."""
        if venue_slug in self._booked_windows:
            return False
        self._booked_windows[venue_slug] = {
            "pnl": round(float(pnl), 4),
            "date": date or self._slug_date(venue_slug) or self._day_date,
            "source": source,
        }
        self._sync_ledger_from_booked()
        self._budget_on_booking(venue_slug, float(pnl))
        log.info("Ledger: booked %s final %+.4f (source=%s) — cum %+.2f, "
                 "day %+.2f", venue_slug, pnl, source, self._cum_pnl,
                 self._day_pnl)
        return True

    async def reconcile_ledger(self) -> None:
        """Startup reconcile of the venue-anchored ledger (live only;
        called once from run() before trading).

        Books every settled bot market the venue has finals for that
        is not yet booked (markets the bot missed booking at window
        close — it was down, or the close-time read failed). The
        first time this runs against a legacy state (no anchor
        marker), it also writes the anchor and emits the
        ledger_reanchored event (discarded legacy figures vs the new
        venue baseline).

        Date scope guards attribution (the account also holds
        pre-bot/manual flow): before the anchor exists, only TODAY's
        markets are seeded — that is the re-anchor baseline. Once
        anchored, finals dated on/after the anchor date are booked
        (a market that settled while the bot was down across a UTC
        midnight still lands, attributed to its own slug date).

        Fail-closed: if the venue finals cannot be read, the ledger
        continues from the last anchored state (legacy figures are
        NEVER resurrected), an error is logged/emitted, and the
        anchor stays unwritten so the next startup retries. The
        trade-cashflow pass below is INDEPENDENT of the finals read
        (different venue data, different markets) and still runs -
        a finals outage must not strand fully-exited markets too."""
        if self.cfg.dry_run:
            return
        getter = getattr(self.adapter, "get_market_finals", None)
        finals: Optional[dict] = None
        if getter is not None:
            try:
                finals = await getter()
            except Exception as exc:
                log.error("Ledger reconcile: finals read raised: %s", exc)
        finals_failed = finals is None
        if finals_failed:
            log.error("Ledger reconcile: venue finals unavailable; "
                      "continuing from the last anchored state "
                      "(booked=%d, cum=$%.2f). Legacy figures are NOT "
                      "restored. The trade-cashflow pass still runs "
                      "(independent of the finals read); the anchor "
                      "stays unwritten so the next startup retries "
                      "the finals pass.", len(self._booked_windows),
                      self._cum_pnl)
            self.reporter.error(
                source="ledger",
                message=("venue finals unavailable at startup; ledger "
                         "continues from the last anchored state — "
                         "unbooked settled markets will be reconciled "
                         "on a later start"))
            finals = {}
        floor = (self._day_date if self._ledger_anchor is None
                 else self._ledger_anchor.get("date") or self._day_date)
        # ORDER-ID ATTRIBUTION (2026-12-08 fixpack): the finals are
        # ACCOUNT-level — they include the account's manual flow in
        # the same market. Fetch the per-order detail once (reused
        # by the trades pass below) and book only what ties to the
        # bot's own orders. When the adapter offers the read but it
        # failed, the finals pass books NOTHING this startup
        # (fail-closed; the next startup retries) — guessing at
        # account-level figures is how a manual trade got booked.
        detail = await self._fetch_order_detail()
        traded_slugs = self._traded_venue_slugs()
        seeded: dict[str, float] = {}
        for slug in sorted(finals):
            if "btc-updown-15m" not in slug:
                continue  # bot markets only (see the docstring)
            date = self._slug_date(slug)
            if date is None or date < floor or date > self._day_date:
                continue
            if slug in self._booked_windows:
                continue
            final = float(finals[slug])
            if isinstance(detail, dict):
                verdict = self._finals_attribution(
                    slug, final, detail.get(slug), traded_slugs)
                if verdict is None:
                    continue  # quarantined / deferred — never booked
                final = verdict
            elif detail is None:
                log.error("Ledger reconcile: order detail "
                          "unavailable — finals booking for %s "
                          "DEFERRED to a later startup (attribution "
                          "is mandatory; account-level finals are "
                          "never booked blind)", slug)
                continue
            if self._book_window(slug, final,
                                 source="reanchor", date=date):
                seeded[slug] = round(final, 4)
        if self._ledger_anchor is None and not finals_failed:
            old = self._legacy_ledger or {
                "cum_pnl": 0.0, "day_pnl": 0.0,
                "windows_traded": 0, "wins": 0}
            self._ledger_anchor = {
                "version": 1, "ts": time.time(), "date": self._day_date,
                "markets": sorted(self._booked_windows),
            }
            new_baseline = {
                "cum_pnl": self._cum_pnl, "day_pnl": self._day_pnl,
                "windows_traded": self._windows_traded, "wins": self._wins,
            }
            self.reporter.ledger_reanchored(
                old=old, new_baseline=new_baseline,
                markets={s: e["pnl"]
                         for s, e in sorted(self._booked_windows.items())})
            log.error("Ledger RE-ANCHORED to venue truth: discarded "
                      "legacy cum=$%.2f day=$%.2f; baseline cum=$%.2f "
                      "day=$%.2f from %d booked market(s)",
                      old["cum_pnl"], old["day_pnl"], self._cum_pnl,
                      self._day_pnl, len(self._booked_windows))
        elif seeded:
            log.info("Ledger reconcile: booked %d previously-missed "
                     "settled market(s): %s", len(seeded),
                     ", ".join(sorted(seeded)))
        # Fully-exited markets (2026-10-20 RC3): no resolution
        # activity exists for them, so the finals pass above can
        # never book them. Reconstruct their finals from the venue's
        # TRADE activities instead — scoped to markets THIS BOT
        # traded (entry/exit events in its own stream; the operator's
        # manual flow is never booked), only when the reconstruction
        # ends flat (a residual's settlement payout would not be in
        # the trade flow — those markets belong to the finals path),
        # and only inside the same date scope as the finals pass.
        traded = traded_slugs
        missing = [s for s in sorted(traded)
                   if s not in self._booked_windows and s not in finals]
        flows: Optional[dict] = None
        if missing and isinstance(detail, dict):
            # Attributed path (fixpack): reconstruct each missing
            # market from the BOT's orders only. Manual flow sharing
            # the market is quarantined, never summed in — the
            # pre-fixpack aggregate did exactly that.
            for slug in missing:
                date = self._slug_date(slug)
                if date is None or date < floor \
                        or date > self._day_date:
                    continue
                attr = self._attribute_market(
                    slug, detail.get(slug), traded)
                if attr["other_filled"]:
                    self._quarantine_activity(
                        slug, attr["other_pnl"],
                        reason="unattributed_fills_in_bot_market")
                if not attr["bot_filled"]:
                    continue
                if abs(attr["bot_net_qty"]) > 0.011:
                    log.error("Ledger reconcile: %s bot-order trade "
                              "reconstruction ends non-flat "
                              "(net %+.4f) — NOT booked from "
                              "trades; settlement component "
                              "belongs to the finals path",
                              slug, attr["bot_net_qty"])
                    continue
                if self._book_window(
                        slug, attr["bot_pnl"],
                        source="startup_reconcile_trades",
                        date=date):
                    log.info("Ledger reconcile: booked %s %+.4f "
                             "from venue trade activities "
                             "(fully-exited market, bot orders only)",
                             slug, attr["bot_pnl"])
        elif missing and detail is None:
            log.error("Ledger reconcile: order detail unavailable; "
                      "%d fully-exited market(s) stay unbooked for "
                      "a later start: %s",
                      len(missing), ", ".join(missing))
        if missing and detail == "legacy":
            flow_getter = getattr(self.adapter,
                                  "get_market_trade_cashflows", None)
            if flow_getter is not None:
                try:
                    flows = await flow_getter()
                except Exception as exc:
                    log.error("Ledger reconcile: trade-cashflow read "
                              "raised: %s", exc)
            if flows is None:
                log.error("Ledger reconcile: trade cash flows "
                          "unavailable; %d fully-exited market(s) "
                          "stay unbooked for a later start: %s",
                          len(missing), ", ".join(missing))
            else:
                for slug in missing:
                    date = self._slug_date(slug)
                    if date is None or date < floor \
                            or date > self._day_date:
                        continue
                    flow = flows.get(slug)
                    if flow is None:
                        continue
                    if abs(float(flow.get("net_qty") or 0.0)) > 0.011:
                        log.error("Ledger reconcile: %s trade "
                                  "reconstruction ends non-flat "
                                  "(net %+.4f) — NOT booked from "
                                  "trades; settlement component "
                                  "belongs to the finals path",
                                  slug, float(flow.get("net_qty") or 0.0))
                        continue
                    if self._book_window(
                            slug, float(flow.get("pnl") or 0.0),
                            source="startup_reconcile_trades",
                            date=date):
                        log.info("Ledger reconcile: booked %s %+.4f "
                                 "from venue trade activities "
                                 "(fully-exited market, %d orders)",
                                 slug, float(flow.get("pnl") or 0.0),
                                 int(flow.get("orders") or 0))
        # Backlog visibility (per-reconcile): traded markets STILL
        # unbooked after both passes - non-flat reconstructions,
        # out-of-scope dates, failed reads. A stuck backlog is
        # deterministic (re-rejected at every startup), so it is
        # reported loudly here instead of staying silent.
        backlog = [s for s in sorted(traded)
                   if s not in self._booked_windows]
        if backlog:
            if flows:
                recon_total = sum(
                    float((flows.get(s) or {}).get("pnl") or 0.0)
                    for s in backlog if s in flows)
            elif isinstance(detail, dict):
                recon_total = sum(
                    self._attribute_market(s, detail.get(s),
                                           traded)["bot_pnl"]
                    for s in backlog)
            else:
                recon_total = 0.0
            log.error("Ledger reconcile: %d traded market(s) remain "
                      "UNBOOKED (backlog; venue trade reconstructions "
                      "for them total %+.4f - NOT booked): %s",
                      len(backlog), recon_total, ", ".join(backlog))
        else:
            log.info("Ledger reconcile: backlog 0 - every traded "
                     "market is booked")
        self._legacy_ledger = None
        self._save_state()

    def _book_window_close(self, venue: Optional[dict],
                           outcome: Optional[str]) -> Optional[float]:
        """Book the closing window's FINAL from its venue positions
        row (live; called from _roll_window with the row fetched for
        window-close adoption).

            final = realized + |net| x payout_leg - cost

        where `realized` is the venue's closed-flow P/L for the
        market, the residual |net| shares of the position's leg pay
        payout_leg (1.0 if the leg won, else 0.0), and `cost` is the
        residual's venue cost basis. This reproduces the venue's own
        post-settlement realized to the cent on every settled market
        of 2026-10-17 (1915z/2000z/2015z — see
        reports/forensics-2026-10-17.md): the venue's pre-settlement
        row plus this adjustment IS its resolution figure. `outcome`
        must be the VENUE's official final (the published resolution
        — see _venue_outcome), NEVER the bot's spot-vs-strike
        reading: the venue settles on a Chainlink TWAP, and on
        2026-11-23 a thin-margin window the bot's spot scored UP
        resolved DOWN at the venue, booking a phantom +$9.90 win
        over a real -$22.56 loss (H-20261123-2). When the official
        outcome is not yet published, the caller passes None and a
        residual window stays UNBOOKED here — _roll_window records
        it as a flagged provisional instead, and the venue final is
        booked when it lands (_correct_provisional_finals, or the
        startup reconcile from the venue's resolution activities).

        Returns the booked final, the previously-booked final if the
        market was already booked, or None when booking is impossible
        (no venue row, or a residual with an unknowable outcome) —
        the market then stays unbooked and the startup reconcile
        books it from the venue's resolution activity instead."""
        assert self.window is not None
        venue_slug = self._venue_slug or us_market_slug(self.window)
        existing = self._booked_windows.get(venue_slug)
        if existing is not None:
            return float(existing["pnl"])
        if venue is None:
            log.error("Ledger: no venue row at close of %s — window "
                      "NOT booked (will reconcile at next startup)",
                      venue_slug)
            self.reporter.error(
                source="ledger",
                message=(f"window-close booking skipped for "
                         f"{venue_slug}: venue positions read failed; "
                         f"will reconcile at next startup"))
            return None
        net = float(venue.get("net") or 0.0)
        cost = float(venue.get("cost") or 0.0)
        realized = float(venue.get("realized") or 0.0)
        eps = self.cfg.venue_guard_epsilon_shares
        if abs(net) <= eps and realized == 0.0 \
                and self._traded_this_window \
                and abs(self._window_pnl) > 0.01:
            # FULLY-EXITED WINDOW GAP (2026-10-20 live incident,
            # RC3): once a position is fully exited, the venue drops
            # the market's positions row (net/realized read back as
            # 0) and NO position-resolution activity is ever emitted
            # for it (net at resolution is zero — verified against
            # the venue activity stream for the 2026-10-20 2015z
            # market, whose real final was -$78.34 while this path
            # booked $0.00). The row's zeros are therefore NOT
            # evidence of a flat window when the bot's own fill math
            # shows nonzero realized exit flow: do NOT book — the
            # window stays unbooked and the startup reconcile books
            # it from the venue's trade-activity cash flows instead.
            log.error("Ledger: %s fully exited before close; venue "
                      "row reads zero but local exit flow is %+.2f — "
                      "NOT booked (startup reconcile will book from "
                      "venue trade activities)", venue_slug,
                      self._window_pnl)
            self.reporter.error(
                source="ledger",
                message=(f"window-close booking deferred for "
                         f"{venue_slug}: fully-exited window, venue "
                         f"row zero vs local exit flow "
                         f"{self._window_pnl:+.2f}; startup reconcile "
                         f"will book from venue trade activities"))
            return None
        if abs(net) > eps and outcome is None:
            log.error("Ledger: %s closed with a %.2f-share residual "
                      "but an unknowable outcome — NOT booked (will "
                      "reconcile at next startup)", venue_slug, net)
            self.reporter.error(
                source="ledger",
                message=(f"window-close booking skipped for "
                         f"{venue_slug}: residual {net:.2f} sh with "
                         f"unknown outcome; will reconcile at next "
                         f"startup"))
            return None
        leg_won = (net > 0 and outcome == "UP") or \
                  (net < 0 and outcome == "DOWN")
        final = realized + abs(net) * (1.0 if leg_won else 0.0) - cost \
            if abs(net) > eps else realized
        self._book_window(venue_slug, final, source="window_close")
        return round(final, 4)

    async def _venue_outcome(self) -> Optional[str]:
        """The VENUE's official final outcome ("UP" | "DOWN") for the
        current window, from the published resolution (Gamma) — the
        same source settlement recovery books missed windows from.
        None when the market is not decisively resolved yet (the
        normal case seconds after the close) or cannot be read: the
        caller then treats the settlement as PROVISIONAL and never
        books from the bot's own spot reading (H-20261123-2)."""
        if self.window is None:
            return None
        resolver = getattr(self.discovery, "fetch_outcome", None)
        if resolver is None:
            return None
        try:
            return await resolver(int(self.window.window_start_ts))
        except Exception as exc:
            log.error("Venue outcome lookup failed for %s: %s",
                      self.window.slug, exc)
            return None

    async def _correct_provisional_finals(self) -> None:
        """Book the venue FINAL for every provisional window whose
        resolution has landed (live only; called at each window
        setup). The provisional estimate is replaced by the venue's
        figure in the ledger and a settlement_corrected event
        records the estimate, the final, and the delta. Windows
        whose finals are still unavailable stay provisional; the
        startup reconcile remains the backstop (a provisional slug
        is never in _booked_windows, so reconcile books it from the
        venue's resolution activities exactly once)."""
        if self.cfg.dry_run or not self._provisional_windows:
            return
        getter = getattr(self.adapter, "get_market_finals", None)
        if getter is None:
            return
        try:
            finals = await getter()
        except Exception as exc:
            log.error("Provisional correction: venue finals read "
                      "raised: %s", exc)
            return
        if not finals:
            return
        # ORDER-ID ATTRIBUTION (fixpack): a provisional slug is the
        # bot's own window, but its venue final is still an
        # ACCOUNT-level figure — manual flow in the same window
        # would be absorbed by booking it raw. Apply the same
        # attribution as the startup reconcile; an inseparable
        # market stays provisional for a later pass.
        detail = await self._fetch_order_detail()
        if detail is None:
            log.error("Provisional correction: order detail "
                      "unavailable — corrections deferred (never "
                      "booked unattributed)")
            return
        traded_slugs = self._traded_venue_slugs()
        changed = False
        for slug in sorted(self._provisional_windows):
            if slug not in finals:
                continue
            if slug in self._booked_windows:
                self._provisional_windows.pop(slug)
                changed = True
                continue  # startup reconcile already booked it
            final = float(finals[slug])
            if isinstance(detail, dict):
                verdict = self._finals_attribution(
                    slug, final, detail.get(slug), traded_slugs)
                if verdict is None:
                    continue  # stays provisional; never booked blind
                final = verdict
            entry = self._provisional_windows.pop(slug)
            changed = True
            self._book_window(slug, final,
                              source="venue_final_correction")
            estimate = entry.get("estimate")
            delta = (round(final - float(estimate), 4)
                     if estimate is not None else None)
            log.error("Settlement CORRECTED for %s: provisional "
                      "estimate %s (spot outcome %s) replaced by the "
                      "venue final %+.4f (delta %s)",
                      slug, estimate, entry.get("spot_outcome"),
                      final, delta)
            self.reporter.emit(
                "settlement_corrected", slug=slug,
                provisional_estimate=estimate,
                spot_outcome=entry.get("spot_outcome"),
                final_pnl_usdc=round(final, 4), delta_usdc=delta)
        if changed:
            self._save_state()

    def reconcile_persisted_position(self) -> None:
        """Called once the current window is known. Restores a persisted
        position whose window is still live; a position whose window
        already ended while the bot was down is marked settled-unknown:
        learning record with unknown outcome + an error event (the
        end-of-window spot was never captured, so no honest P/L exists
        in dry-run; live, the venue settled it independently)."""
        persisted = self._persisted_position
        if persisted is None:
            return
        self._persisted_position = None
        if self.window is not None and persisted.get("window_slug") == self.window.slug:
            self.strategy.position = Position(
                token_id=persisted["token_id"], label=persisted["label"],
                shares=persisted["shares"], entry_price=persisted["entry_price"],
                entry_spot=persisted.get("entry_spot", 0.0),
                opened_ts=persisted.get("opened_ts", time.time()))
            if isinstance(self.adapter, DryRunAdapter):
                # CLASS 17 FIX: the fresh adapter never saw this
                # position's BUY fills — seed its sellable inventory
                # so the restored position's exit can credit (once).
                self.adapter.note_restored_position(
                    persisted["token_id"], float(persisted["shares"]))
            self._open_trade = persisted.get("entry_context")
            self._traded_this_window = True
            log.warning("Restored open position from state: %s %.2f sh @ %.3f "
                        "(window %s)", persisted["label"], persisted["shares"],
                        persisted["entry_price"], persisted["window_slug"])
            return
        ctx = persisted.get("entry_context") or {}
        self.reporter.learning({
            "window_slug": persisted.get("window_slug"),
            "leg": persisted.get("label"),
            "entry": ctx.get("entry"),
            "exit": {"reason": "settlement_unknown_bot_down", "price": None,
                     "realized_pnl_usdc": None},
            "counterfactuals": {"window_outcome": None,
                                "pnl_if_held_to_settlement_usdc": None,
                                "pnl_if_first_exit_signal_usdc": None,
                                "fair_on_right_side": None},
        })
        self.reporter.error(
            source="state_reconcile",
            message=(f"persisted position {persisted.get('label')} "
                     f"{persisted.get('shares')} sh in window "
                     f"{persisted.get('window_slug')} ended while the bot "
                     f"was down; marked settled-unknown"))
        log.error("Persisted position in window %s ended while bot was down; "
                  "marked settled-unknown", persisted.get("window_slug"))

    # ------------------------------------- settlement recovery (dry-run only)
    @staticmethod
    def _gamma_epoch(slug: Optional[str]) -> Optional[int]:
        """Window start epoch embedded in a Gamma slug
        (btc-updown-15m-<epoch>), or None for any other slug shape
        (US venue slugs carry a date + HHMMz suffix instead)."""
        if not slug:
            return None
        tail = slug.rsplit("-", 1)[-1]
        return int(tail) if tail.isdigit() else None

    def _scan_report_streams(self) -> tuple[set, dict]:
        """Read the append-only report streams for recovery inputs:
        the set of slugs that already have a window_close event, and
        slug -> the latest settled-unknown learning record (written
        by reconcile_persisted_position when a position's window
        ended while the bot was down)."""
        closed: set = set()
        unknowns: dict[str, dict] = {}
        try:
            with open(os.path.join(self.reporter.dir, "events.jsonl"),
                      encoding="utf-8") as fh:
                for line in fh:
                    try:
                        ev = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if ev.get("event") == "window_close" and ev.get("slug"):
                        closed.add(ev["slug"])
        except OSError:
            pass
        try:
            with open(os.path.join(self.reporter.dir, "learning.jsonl"),
                      encoding="utf-8") as fh:
                for line in fh:
                    try:
                        rec = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if (rec.get("exit") or {}).get("reason") == \
                            "settlement_unknown_bot_down" \
                            and rec.get("window_slug"):
                        unknowns[rec["window_slug"]] = rec
        except OSError:
            pass
        return closed, unknowns

    def _traded_venue_slugs(self) -> set:
        """Venue slugs of markets this bot actually traded, derived
        from the entry/exit events in its own report stream (whose
        slugs are Gamma-style btc-updown-15m-<epoch>). Used to scope
        the startup trade-cashflow reconcile so only bot flow — never
        the account's manual flow — can be booked from trades."""
        slugs: set = set()
        try:
            with open(os.path.join(self.reporter.dir, "events.jsonl"),
                      encoding="utf-8") as fh:
                for line in fh:
                    try:
                        ev = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if ev.get("event") not in ("entry", "exit"):
                        continue
                    epoch = self._gamma_epoch(ev.get("slug"))
                    if epoch is None:
                        continue
                    start = datetime.fromtimestamp(
                        epoch, tz=timezone.utc)
                    slugs.add(f"cpc-btc-updown-15m-{start:%Y-%m-%d}-"
                              f"{start:%H%M}z")
        except OSError:
            pass
        return slugs

    def _bot_order_ids(self) -> set:
        """Venue order IDs from the placed-orders journal."""
        return {entry.get("order_id") for entry in
                self._order_journal.values() if entry.get("order_id")}

    def _attribute_market(self, slug: str, detail_entry: Optional[dict],
                          traded_slugs: set) -> dict:
        """Split one market's per-order venue detail into the bot's
        flow and everyone else's. Returns {bot_pnl, bot_net_qty,
        bot_filled, other_pnl, other_filled}: `*_filled` says whether
        any order on that side actually filled (qty > 0)."""
        out = {"bot_pnl": 0.0, "bot_net_qty": 0.0, "bot_filled": False,
               "other_pnl": 0.0, "other_filled": False}
        if not detail_entry:
            return out
        journal_ids = self._bot_order_ids()
        in_stream = slug in traded_slugs
        for oid, info in (detail_entry.get("orders") or {}).items():
            if float(info.get("qty") or 0.0) <= 0:
                continue
            is_bot = oid in journal_ids or (
                in_stream and info.get("kind") == "apibot")
            pnl = float(info.get("pnl") or 0.0)
            if is_bot:
                out["bot_filled"] = True
                out["bot_pnl"] += pnl
                out["bot_net_qty"] += float(info.get("net_qty") or 0.0)
            else:
                out["other_filled"] = True
                out["other_pnl"] += pnl
        out["bot_pnl"] = round(out["bot_pnl"], 4)
        out["other_pnl"] = round(out["other_pnl"], 4)
        return out

    @property
    def _quarantine_path(self) -> str:
        return os.path.join(self.reporter.dir,
                            "quarantined_activity.jsonl")

    def _quarantine_activity(self, slug: str, amount: float, *,
                             reason: str) -> None:
        """Record venue activity that could not be tied to a bot
        order in reports/quarantined_activity.jsonl (market, amount,
        reason) — the audit trail for everything the ledger and the
        budget counter deliberately did NOT book. Deduped on
        (slug, reason, amount) across restarts (the reconcile runs
        every startup; the same unattributed market must not spam
        the file), and mirrored as an activity_quarantined event the
        first time it is recorded."""
        key = (slug, reason, round(float(amount), 4))
        if self._quarantine_seen is None:
            self._quarantine_seen = set()
            try:
                with open(self._quarantine_path, encoding="utf-8") as fh:
                    for line in fh:
                        try:
                            rec = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        self._quarantine_seen.add((
                            rec.get("slug"), rec.get("reason"),
                            round(float(rec.get("amount") or 0.0), 4)))
            except OSError:
                pass
        if key in self._quarantine_seen:
            return
        self._quarantine_seen.add(key)
        rec = {"ts": datetime.now(timezone.utc).isoformat(),
               "epoch": time.time(), "slug": slug,
               "amount": round(float(amount), 4), "reason": reason}
        try:
            with open(self._quarantine_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(rec) + "\n")
                fh.flush()
                os.fsync(fh.fileno())
        except OSError as exc:
            log.error("Quarantine: could not append %s: %s",
                      self._quarantine_path, exc)
        log.error("Quarantined unattributed venue activity: %s "
                  "%+.4f (%s) — NOT booked into the ledger or the "
                  "budget counter", slug, amount, reason)
        self.reporter.emit("activity_quarantined", slug=slug,
                           amount_usdc=round(float(amount), 4),
                           reason=reason)

    def _quarantined_total_since(self, since_ts: float) -> float:
        """Sum of quarantined amounts recorded at/after `since_ts`
        (the manual-activity explanation the drift alarm carries)."""
        total = 0.0
        try:
            with open(self._quarantine_path, encoding="utf-8") as fh:
                for line in fh:
                    try:
                        rec = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if float(rec.get("epoch") or 0.0) >= since_ts:
                        total += float(rec.get("amount") or 0.0)
        except OSError:
            pass
        return round(total, 4)

    async def _fetch_order_detail(self):
        """The adapter's per-order venue detail, tri-state:
        a dict (possibly empty) when the read succeeded, None when
        the adapter offers the read but it FAILED (callers fail
        closed — no unattributed booking that pass), or the string
        "legacy" when the adapter has no such read at all (older
        adapters/stubs: attribution is impossible at this layer and
        callers keep the pre-fixpack behavior, documented there)."""
        getter = getattr(self.adapter, "get_market_order_detail", None)
        if getter is None:
            return "legacy"
        try:
            return await getter()
        except Exception as exc:
            log.error("Order detail read raised: %s", exc)
            return None

    def _finals_attribution(self, slug: str, final: float,
                            detail_entry: Optional[dict],
                            traded_slugs: set) -> Optional[float]:
        """What (if anything) may be booked for one market's
        ACCOUNT-level venue final, given its per-order detail.
        Returns the bot-attributable figure, or None when nothing
        may be booked (unattributed activity is quarantined here;
        an inseparable mixed market stays unbooked and loud)."""
        if detail_entry is None:
            # No TRADE activity for this market inside the scan
            # depth. A market the bot demonstrably traded (its own
            # entry/exit stream) keeps the legacy behavior — its
            # trades scrolled past the bounded scan and the venue
            # final is the only surviving record. Anything else is
            # unattributed account activity.
            if slug in traded_slugs:
                return final
            self._quarantine_activity(
                slug, final, reason="unattributed_final_no_bot_fills")
            return None
        attr = self._attribute_market(slug, detail_entry, traded_slugs)
        if not attr["bot_filled"]:
            # THE 2026-12-08 2200z CASE: the bot may even have a
            # journaled order here, but it never FILLED — every
            # filled order in the market is someone else's (manual)
            # flow, and the account final is their money.
            self._quarantine_activity(
                slug, final, reason="unattributed_final_no_bot_fills")
            return None
        if not attr["other_filled"]:
            return final  # every filled order is the bot's own
        # Mixed market: bot and manual flow share the account final.
        if abs(attr["bot_net_qty"]) <= 0.011:
            # The bot fully exited, so its final is exactly its own
            # trade P/L; the rest of the account final is not its
            # money and is quarantined as the remainder.
            self._quarantine_activity(
                slug, round(final - attr["bot_pnl"], 4),
                reason="unattributed_remainder_mixed_market")
            return attr["bot_pnl"]
        # The bot held a residual AND manual flow shared the market:
        # the settlement component cannot be split from the account
        # final without the winning side. Fail closed — the market
        # stays unbooked (the reconcile backlog keeps it loud) and
        # the final is quarantined as unbookable rather than
        # guessed at.
        log.error("Ledger reconcile: %s is a MIXED market (bot "
                  "residual %+.4f sh plus manual flow); its account "
                  "final %+.4f cannot be split — NOT booked",
                  slug, attr["bot_net_qty"], final)
        self._quarantine_activity(
            slug, final, reason="mixed_market_residual_unseparable")
        return None

    async def recover_settlements(self) -> None:
        """Startup settlement recovery (dry-run; called once from
        run() before trading — live mode reconciles from venue finals
        in reconcile_ledger instead and never reaches here).

        When the bot dies mid-window (VM replacement, ~every 1–2 h),
        the window never rolls: trades that already exited sit in
        pending_learning forever, an open position is dropped by
        reconcile_persisted_position as settled-unknown, and the
        window's P/L is never booked. This pass finds every such
        remnant whose window has ended, resolves the outcome from the
        Gamma event's published resolution (the market's official
        Chainlink-TWAP settlement — the same comparison the live
        close makes), and books the window through the normal
        accounting path: settlement of any leftover position (cash +
        exit event), finalized learning post-mortems for every trade,
        counters, and a window_close event — every record flagged
        recovered=True so reports can tell recovered bookings from
        live ones.

        Exactly-once: booked remnants are removed from state and the
        slug is recorded in recovered_windows (persisted); a slug
        that already has a window_close in the stream is never
        re-booked. A window whose outcome cannot be determined, or
        whose position cost basis was never persisted, is left
        settled-unknown with the reason logged — never guessed."""
        if not self.cfg.dry_run:
            return
        now = time.time()
        closed_slugs, unknown_records = self._scan_report_streams()
        remnants: dict[str, dict] = {}

        def bucket(slug: str) -> dict:
            return remnants.setdefault(slug, {"pending": [],
                                              "position": None})

        # (a) A persisted open position whose window already ended.
        # Intercepted here BEFORE _setup_window's reconcile can mark
        # it settled-unknown; if recovery cannot resolve it, the
        # persisted record is left in place and that reconcile runs
        # as before (a later startup's scan retries from the
        # settled-unknown learning record it writes).
        persisted = self._persisted_position
        if persisted is not None:
            slug = persisted.get("window_slug")
            epoch = self._gamma_epoch(slug)
            end_ts = persisted.get("window_end_ts") or (
                epoch + WINDOW_SECONDS if epoch is not None else 0)
            if slug and end_ts and end_ts <= now:
                bucket(slug)["position"] = ("persisted", persisted)
        # (b) Exited trades whose window never rolled (their realized
        # P/L is known; only the outcome and booking are missing).
        for trade in list(self._pending_learning):
            slug = trade.get("window_slug")
            epoch = self._gamma_epoch(slug)
            if slug and epoch is not None \
                    and epoch + WINDOW_SECONDS <= now:
                bucket(slug)["pending"].append(trade)
        # (c) Positions already dropped as settled-unknown by an
        # earlier reconcile (learning record carries the entry).
        for slug, rec in unknown_records.items():
            epoch = self._gamma_epoch(slug)
            if epoch is not None and epoch + WINDOW_SECONDS <= now:
                b = bucket(slug)
                if b["position"] is None:
                    b["position"] = ("unknown_record", rec)
        if not remnants:
            return
        booked = 0
        for slug in sorted(remnants,
                           key=lambda s: self._gamma_epoch(s) or 0):
            remnant = remnants[slug]
            if slug in closed_slugs or slug in self._recovered_windows:
                # Already booked (live close or an earlier recovery):
                # drop the stale remnants without booking again.
                self._discard_remnants(slug, remnant)
                continue
            epoch = self._gamma_epoch(slug)
            outcome: Optional[str] = None
            resolver = getattr(self.discovery, "fetch_outcome", None)
            if resolver is not None and epoch is not None:
                try:
                    outcome = await resolver(epoch)
                except Exception as exc:
                    log.error("Settlement recovery: outcome lookup "
                              "for %s raised: %s", slug, exc)
            if outcome is None:
                log.error("Settlement recovery: %s outcome could not "
                          "be determined from the published "
                          "resolution; left settled-unknown (will "
                          "retry next startup)", slug)
                continue
            pnl = await self._book_recovered_window(slug, outcome,
                                                    remnant)
            if pnl is None:
                continue  # reason already logged; remnants left as-is
            booked += 1
            log.info("Settlement recovery: booked %s outcome=%s "
                     "pnl=%+.4f — cum %+.2f, windows=%d",
                     slug, outcome, pnl, self._cum_pnl,
                     self._windows_traded)
        if booked and isinstance(self.adapter, DryRunAdapter):
            self._balance_cache = self.adapter.cash

    def _discard_remnants(self, slug: str, remnant: dict) -> None:
        """Drop recovery remnants for a window that is already booked
        (defensive exactly-once guard; see recover_settlements)."""
        if remnant["pending"]:
            self._pending_learning = [
                t for t in self._pending_learning
                if t.get("window_slug") != slug]
        if remnant["position"] is not None \
                and self._persisted_position is not None \
                and self._persisted_position.get("window_slug") == slug:
            self._persisted_position = None
        log.warning("Settlement recovery: %s already booked; dropped "
                    "stale remnants without re-booking", slug)
        self._save_state()

    async def _book_recovered_window(self, slug: str, outcome: str,
                                     remnant: dict) -> Optional[float]:
        """Book one recovered window through the dry-run accounting
        path (mirrors _roll_window's settlement + close): settle a
        leftover position (adapter cash, exit event, post-mortem),
        finalize the exited trades' post-mortems, update cum/day
        counters (day figures only when the window's own UTC date is
        today), emit the window_close, clear the remnants, persist.
        Returns the window P/L, or None when the window cannot be
        honestly booked (position cost basis missing and nothing
        else to book) — the caller then leaves it settled-unknown."""
        window_pnl = 0.0
        # Ledger delta: the part of window_pnl NOT yet reflected in
        # _cum_pnl. Exit-time fills credit _cum_pnl when they are
        # applied, and the trade's exit record is persisted in the same
        # _save_state() — so a persisted exit record means its P/L is
        # already in _cum_pnl and only the settlement path below adds
        # new ledger value. Adding both double-counted +$42.6635 on
        # window 1792632600 (2026-10-22: exit credited cum at 01:36,
        # recovery credited it again at 03:30).
        ledger_add = 0.0
        settled_result: Optional[str] = None
        strike: Optional[float] = None
        pos_item = remnant["position"]
        if pos_item is not None:
            kind, data = pos_item
            if kind == "persisted":
                leg = data.get("label")
                shares = data.get("shares")
                entry_price = data.get("entry_price")
                entry = (data.get("entry_context") or {}).get("entry") or {
                    "price": entry_price, "shares": shares,
                    "fair_value": None, "slippage_vs_ask": None}
                first_exit_signal = (data.get("entry_context")
                                     or {}).get("first_exit_signal")
                strike = data.get("strike")
                token_id = data.get("token_id") or ""
                entry_spot = data.get("entry_spot") or 0.0
                opened_ts = data.get("opened_ts") or 0.0
            else:  # unknown_record: entry rides on the learning record
                leg = data.get("leg")
                entry = data.get("entry") or {}
                shares = entry.get("shares")
                entry_price = entry.get("price")
                first_exit_signal = None
                token_id, entry_spot, opened_ts = "", 0.0, 0.0
            if not leg or not shares or float(shares) <= 0 \
                    or entry_price is None:
                log.error("Settlement recovery: %s position (%s) has "
                          "no persisted cost basis (shares=%s, "
                          "entry_price=%s) — its settlement cannot be "
                          "booked honestly; %s", slug, leg, shares,
                          entry_price,
                          "booking the exited trades only"
                          if remnant["pending"] else
                          "window left settled-unknown")
                if not remnant["pending"]:
                    return None
            else:
                shares = float(shares)
                entry_price = float(entry_price)
                won = leg == outcome
                settle_pnl = shares * ((1.0 if won else 0.0)
                                       - entry_price)
                window_pnl += settle_pnl
                ledger_add += settle_pnl
                await self.adapter.settle_position(Position(
                    token_id=token_id, label=leg, shares=shares,
                    entry_price=entry_price, entry_spot=entry_spot,
                    opened_ts=opened_ts), won)
                self.reporter.exit(
                    slug=slug, leg=leg, reason="settlement",
                    price=1.0 if won else 0.0, shares=shares,
                    pnl=settle_pnl, exit_rule="settlement",
                    entry_price=entry_price, recovered=True)
                settled_result = ("settlement_win" if won
                                  else "settlement_loss")
                trade = {
                    "window_slug": slug, "leg": leg, "entry": entry,
                    "exit": {"ts": time.time(), "reason": "settlement",
                             "exit_rule": "settlement",
                             "price": 1.0 if won else 0.0,
                             "realized_pnl_usdc": round(settle_pnl, 4)},
                    "first_exit_signal": first_exit_signal,
                }
                rec = self._finalize_learning(trade, outcome)
                rec["recovered"] = True
                self.reporter.learning(rec)
        for trade in remnant["pending"]:
            exit_rec = trade.get("exit") or {}
            if exit_rec:
                # Exit-recorded trades were already credited to _cum_pnl
                # at exit time (see ledger_add above): they contribute
                # to the window's reported P/L and day attribution, but
                # must not touch the ledger again.
                window_pnl += float(exit_rec.get("realized_pnl_usdc")
                                    or 0.0)
            rec = self._finalize_learning(trade, outcome)
            rec["recovered"] = True
            self.reporter.learning(rec)
        # Counters (dry-run _roll_window semantics; day attribution
        # follows the window's OWN UTC date — a backfilled window
        # must not distort today's daily summary).
        epoch = self._gamma_epoch(slug)
        self._cum_pnl += ledger_add
        self._windows_traded += 1
        if window_pnl > 0:
            self._wins += 1
        if epoch is not None and time.strftime(
                "%Y-%m-%d", time.gmtime(epoch)) == self._day_date:
            self._day_windows += 1
            self._day_pnl += window_pnl
            if window_pnl > 0:
                self._day_wins += 1
        result = settled_result or (
            "win" if window_pnl > 0
            else "loss" if window_pnl < 0 else "flat")
        self.reporter.window_close(
            slug=slug, result=result, window_pnl=window_pnl,
            cumulative_pnl=self._cum_pnl,
            windows_traded=self._windows_traded, wins=self._wins,
            outcome=outcome, final_spot=None, strike=strike,
            recovered=True)
        # Clear the remnants and record the booking BEFORE saving:
        # together with the window_close stream check this makes the
        # pass idempotent across restarts.
        if remnant["pending"]:
            self._pending_learning = [
                t for t in self._pending_learning
                if t.get("window_slug") != slug]
        if pos_item is not None and self._persisted_position is not None \
                and self._persisted_position.get("window_slug") == slug:
            self._persisted_position = None
        self._recovered_windows[slug] = {
            "pnl": round(window_pnl, 4), "outcome": outcome,
            "ts": time.time(), "source": "settlement_recovery",
        }
        self._save_state()
        return round(window_pnl, 4)

    # --------------------------------------------------- venue-truth adoption
    async def _fetch_venue_position(self) -> Optional[dict]:
        """Read portfolio.positions() for the current US market slug
        via the adapter. None = read failed / unsupported (UNKNOWN —
        callers fail closed; None is never treated as flat)."""
        slug = self._current_venue_slug()
        getter = getattr(self.adapter, "get_market_position", None)
        if slug is None or getter is None:
            return None
        try:
            return await getter(slug)
        except Exception as exc:
            log.error("Venue positions read for %s failed: %s", slug, exc)
            return None

    def _adopt_venue_position(self, venue: dict, *, source: str) -> Optional[Position]:
        """Adopt the venue's net position as the strategy's working
        position (merged-position directive: the venue is the
        authority; state.json/local state is a cache). Divergence
        beyond the share epsilon → venue wins, error event,
        venue_position_adopted event, a learning-record note, and a
        loud divergence_detected report event. Per the operator's
        2026-12-07 REPORT-ONLY policy (venue-reconciliation spec,
        Fix 3): a divergence that reconciles through adoption does
        NOT halt entries; the entries halt remains ONLY for a
        divergence that cannot be reconciled at all (adoption
        raised, or the adopted state still disagrees with the venue
        snapshot). Returns the adopted position (None = venue
        flat)."""
        assert self.window is not None and self.gateway is not None
        # EXACTLY-ONCE FILL INVARIANT (2026-10-20 live incident, RC1):
        # while any order for this window is unresolved, its fill may
        # already be inside the venue snapshot — adopting now and then
        # ALSO applying the order's own fill at its TTL-cancel read
        # double-counts it (both 2026-10-20 live trades filled exactly
        # 2x this way: pre-entry adoption set the position, the TTL
        # read applied the same fill again). Per-order adoption is
        # therefore DEFERRED until no order is pending; the order's
        # own resolution path (place read-back / TTL-cancel read,
        # delta-coordinated via _OpenOrderState.applied_filled) is the
        # single applier. Window setup/close adoptions are exempt:
        # _roll_window cancels and resolves every open order before
        # the close adoption, and setup runs with none pending.
        if self._open_orders and source in ("pre_entry", "pre_exit",
                                            "continuous"):
            log.warning("Venue adoption DEFERRED (%s): %d order(s) "
                        "unresolved for this window — position stays "
                        "local until their fills resolve",
                        source, len(self._open_orders))
            return self.strategy.position
        slug = self._current_venue_slug() or self.window.slug
        prev = self.strategy.position
        eps = self.cfg.venue_guard_epsilon_shares
        # CANONICAL comparison (2026-10-21 incident, Class 6): local
        # (leg, absolute shares, leg entry price) vs the venue's
        # YES-signed snapshot, converted to the same form first. A
        # DOWN position the venue holds as net=-N is the SAME
        # position as a local DOWN of N shares — never a divergence.
        diverged = self.gateway.positions_diverged(
            prev, venue, eps_shares=eps, price_tol=0.02)
        prev_dict = ({"label": prev.label, "shares": round(prev.shares, 4),
                      "entry_price": prev.entry_price} if prev else None)
        if not diverged:
            adopted = self.gateway.adopt(
                venue, up_token_id=self.window.up_token_id,
                down_token_id=self.window.down_token_id,
                entry_spot=self.window.strike or 0.0, now=time.time())
        else:
            # FIX 3 — divergence handling: REPORT AND ADOPT, DO NOT
            # HALT (venue-reconciliation spec; the operator's 2026-12-07
            # report-only policy, superseding the Phase 2 blow-up
            # fuse (a) day-latch for this class). The divergence is
            # reconciled HERE, by this adoption: local state is
            # corrected to venue truth and the position enters normal
            # management. Reconciliation is VERIFIED, not assumed:
            # adoption must complete without raising AND the adopted
            # state must agree with the venue snapshot on re-check.
            # Only a divergence that fails that test — the bot
            # cannot establish what it holds — keeps the entries
            # halt (the spec's flagged open question, resolved as:
            # halt only while ground truth is unobtainable). Exits
            # and settlement handling are never halted either way.
            adopt_error: Optional[str] = None
            try:
                adopted = self.gateway.adopt(
                    venue, up_token_id=self.window.up_token_id,
                    down_token_id=self.window.down_token_id,
                    entry_spot=self.window.strike or 0.0,
                    now=time.time())
            except Exception as exc:  # adoption itself failed
                adopted = prev
                adopt_error = f"{type(exc).__name__}: {exc}"
                log.error("VENUE ADOPTION FAILED (%s) %s: %s — "
                          "keeping local position %s; divergence is "
                          "UNRECONCILED", source, slug, adopt_error,
                          prev_dict)
            reconciled = (
                adopt_error is None
                and not self.gateway.positions_diverged(
                    adopted, venue, eps_shares=eps, price_tol=0.02))
            adopted_dict = (
                {"label": adopted.label,
                 "shares": round(adopted.shares, 4),
                 "entry_price": adopted.entry_price}
                if adopted is not None else None)
            will_halt = (
                not reconciled
                and self.cfg.fuse_on_position_divergence
                and source in ("pre_entry", "pre_exit",
                               "window_setup", "continuous"))
            log.error("VENUE DIVERGENCE (%s) %s: local=%s venue net=%.4f "
                      "avg_px=%s — adopting venue truth (reconciled=%s)",
                      source, slug, prev_dict, float(venue.get("net") or 0.0),
                      venue.get("avg_px"), reconciled)
            self.reporter.error(
                source="venue_adoption",
                message=(f"{source}: local position {prev_dict} diverged "
                         f"from venue net {venue.get('net')} @ avgPx "
                         f"{venue.get('avg_px')} in {slug}; "
                         + ("venue adopted" if reconciled else
                            f"UNRECONCILED (adopt_error={adopt_error}); "
                            f"entries halted")))
            self.reporter.learning({
                "record": "venue_divergence",
                "window_slug": slug, "source": source,
                "local_position": prev_dict,
                "venue": {"net": venue.get("net"),
                          "avg_px": venue.get("avg_px"),
                          "cost": venue.get("cost"),
                          "qty_bought": venue.get("qty_bought"),
                          "qty_sold": venue.get("qty_sold")},
                "resolution": ("venue_adopted" if reconciled
                               else "unreconciled"),
            })
            # The loud, always-on report event (Fix 3 step 2):
            # divergences are surfaced, never silent — reconciled
            # ones included, flagged entries_halted=False so briefs
            # can distinguish "reported, trading continues" from the
            # rare unreconciled halt.
            self.reporter.emit(
                "divergence_detected",
                slug=slug, window=self.window.slug, source=source,
                local=prev_dict,
                venue={"net": venue.get("net"),
                       "avg_px": venue.get("avg_px"),
                       "cost": venue.get("cost"),
                       "qty_bought": venue.get("qty_bought"),
                       "qty_sold": venue.get("qty_sold")},
                adopted=adopted_dict,
                reconciled=reconciled,
                adopt_error=adopt_error,
                entries_halted=will_halt,
                mode=("dry_run" if self.cfg.dry_run else "live"))
            if will_halt:
                self._halt_entries(
                    f"UNRECONCILABLE venue position divergence at "
                    f"{source} in {slug}: local {prev_dict} vs venue "
                    f"net {venue.get('net')} @ avgPx "
                    f"{venue.get('avg_px')} (adopt_error={adopt_error})")
        self.strategy.position = adopted
        if adopted is not None:
            self._traded_this_window = True
        self.reporter.venue_adopted(slug=slug, venue=venue,
                                     previous=prev_dict if diverged else None,
                                     source=source)
        return adopted

    # ------------------------------------------------------- self-audit
    # -------------------------------- continuous reconciliation (Fix 1)
    async def _reconcile_loop(self) -> None:
        """CONTINUOUS RECONCILIATION (venue-reconciliation spec,
        Fix 1): reconcile the local position against the venue
        positions record every RECONCILE_INTERVAL_SECONDS during
        live windows — not only at window setup / pre-entry /
        pre-exit / close — so a fill that landed while its read-
        backs failed (the 2026-12-07 secret fill sat unknown ~9
        minutes until a pre-entry check tripped on it) is adopted
        within one cadence. Divergences take the existing Fix 3
        path (adopt + divergence_detected; halt only when
        unreconcilable). Rate-limit polite: one positions read per
        cadence, in its own task — it never sits in the exit path —
        and it defers while any order is unresolved (that order's
        own resolution path owns its fills; adoption then would
        double-apply them — the exactly-once invariant)."""
        if self.cfg.dry_run:
            return
        interval = max(1.0, float(self.cfg.reconcile_interval_seconds))
        await asyncio.sleep(min(5.0, interval))
        while True:
            try:
                await self._reconcile_once()
                # BUDGET DRIFT ALARM (fixpack, Fix 2): on its own
                # slower cadence inside this loop — one balance read
                # per BUDGET_DRIFT_CHECK_SECONDS, never in the exit
                # path.
                if time.time() - self._last_drift_check_ts \
                        >= float(self.cfg.budget_drift_check_seconds):
                    self._last_drift_check_ts = time.time()
                    await self._check_budget_drift()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Continuous reconcile failed: %s", exc)
            await asyncio.sleep(interval)

    async def _reconcile_once(self) -> None:
        if self.cfg.dry_run or self.window is None \
                or self._venue_blocked:
            return
        if self._open_orders:
            return  # unresolved orders own their fills (exactly-once)
        venue = await self._fetch_venue_position()
        stats = self._reconcile_stats
        if venue is None:
            stats["failures"] += 1
            return
        stats["checks"] += 1
        stats["last_ts"] = time.time()
        slug = self._current_venue_slug() or self.window.slug
        eps = self.cfg.venue_guard_epsilon_shares
        diverged = self.gateway.positions_diverged(
            self.strategy.position, venue, eps_shares=eps,
            price_tol=0.02)
        if diverged:
            stats["divergences"] += 1
            self._adopt_venue_position(venue, source="continuous")
        else:
            self.gateway.sync_venue(venue)
            if slug not in self._reconcile_ok_windows:
                self._reconcile_ok_windows.add(slug)
                self.reporter.emit("reconcile_ok", slug=slug,
                                   source="continuous",
                                   checks=stats["checks"])
            # Freeze resolution: venue agreement with local state
            # proves a frozen leg's unverifiable order never landed
            # (cancelled_verified_flat) — lift the freeze early
            # instead of waiting for the window roll.
            for token in (self.window.up_token_id,
                          self.window.down_token_id):
                if self.gateway.leg_frozen_reason(token) is not None \
                        and self.gateway.unfreeze_leg(token):
                    self.reporter.emit(
                        "leg_entry_unfrozen", slug=slug,
                        token_id=token, source="continuous")
        self.reporter.set_status(
            reconcile_checks=stats["checks"],
            reconcile_divergences=stats["divergences"],
            reconcile_failures=stats["failures"],
            last_reconcile_ts=stats["last_ts"])
        # Unconfirmed-exit re-alerts: an exit that no channel could
        # confirm stays loud until it fills or the window settles.
        now = time.time()
        for token, info in list(self._exit_unconfirmed.items()):
            pos = self.strategy.position
            if pos is None or pos.token_id != token:
                self._exit_unconfirmed.pop(token, None)
                continue
            if now - float(info.get("last_ts") or 0.0) \
                    >= float(self.cfg.exit_unconfirmed_realert_seconds):
                info["last_ts"] = now
                self._emit_exit_unconfirmed(token, info,
                                            context="retrying")

    async def _self_audit_loop(self) -> None:
        """HOURLY SELF-AUDIT (Phase 2, 2026-10-20): ledger-vs-venue
        disagreement must never survive an hour undetected (the
        2015z window's wrong $0.00 booking sat invisible until the
        balance was checked by hand)."""
        await asyncio.sleep(self.cfg.self_audit_first_delay_seconds)
        while True:
            try:
                await self._run_self_audit()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Self-audit failed: %s", exc)
            await asyncio.sleep(self.cfg.self_audit_interval_seconds)

    async def _run_self_audit(self) -> None:
        eps = self.cfg.self_audit_epsilon_usdc
        if self.cfg.dry_run:
            # Paper: self-consistency — the last window_close event
            # this process produced must agree with the in-memory
            # ledger it reports.
            ok, detail = True, "no window closed yet this process"
            last_close = None
            try:
                with open(os.path.join(self.reporter.dir,
                                       "events.jsonl"),
                          encoding="utf-8") as fh:
                    for line in fh:
                        try:
                            ev = json.loads(line)
                        except json.JSONDecodeError:
                            continue
                        if ev.get("event") == "window_close":
                            last_close = ev
            except OSError:
                pass
            if last_close is not None:
                ev_ts = last_close.get("ts")
                ev_epoch = None
                if isinstance(ev_ts, str):
                    try:
                        ev_epoch = datetime.fromisoformat(
                            ev_ts.replace("Z", "+00:00")).timestamp()
                    except ValueError:
                        ev_epoch = None
                if ev_epoch is not None and ev_epoch >= self._started_ts:
                    # The invariant: cum == last close's cumulative
                    # + the CURRENT window's realized-so-far P/L.
                    # (Mid-window the ledger legitimately runs ahead
                    # of the last close by exactly _window_pnl —
                    # exits book into both as they fill. The first
                    # audit's naive cum-vs-close comparison flagged
                    # a healthy mid-window state; caught in the
                    # paper gate, 2026-10-20.)
                    expected = (float(
                        last_close.get("cumulative_pnl_usdc") or 0.0)
                        + self._window_pnl)
                    diff = abs(expected - self._cum_pnl)
                    ok = diff <= eps
                    detail = (f"last window_close cumulative + "
                              f"current window P/L vs in-memory "
                              f"ledger differ by ${diff:.4f}")
            self.reporter.emit("self_audit", ok=ok, mode="dry_run",
                               detail=detail)
            if not ok:
                log.error("SELF-AUDIT DIVERGENCE (paper): %s", detail)
                self.reporter.error(source="self_audit",
                                    message=detail)
            return
        # Live: recompute every booked market's figure from venue
        # activities (resolution finals first, trade cash flows for
        # fully-exited markets) and compare against the ledger.
        finals = None
        getter = getattr(self.adapter, "get_market_finals", None)
        if getter is not None:
            try:
                finals = await getter()
            except Exception as exc:
                log.error("Self-audit: finals read raised: %s", exc)
        flows = None
        flow_getter = getattr(self.adapter,
                              "get_market_trade_cashflows", None)
        if flow_getter is not None:
            try:
                flows = await flow_getter()
            except Exception as exc:
                log.error("Self-audit: cashflow read raised: %s", exc)
        if finals is None:
            self.reporter.emit("self_audit", ok=False, mode="live",
                               detail="venue finals unavailable")
            self.reporter.error(
                source="self_audit",
                message="hourly audit could not read venue finals")
            return
        # Fixpack: per-order detail for the attribution-aware
        # comparison below ("legacy"/None → pre-fixpack comparison).
        detail = await self._fetch_order_detail()
        traded_slugs = self._traded_venue_slugs()
        problems: list[str] = []
        coverage: list[str] = []
        venue_cum = 0.0
        booked_checked = 0.0
        checked = 0
        for slug, entry in sorted(self._booked_windows.items()):
            booked = float(entry.get("pnl") or 0.0)
            venue_fig: Optional[float] = None
            if slug in finals:
                venue_fig = float(finals[slug])
            elif flows is not None and slug in flows \
                    and abs(float(flows[slug].get("net_qty")
                                  or 0.0)) <= 0.011:
                venue_fig = float(flows[slug].get("pnl") or 0.0)
            if isinstance(detail, dict):
                attr = self._attribute_market(
                    slug, detail.get(slug), traded_slugs)
                if attr["other_filled"] and attr["bot_filled"] \
                        and abs(attr["bot_net_qty"]) <= 0.011:
                    # Mixed market (fixpack): the ledger holds
                    # the BOT-attributed figure by design — audit
                    # it against the same attribution, not the
                    # account-level venue figure, or every mixed
                    # market becomes a false hourly divergence.
                    venue_fig = attr["bot_pnl"]
            if venue_fig is None:
                # COVERAGE, not divergence (the -$17.56 flag of
                # 2026-10-20/21, resolved in incidents.md Class 6):
                # the venue activity scan is depth-bounded — old
                # markets' activities scroll past it — and flat $0
                # markets emit no activities at all. An unverifiable
                # market is excluded from BOTH sides of the
                # cumulative comparison; comparing a partial venue
                # sum against the full ledger manufactured a false
                # divergence of exactly the unverifiable total
                # (+$17.56 booked 2026-10-17 on a market whose
                # activities had scrolled beyond scan depth).
                # Nonzero unverifiable bookings stay VISIBLE here
                # every audit — coverage is reported, never silently
                # dropped — they just cannot fail the comparison.
                if abs(booked) > eps:
                    coverage.append(
                        f"{slug}: booked ${booked:+.2f} unverifiable "
                        f"(beyond venue scan depth)")
                continue
            checked += 1
            venue_cum += venue_fig
            booked_checked += booked
            if abs(venue_fig - booked) > eps:
                problems.append(
                    f"{slug}: booked ${booked:+.4f} vs venue "
                    f"${venue_fig:+.4f}")
        # Like-for-like cumulative: BOTH sums span only the markets
        # the venue could actually verify in this pass.
        divergence = venue_cum - booked_checked
        if abs(divergence) > eps:
            problems.append(
                f"cumulative (checked scope): ledger "
                f"${booked_checked:+.4f} vs venue ${venue_cum:+.4f} "
                f"(divergence ${divergence:+.4f})")
        ok = not problems
        self.reporter.emit(
            "self_audit", ok=ok, mode="live", checked_markets=checked,
            divergence_usdc=round(divergence, 4),
            problems=problems[:10], coverage=coverage[:10])
        if ok:
            log.info("SELF-AUDIT clean: %d booked markets agree with "
                     "venue (checked cum $%+.2f; %d unverifiable "
                     "in coverage)", checked, booked_checked,
                     len(coverage))
        else:
            log.error("SELF-AUDIT DIVERGENCE: %s",
                      "; ".join(problems[:10]))
            self.reporter.error(
                source="self_audit",
                message=("hourly audit divergence: "
                         + "; ".join(problems[:5])))
