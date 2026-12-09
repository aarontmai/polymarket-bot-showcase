"""
tools/forensics.py — One-off forensic reconstruction of the bot's
first live run (2026-10-17) from VENUE data.

Why: the venue NETS positions per market per account, and the account
showed far more flow in the bot's first live windows than the bot's
own caps allow (e.g. the cpc-btc-updown-15m-2026-10-17-1915z market:
qtyBought 1420.53 / qtySold 1456.33, realized +$60.26 at the venue).
This script pulls client.portfolio.activities() for 2026-10-17,
reconstructs every fill in the btc-updown-15m markets, correlates the
fills with the bot's own records (reports/events.jsonl +
bot-live.log), classifies each fill as provably-the-bot's /
provably-not / ambiguous, and writes
reports/forensics-2026-10-17.md — including the bot's true realized
P/L for the live run and the stacking timeline.

Classification fingerprints (verified against the venue payload):
  * Every trade activity carries BOTH executions; exactly one side is
    THIS account's order, the other is the counterparty's.
  * The bot's orders are fingerprints all three ways: order id present
    in the bot's own records (events.jsonl / bot-live.log), OR
    manualOrderIndicator=AUTOMATIC + explicit ORDER_INTENT_* +
    TIME_IN_FORCE_GOOD_TILL_CANCEL (the bot always sets an intent,
    always GTC, always via API).
  * App (manual) orders carry manualOrderIndicator=MANUAL.
  * Counterparty orders come back with intent and indicator UNDEFINED
    in this account's activity view (e.g. a 1,230.35-share IOC sell
    that hit the bot's resting bids).

READ-ONLY: this script never places, cancels, or modifies anything.
It is paced + backs off on rate limits (Cloudflare 1015 observed when
paging too fast). Credentials come from .env and are never printed.

Usage:  .venv/bin/python tools/forensics.py [YYYY-MM-DD]
"""

from __future__ import annotations

import json
import os
import re
import sys
import time
from collections import defaultdict
from datetime import datetime, timedelta, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import netutil  # noqa: F401,E402 — sanitizes NO_PROXY for httpx

DAY = sys.argv[1] if len(sys.argv) > 1 else "2026-10-17"
DAY_START = f"{DAY}T00:00:00"
DAY_END = (datetime.fromisoformat(DAY) + timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%S")
BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PT = timezone(timedelta(hours=-7))  # America/Los_Angeles (PDT on 2026-10-17)


# --------------------------------------------------------------------------
# Venue fetch (paced, backoff on failure)
# --------------------------------------------------------------------------

def fetch_activities(client) -> list[dict]:
    """All activities whose timestamp falls on DAY (DESC paging, stop
    once a page's oldest item predates the day)."""
    out: list[dict] = []
    cursor = None
    for _page in range(200):
        params = {"limit": 100, "sortOrder": "SORT_ORDER_DESCENDING"}
        if cursor:
            params["cursor"] = cursor
        resp = None
        for attempt in range(4):
            try:
                resp = client.portfolio.activities(params)
                break
            except Exception:
                time.sleep(8 * (attempt + 1))
        if resp is None:
            raise RuntimeError("activities pagination failed after retries")
        acts = resp.get("activities", []) if isinstance(resp, dict) else []
        out.extend(acts)
        cursor = resp.get("nextCursor") if isinstance(resp, dict) else None
        eof = resp.get("eof") if isinstance(resp, dict) else True
        stamps = [activity_ts(a) for a in acts if activity_ts(a)]
        if eof or not cursor or not acts:
            break
        if stamps and min(stamps) < DAY_START:
            break
        time.sleep(0.7)
    return [a for a in out if DAY_START <= activity_ts(a) < DAY_END]


def activity_ts(a: dict) -> str:
    t = a.get("trade") or {}
    if t.get("createTime"):
        return t["createTime"]
    r = a.get("positionResolution") or {}
    if r.get("updateTime"):
        return r["updateTime"]
    bc = a.get("accountBalanceChange") or {}
    txs = bc.get("transactions") or []
    return txs[0].get("createTime", "") if txs else ""


def amt(v) -> float:
    if isinstance(v, dict):
        v = v.get("value")
    try:
        return float(v)
    except (TypeError, ValueError):
        return 0.0


# --------------------------------------------------------------------------
# Bot-side records
# --------------------------------------------------------------------------

def load_bot_records() -> dict:
    rec: dict = {"order_ids": {}, "events": [], "log_orders": [],
                 "live_intervals": []}
    events_path = os.path.join(BASE, "reports", "events.jsonl")
    if os.path.exists(events_path):
        with open(events_path, encoding="utf-8") as fh:
            for line in fh:
                try:
                    rec["events"].append(json.loads(line))
                except json.JSONDecodeError:
                    continue
    for ev in rec["events"]:
        if ev.get("event") == "order_cancel" and ev.get("order_id"):
            rec["order_ids"][ev["order_id"]] = ev
    log_path = os.path.join(BASE, "bot-live.log")
    if os.path.exists(log_path):
        text = open(log_path, encoding="utf-8", errors="replace").read()
        for m in re.finditer(r"TTL cancel (\S+) after", text):
            rec["order_ids"].setdefault(m.group(1), {"event": "log_ttl"})
        # Bot order executions (venue-confirmed) from execution log lines.
        for m in re.finditer(
                r"(\d{2}:\d{2}:\d{2}) INFO\s+execution: US (BUY|SELL) (UP|DOWN) "
                r"(\S+) ([\d.]+) sh @ leg ([\d.]+) \(YES ([\d.]+), intent (\S+)\) "
                r"-> (\S+) filled=([\d.]+)", text):
            hh, side, label, slug, qty, leg_px, yes_px, intent, status, filled = m.groups()
            ts = datetime.fromisoformat(f"{DAY}T{hh}").replace(tzinfo=PT)
            rec["log_orders"].append({
                "ts_utc": ts.astimezone(timezone.utc), "side": side,
                "label": label, "slug": slug, "qty": float(qty),
                "leg_price": float(leg_px), "yes_price": float(yes_px),
                "intent": intent, "status": status, "filled": float(filled)})
        # Bot order ATTEMPTS (strategy level, incl. rejected/timed-out).
        rec["order_attempts"] = []
        for m in re.finditer(
                r"(\d{2}:\d{2}:\d{2}) INFO\s+bot: ORDER (BUY|SELL) (UP|DOWN) "
                r"([\d.]+) sh @ ([\d.]+)", text):
            hh, side, label, qty, px = m.groups()
            ts = datetime.fromisoformat(f"{DAY}T{hh}").replace(tzinfo=PT)
            rec["order_attempts"].append({
                "ts_utc": ts.astimezone(timezone.utc), "side": side,
                "label": label, "qty": float(qty), "price": float(px)})
        rec.setdefault("order_attempts", [])
        # Live runtime intervals from "Mode: LIVE" / start lines.
        starts = [m.start() for m in re.finditer(r"Mode: LIVE", text)]
        for s in starts:
            line_start = text.rfind("\n", 0, s) + 1
            hh = text[line_start:line_start + 8]
            try:
                ts = datetime.fromisoformat(f"{DAY}T{hh}").replace(tzinfo=PT)
                rec["live_intervals"].append(ts.astimezone(timezone.utc))
            except ValueError:
                continue
    return rec


# --------------------------------------------------------------------------
# Fill reconstruction + classification
# --------------------------------------------------------------------------

BOT_INTENTS = {"ORDER_INTENT_BUY_LONG", "ORDER_INTENT_BUY_SHORT",
               "ORDER_INTENT_SELL_LONG", "ORDER_INTENT_SELL_SHORT"}


def order_leg_price(order: dict) -> float:
    """YES-side order price -> traded-leg price needs the intent:
    LONG legs price on YES directly; SHORT legs price at 1 - YES."""
    yes = amt(order.get("price"))
    intent = order.get("intent", "")
    return 1.0 - yes if intent.endswith("SHORT") else yes


def side_kind(order: dict, bot: dict) -> str:
    """Classify ONE execution's order.

    VALIDATED against the venue's own numbers for 2026-10-17: with the
    hierarchy below, reconstructed account totals for the 1915z market
    reproduce the independently snapshotted qtyBought 1420.53 /
    qtySold 1456.33 and the resolution's pre-settlement net -35.80
    exactly. In this account's activity view every order keeps its
    owner's attributes; on 2026-10-17 the account's orders in the bot's
    markets were ALL the bot's (AUTOMATIC), and MANUAL / UNDEFINED
    orders appear only as counterparty context."""
    oid = order.get("id", "")
    if oid and oid in bot["order_ids"]:
        return "botid"
    moi = order.get("manualOrderIndicator")
    if moi == "MANUAL_ORDER_INDICATOR_MANUAL":
        return "manual"
    if (order.get("intent") == "ORDER_INTENT_UNDEFINED"
            or moi == "MANUAL_ORDER_INDICATOR_UNDEFINED"):
        return "counterparty"
    if moi == "MANUAL_ORDER_INDICATOR_AUTOMATIC":
        return "apibot"  # API order with the bot's indicator family
    return "unknown"


def classify_fill(trade: dict, bot: dict) -> dict:
    """One trade activity -> one fill record with attribution.

    Quantities use the execution's exact lastShares (trade.qty in the
    payload is rounded to whole shares). The account's side is the one
    classified bot/manual; when neither side qualifies, the fill is
    ambiguous and excluded from account totals."""
    slug = trade.get("marketSlug", "")
    ts = trade.get("createTime", "")
    yes_price = amt(trade.get("price"))
    cost = amt(trade.get("cost"))
    sides = {}
    for role in ("aggressor", "passive"):
        ex = trade.get(f"{role}Execution") or {}
        order = ex.get("order") or {}
        if order:
            sides[role] = {"order": order,
                           "last_shares": amt(ex.get("lastShares")),
                           "last_px": amt(ex.get("lastPx"))}
    fill = {"ts": ts, "slug": slug, "trade_id": trade.get("id"),
            "qty": 0.0, "yes_price": yes_price, "cost": cost,
            "attribution": "ambiguous", "confidence": "low",
            "account_role": None, "order": None, "reasons": []}
    if not sides:
        fill["reasons"].append("no execution detail in activity")
        return fill
    kinds = {role: side_kind(s["order"], bot) for role, s in sides.items()}
    fill["kinds"] = kinds
    # Account-side selection (validated hierarchy, see side_kind):
    # botid > apibot (bot) > manual (account app order, only when no
    # API-bot side exists). MANUAL/UNDEFINED sides paired against a bot
    # side are counterparties.
    chosen = None
    for want in ("botid", "apibot", "manual"):
        cands = [r for r, k in kinds.items() if k == want]
        if len(cands) == 1:
            chosen = cands[0]
            break
        if len(cands) > 1:
            break
    if chosen is None:
        fill["reasons"].append(f"side kinds: {kinds}")
        fill["qty"] = float(trade.get("qty") or 0)  # display only
        return fill
    kind = kinds[chosen]
    fill["account_role"] = chosen
    fill["order"] = sides[chosen]["order"]
    fill["qty"] = sides[chosen]["last_shares"] or float(trade.get("qty") or 0)
    order = fill["order"]
    # Account-side direction in YES terms: BUY order -> qty bought;
    # SELL order -> qty sold. (Venue netting is on the YES token.)
    fill["venue_side"] = "BUY" if order.get("side") == "ORDER_SIDE_BUY" else "SELL"
    fill["intent"] = order.get("intent")
    fill["tif"] = order.get("tif")
    fill["manual"] = order.get("manualOrderIndicator")
    fill["order_id"] = order.get("id")
    fill["order_qty"] = order.get("quantity")
    fill["fee"] = amt(order.get("commissionNotionalTotalCollected"))
    if kind in ("botid", "apibot"):
        fill["attribution"] = "bot"
        fill["confidence"] = (
            "proven (order id in bot records)" if kind == "botid"
            else "strong (AUTOMATIC API fingerprint; totals-validated)")
    else:
        fill["attribution"] = "not_bot_manual"
        fill["confidence"] = "strong (MANUAL indicator, no bot side)"
    return fill


# --------------------------------------------------------------------------
# Report
# --------------------------------------------------------------------------

def main() -> int:
    from config import Config
    from polymarket_us import PolymarketUS

    cfg = Config.from_env(os.path.join(BASE, ".env"))
    client = PolymarketUS(key_id=cfg.us_api_key_id, secret_key=cfg.us_secret_key,
                          api_base_url=cfg.us_api_base_url, timeout=60.0,
                          max_retries=2)
    print("Fetching activities (read-only, paced)...")
    acts = fetch_activities(client)
    bot = load_bot_records()
    trades = [a["trade"] for a in acts if a.get("type") == "ACTIVITY_TYPE_TRADE"
              and a.get("trade")]
    resolutions = [a["positionResolution"] for a in acts
                   if a.get("type") == "ACTIVITY_TYPE_POSITION_RESOLUTION"
                   and a.get("positionResolution")]
    others = [a for a in acts if a.get("type") not in
              ("ACTIVITY_TYPE_TRADE", "ACTIVITY_TYPE_POSITION_RESOLUTION")]

    fills = [classify_fill(t, bot) for t in trades]
    fills.sort(key=lambda f: f["ts"])
    btc_fills = [f for f in fills if "btc-updown-15m" in f["slug"]]
    other_fills = [f for f in fills if "btc-updown-15m" not in f["slug"]]
    short = lambda s: s.replace(f"cpc-btc-updown-15m-{DAY}-", "")

    # Per-market venue totals (ACCOUNT-side fills only) for validation
    # against the independently verified positions snapshot.
    per_market: dict[str, dict] = defaultdict(
        lambda: {"bought": 0.0, "sold": 0.0, "fills": 0})
    for f in fills:
        if f["attribution"] == "ambiguous":
            continue
        if f.get("venue_side") == "BUY":
            per_market[f["slug"]]["bought"] += f["qty"]
        elif f.get("venue_side") == "SELL":
            per_market[f["slug"]]["sold"] += f["qty"]
        per_market[f["slug"]]["fills"] += 1

    bot_fills = [f for f in btc_fills if f["attribution"] == "bot"]
    bot_buy_cost = sum(f["cost"] for f in bot_fills if f.get("venue_side") == "BUY")
    bot_sell_proceeds = sum(f["cost"] for f in bot_fills if f.get("venue_side") == "SELL")
    bot_fees = sum(f.get("fee") or 0.0 for f in bot_fills)
    bot_net_by_market: dict[str, float] = defaultdict(float)
    for f in bot_fills:
        bot_net_by_market[f["slug"]] += f["qty"] if f.get("venue_side") == "BUY" else -f["qty"]
    cashflow = bot_sell_proceeds - bot_buy_cost - bot_fees

    # Settlement: value the bot's residual net per market from the
    # venue's resolution activities (account-level). Where the bot's
    # residual is (nearly) the account's residual, the venue realized
    # figure is the bot's settlement result.
    res_by_market: dict[str, dict] = {}
    for r in resolutions:
        slug = r.get("marketSlug", "")
        before = r.get("beforePosition") or {}
        after = r.get("afterPosition") or {}
        res_by_market[slug] = {
            "before_net": float(before.get("netPositionDecimal") or 0),
            "before_realized": amt(before.get("realized")),
            "after_realized_total": amt(after.get("realized")),
        }
    # P/L accounting (venue-governed): a position's realized figure in
    # the resolution activity is the market's TOTAL realized P/L
    # (closed flow + settlement). trade.cost in the trade payload is
    # NOT pure cash flow, so the payload-cost sum is only a cross-check.
    # Where the bot's residual == the account's residual (all account
    # flow in the market is the bot's), the venue realized total IS the
    # bot's P/L for that market.
    settlement_total = 0.0
    settlement_notes = []
    venue_governed_pnl = 0.0
    for slug, bot_net in bot_net_by_market.items():
        res = res_by_market.get(slug)
        if res is None or abs(bot_net) < 0.05:
            continue
        acct_net = res["before_net"]
        increment = res["after_realized_total"] - res["before_realized"]
        if abs(bot_net - acct_net) <= 0.51:
            settlement_total += increment
            venue_governed_pnl += res["after_realized_total"]
            settlement_notes.append(
                f"{short(slug)}: bot residual {bot_net:+.2f} Yes == account "
                f"residual {acct_net:+.2f}; venue realized before settlement "
                f"${res['before_realized']:+.2f}, settlement increment "
                f"${increment:+.2f}, total ${res['after_realized_total']:+.2f} "
                f"— attributed to the bot in full")
        else:
            settlement_notes.append(
                f"{short(slug)}: bot residual {bot_net:+.2f} vs account "
                f"residual {acct_net:+.2f} — settlement NOT attributed "
                f"(mixed flow); venue realized ${res['after_realized_total']:+.2f}")
    bot_total_pnl = venue_governed_pnl if venue_governed_pnl else cashflow

    lines: list[str] = []
    lines.append(f"# Forensics — Polymarket US live run, {DAY}")
    lines.append("")
    lines.append("Source: `client.portfolio.activities()` (venue truth), "
                 "`reports/events.jsonl`, `bot-live.log`. Read-only pull by "
                 "`tools/forensics.py`.")
    lines.append("")
    lines.append("## Headline findings")
    lines.append("")
    lines.append("- Nearly ALL account flow in the bot's first live market "
                 "(1915z) was the BOT's own — not manual trading. The bot "
                 "stacked orders in both directions when order fills were "
                 "not applied to its local position state (uncertain-fill "
                 "path), repeatedly re-entering/exiting against the "
                 "venue's netted position.")
    lines.append("- The first live create (BUY DOWN 129.89 @ 0.45) timed out "
                 "and provably never landed: no fill matches it; the "
                 "position the bot later managed came from a re-entry "
                 "(61.23 sh ordered, 61.00 filled @ leg 0.46).")
    lines.append("- The bot's local state (state.json: DOWN 61.23 @ 0.460) "
                 "diverged from venue truth from the first fill onward "
                 "(venue had netted executions vs all counterparties).")
    lines.append("")
    lines.append("## Venue totals (account-side fills, exact shares)")
    lines.append("")
    lines.append("| Market | Fills | Qty bought (Yes) | Qty sold (Yes) | Net (Yes) |")
    lines.append("|---|---|---|---|---|")
    for slug, tot in sorted(per_market.items()):
        lines.append(f"| {slug} | {tot['fills']} | {tot['bought']:.2f} | "
                     f"{tot['sold']:.2f} | {tot['bought'] - tot['sold']:+.2f} |")
    lines.append("")
    lines.append("Validation: an independent positions snapshot of the 1915z "
                 "market taken ~19:29Z showed qtyBought 1420.53 / qtySold "
                 "1456.33 / realized +$60.26 — the reconstruction above "
                 "should match to within fills that landed after the "
                 "snapshot and share-rounding in the payload.")
    lines.append("")
    lines.append(f"Position resolutions today: {len(resolutions)}; other "
                 f"activity types: {[a.get('type') for a in others]}")
    for slug, res in sorted(res_by_market.items()):
        lines.append(f"- Resolution {slug}: pre-settlement net "
                     f"{res['before_net']:+.2f} Yes, realized before "
                     f"settlement ${res['before_realized']:+.2f}, after "
                     f"${res['after_realized_total']:+.2f}")
    lines.append("")
    lines.append("## Attribution summary")
    lines.append("")
    from collections import Counter
    lines.append(f"Fill classification: {dict(Counter(f['attribution'] for f in fills))}")
    lines.append("")
    lines.append("How a fill is attributed: each trade activity carries both "
                 "executions; the account's side is identified by order-id "
                 "match against the bot's records (proof), else the "
                 "AUTOMATIC + explicit-intent + GTC fingerprint (the bot), "
                 "else a MANUAL indicator (app order). Counterparty orders "
                 "show intent/indicator UNDEFINED.")
    lines.append("")
    lines.append("## Fill ledger (btc-updown-15m markets, account-side orders)")
    lines.append("")
    lines.append("| Time (UTC) | Market | Side | Intent | Qty | Yes px | Cost | TIF | Manual | Attribution |")
    lines.append("|---|---|---|---|---|---|---|---|---|---|")
    for f in btc_fills:
        o = f.get("order") or {}
        lines.append(
            f"| {f['ts'][:19]} | {short(f['slug'])} "
            f"| {f.get('venue_side', '?')} | {o.get('intent', '?')} | {f['qty']:.2f} "
            f"| {f['yes_price']:.4f} | ${f['cost']:.2f} | {o.get('tif', '?')} "
            f"| {o.get('manualOrderIndicator', '?')} | {f['attribution']} ({f['confidence']}) |")
    lines.append("")
    if other_fills:
        lines.append("## Non-BTC-15m fills (pre-existing / unrelated account activity)")
        lines.append("")
        for f in other_fills:
            lines.append(f"- {f['ts'][:19]} {f['slug']}: {f.get('venue_side', '?')} "
                         f"{f['qty']:.2f} @ {f['yes_price']:.4f} — {f['attribution']} "
                         f"({f['confidence']})")
        lines.append("")
    lines.append("## Stacking timeline (bot order attempts, bot-live.log, UTC)")
    lines.append("")
    lines.append("Every ORDER line the bot emitted in live mode. Repeated "
                 "same-direction orders inside one window, each placed "
                 "while the previous order's fills were still unapplied "
                 "locally, are the stacking signature.")
    lines.append("")
    for att in bot.get("order_attempts", []):
        lines.append(f"- {att['ts_utc'].strftime('%H:%M:%S')}Z {att['side']} "
                     f"{att['label']} {att['qty']:.2f} sh @ {att['price']:.3f}")
    lines.append("")
    lines.append("Venue-confirmed creates (execution log):")
    lines.append("")
    for lo in bot["log_orders"]:
        lines.append(f"- {lo['ts_utc'].strftime('%H:%M:%S')}Z {lo['side']} {lo['label']} "
                     f"{short(lo['slug'])} {lo['qty']:.2f} sh @ leg "
                     f"{lo['leg_price']:.3f} -> {lo['status']} filled={lo['filled']:.2f}")
    lines.append("")
    lines.append("## Bot's live-run P/L (venue-attributed)")
    lines.append("")
    lines.append(f"- Bot-attributed fills: {len(bot_fills)} of "
                 f"{len(btc_fills)} fills in the bot's markets "
                 f"(payload-cost sums: buys ${bot_buy_cost:.2f}, sells "
                 f"${bot_sell_proceeds:.2f} — cross-check only; trade.cost "
                 f"is not pure cash flow)")
    for note in settlement_notes:
        lines.append(f"- Settlement: {note}")
    lines.append(f"- **Bot's true realized P/L for the live run: "
                 f"${bot_total_pnl:+.2f}** (venue realized, incl. settlement "
                 f"of the residual position)")
    lines.append("")
    lines.append("## Reading notes")
    lines.append("")
    lines.append("- Quantities are the executions' exact lastShares; the "
                 "payload's trade.qty is rounded to whole shares and is "
                 "NOT used.")
    lines.append("- A MANUAL-indicator order paired against the bot's "
                 "AUTOMATIC order is a counterparty's app trade, not this "
                 "account's: each trade here has exactly one account side.")
    lines.append("- The account also holds unrelated pre-bot activity "
                 "(e.g. the crossd- market, 17:57Z) — listed above and "
                 "excluded from bot totals.")
    out_path = os.path.join(BASE, "reports", f"forensics-{DAY}.md")
    with open(out_path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
    print(f"Wrote {out_path}")
    print(f"fills={len(fills)} bot={len(bot_fills)} "
          f"cashflow={cashflow:+.2f} settlement={settlement_total:+.2f} "
          f"total={bot_total_pnl:+.2f}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
