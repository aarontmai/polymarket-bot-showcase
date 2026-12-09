#!/usr/bin/env python3
"""
replay.py — Deterministic event-time replay of a recorded day
(Prompt 01, Phase 0.2).

Reads a recorder day directory (data/YYYY-MM-DD/: window, spot and
us_book streams), replays it through the REAL Strategy (strategy.py)
and the Phase 1 fill simulator (fillsim.py), and writes
learning.jsonl-shaped trade_postmortem records to a SEPARATE output
file — never reports/learning.jsonl. The same Strategy/GreedScaler
code path as live decides every trade; only the feeds and the clock
are scripted.

Determinism: every timestamp comes from the recording (no wall clock
anywhere in the decision path — the spot feed's vol estimator runs on
an event-time clock here), iteration order is fully sorted, and the
output is serialized with sorted keys. Replaying the same fixture
twice yields byte-identical output (tested).

Fill models:
  --fill-model realistic (default): fillsim.simulate_fill with the
      configured delay / queue fraction / US_FEE_COEFFICIENT.
  --fill-model legacy: the pre-Phase-1 semantics — walk the book as
      it stood at signal time (OrderBook.walk, the old code path),
      no delay, no queue rule, FEE_TAKER_COEFF fees.
Records are stamped with the corresponding fill_basis so
tools/edge_report.py --fill-basis can compare the eras on the same
recorded day.

Simplifications vs the live bot (documented, conservative-leaning):
  * Evaluation happens on each recorded US book snapshot (the live
    bot evaluates on a 0.25 s timer against the same snapshots).
  * No gateway/bot-layer gates (anti-churn, entry discipline, Phase 2
    book gates) — replay measures strategy + fills; the gates are
    unit-tested separately. The fill simulator's own stale/missing
    rules still apply in realistic mode.
  * A signal's resting window is bounded by ORDER_TTL_SECONDS + delay,
    mirroring the live TTL-cancel flow.

Usage:
  python replay.py --data data/2026-11-09 --out reports/replay-2026-11-09-realistic.jsonl
  python replay.py --data data/2026-11-09 --fill-model legacy --out reports/replay-2026-11-09-legacy.jsonl
"""

from __future__ import annotations

import argparse
import gzip
import json
import math
import os
import re
import statistics
import sys
import zlib
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from book import OrderBook
from bot import _classify_exit_reason
from config import Config
from discovery import MarketWindow
from feed import SpotFeed
from fillsim import BookSeries, simulate_fill
from greed import GreedScaler
from strategy import Strategy


def _read_records(path: str) -> list:
    """Read one recording file (plain .jsonl or .jsonl.gz) tolerantly.

    Recordings outlive hard kills, so the tail is not trusted: a torn
    final line (plain) or a truncated final gzip member (legacy
    files written by the pre-2026-11-17 recorder, which never
    flushed) stops the read at the last complete record instead of
    failing the whole stream. Every complete record before the
    damage is returned."""
    out = []
    opener = gzip.open if path.endswith(".gz") else open
    try:
        fh = opener(path, "rt", encoding="utf-8", errors="replace")
    except OSError:
        return out
    try:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                out.append(json.loads(line))
            except json.JSONDecodeError:
                continue  # torn tail line — skip, keep the rest
    except (EOFError, OSError, zlib.error):
        pass  # truncated/corrupt gzip tail — keep what was read
    finally:
        try:
            fh.close()
        except Exception:
            pass
    return out


def _load(path: str) -> list:
    if not os.path.exists(path):
        return []
    return _read_records(path)


_SEGMENT_RE = re.compile(r"^([a-z_]+)-(\d{6})\.jsonl(\.gz)?$")


def _load_stream(data_dir: str, kind: str) -> list:
    """Load one recorder stream from a day directory, in BOTH
    formats: the legacy single file `{kind}.jsonl.gz` (pre-rework)
    and the current segments `{kind}-{seq:06d}.jsonl[.gz]`. When a
    segment exists as both .jsonl and .jsonl.gz (a compression in
    flight when the reader ran), the .gz — written atomically — is
    authoritative and the plain copy is skipped."""
    records = []
    legacy = os.path.join(data_dir, f"{kind}.jsonl.gz")
    if os.path.exists(legacy):
        records.extend(_read_records(legacy))
    try:
        names = os.listdir(data_dir)
    except OSError:
        return records
    segments: dict[int, str] = {}
    for name in names:
        m = _SEGMENT_RE.match(name)
        if not m or m.group(1) != kind:
            continue
        seq = int(m.group(2))
        if m.group(3):  # .gz wins over a same-seq plain file
            segments[seq] = name
        else:
            segments.setdefault(seq, name)
    for seq in sorted(segments):
        records.extend(_read_records(os.path.join(data_dir,
                                                  segments[seq])))
    return records


def _levels_dict(levels) -> dict:
    return {float(l["price"]): float(l["size"]) for l in levels or []}


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


class _ReplaySpotFeed(SpotFeed):
    """SpotFeed whose vol estimator reads an event-time clock instead
    of the wall clock (feed.SpotFeed.sigma_per_second uses time.time()
    for its trailing-window cutoff; everything else in the class is
    already sample-timestamp driven and therefore deterministic)."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.now_ts = 0.0

    def sigma_per_second(self) -> float:
        if len(self._samples) < 20:
            return self.fallback_sigma
        cutoff = self.now_ts - self.vol_window_seconds
        pts = [(t, p) for (t, p) in self._samples if t >= cutoff]
        if len(pts) < 20:
            pts = list(self._samples)[-600:]
        rs: list[float] = []
        for (t1, p1), (t2, p2) in zip(pts, pts[1:]):
            dt = t2 - t1
            if 0.05 <= dt <= 5.0 and p1 > 0 and p2 > 0:
                rs.append(math.log(p2 / p1) / math.sqrt(dt))
        if len(rs) < 10:
            return self.fallback_sigma
        sd = statistics.pstdev(rs)
        return sd if sd > 0 else self.fallback_sigma


class Replay:
    def __init__(self, cfg: Config, fill_model: str):
        self.cfg = cfg
        self.fill_model = fill_model
        self.scaler = GreedScaler(cfg)
        self.strategy = Strategy(cfg, self.scaler)
        self.feed = _ReplaySpotFeed(
            source=cfg.spot_feed,
            vol_window_seconds=cfg.vol_window_seconds,
            fallback_sigma_per_sec=cfg.fallback_sigma_per_sec)
        self.cash = cfg.dry_run_starting_balance_usdc
        self.window: MarketWindow | None = None
        self.books: dict[str, OrderBook] = {}
        self.series: dict[str, BookSeries] = {}
        self.spot: float | None = None
        self.records: list[dict] = []
        self._open_trade: dict | None = None
        self._pending: list[dict] = []
        self._first_exit_signal: dict | None = None

    # ------------------------------------------------------------ fills
    def _fill(self, signal, now_ts: float):
        """Match one signal. Returns (filled, vwap, fee)."""
        token = signal.token_id
        if self.fill_model == "legacy":
            snap = self.series[token].at_or_before(now_ts) \
                if token in self.series else None
            if snap is None:
                return 0.0, 0.0, 0.0
            book = OrderBook(token)
            book.bids = dict(snap.bids)
            book.asks = dict(snap.asks)
            filled, vwap, _ = book.walk(
                signal.kind, signal.limit_price, signal.shares)
            fee = (self.cfg.fee_taker_coeff * vwap * (1.0 - vwap) * filled
                   if filled > 0 else 0.0)
            return filled, vwap, fee
        delay = self.cfg.paper_fill_delay_ms / 1000.0
        outcome = simulate_fill(
            self.series.get(token), side=signal.kind,
            limit_price=signal.limit_price, shares=signal.shares,
            signal_ts=now_ts, delay_seconds=delay,
            stale_seconds=self.cfg.us_book_stale_seconds,
            queue_fraction=self.cfg.paper_queue_fraction,
            fee_coeff=self.cfg.us_fee_coefficient,
            until_ts=min(now_ts + delay + self.cfg.order_ttl_seconds,
                         self.window.window_end_ts if self.window else now_ts))
        return outcome.filled_shares, outcome.vwap, outcome.fee

    # ------------------------------------------------------------ trades
    def _note_entry_fill(self, sig, filled, vwap, fee, now_ts):
        self.cash -= filled * vwap + fee
        self.strategy.apply_buy_fill(sig.token_id, sig.label, filled,
                                     vwap, self.spot or 0.0, now_ts)
        if (self._open_trade is not None
                and self._open_trade.get("window_slug") == self.window.slug):
            entry = self._open_trade["entry"]
            total = entry["shares"] + filled
            entry["price"] = (entry["price"] * entry["shares"]
                              + vwap * filled) / total
            entry["shares"] = total
            return
        g = sig.greed
        self._open_trade = {
            "window_slug": self.window.slug,
            "leg": sig.label,
            "entry": {
                "ts": now_ts,
                "price": vwap,
                "shares": filled,
                "ask_at_signal": sig.ask_price,
                "slippage_vs_ask": (
                    round(vwap - sig.ask_price, 4)
                    if sig.ask_price is not None else None),
                "limit_price": sig.limit_price,
                "fair_value": sig.fair,
                "fair_value_raw": sig.fair_raw,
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
                "spot": self.spot,
                "strike": self.window.strike,
                "fill_basis": self.fill_model,
                "tau_seconds": self.window.seconds_remaining(now_ts),
                "reason": sig.reason,
                "rr_override": sig.rr_override,
                "cost_breakdown": sig.cost_breakdown,
                "execution_style": sig.execution_style,
                "depth_cap": sig.depth_cap,
            },
        }
        self._first_exit_signal = None

    def _note_sell_fill(self, sig, filled, vwap, fee, now_ts):
        self.cash += filled * vwap - fee
        closed = self.strategy.apply_sell_fill(filled)
        if closed and self._open_trade is not None:
            trade = dict(self._open_trade)
            entry = trade.get("entry") or {}
            entry_price = entry.get("price") or 0.0
            entry_shares = entry.get("shares") or 0.0
            trade["exit"] = {
                "ts": now_ts,
                "reason": _classify_exit_reason(sig.reason),
                "reason_detail": sig.reason,
                "price": vwap,
                "fill_basis": self.fill_model,
                "realized_pnl_usdc": round(
                    entry_shares * (vwap - entry_price), 4),
                "return_at_exit": sig.exit_return,
                "remaining_edge_cents": sig.exit_remaining_edge_cents,
                "exit_rule": sig.exit_rule,
                "exit_is_capture": sig.exit_is_capture,
                "fair_at_exit": sig.fair,
                "persistence_seconds": sig.exit_persistence_seconds,
                "threshold_used": sig.exit_threshold,
                "bid_at_exit": sig.exit_bid_price,
                "entry_price": entry_price,
            }
            trade["first_exit_signal"] = self._first_exit_signal
            self._pending.append(trade)
            self._open_trade = None
            self._first_exit_signal = None

    def _handle_signal(self, sig, now_ts):
        if sig.kind == "SELL" and self.strategy.position is not None \
                and self._first_exit_signal is None:
            self._first_exit_signal = {
                "ts": now_ts, "reason": _classify_exit_reason(sig.reason),
                "reason_detail": sig.reason, "price": sig.limit_price,
                "exit_rule": sig.exit_rule,
            }
        filled, vwap, fee = self._fill(sig, now_ts)
        if filled <= 0:
            return
        if sig.kind == "BUY":
            self._note_entry_fill(sig, filled, vwap, fee, now_ts)
        else:
            self._note_sell_fill(sig, filled, vwap, fee, now_ts)

    # ------------------------------------------------------------ windows
    def _set_window(self, rec):
        self.window = MarketWindow(
            slug=rec["slug"], title=rec.get("title") or "",
            condition_id="",
            up_token_id=rec["up_token"], down_token_id=rec["down_token"],
            window_start=datetime.fromtimestamp(
                rec["window_start_ts"], timezone.utc),
            window_end=datetime.fromtimestamp(
                rec["window_end_ts"], timezone.utc),
            tick_size=rec.get("tick_size") or 0.001,
            min_order_size=rec.get("min_order_size") or 5.0,
            neg_risk=False,
            strike=rec.get("strike"),
            strike_source=rec.get("strike_source") or "none")

    def _roll_window(self):
        win = self.window
        if win is None:
            return
        outcome = None
        if self.spot is not None and win.strike is not None:
            outcome = "UP" if self.spot >= win.strike else "DOWN"
        pos = self.strategy.position
        if pos is not None and self._open_trade is not None:
            won = (outcome is not None and pos.label == outcome)
            self.cash += pos.shares * 1.0 if won else 0.0
            settle_pnl = pos.shares * ((1.0 if won else 0.0)
                                       - pos.entry_price)
            trade = dict(self._open_trade)
            trade["exit"] = {
                "ts": win.window_end_ts, "reason": "settlement",
                "exit_rule": "settlement",
                "price": 1.0 if won else 0.0,
                "fill_basis": self.fill_model,
                "realized_pnl_usdc": round(settle_pnl, 4),
            }
            trade["first_exit_signal"] = self._first_exit_signal
            self._pending.append(trade)
            self._open_trade = None
            self._first_exit_signal = None
            self.strategy.position = None
        for trade in self._pending:
            if trade.get("window_slug") == win.slug:
                self.records.append(self._finalize(trade, outcome,
                                                   win.window_end_ts))
        self._pending = [t for t in self._pending
                         if t.get("window_slug") != win.slug]
        self.window = None

    @staticmethod
    def _finalize(trade, outcome, end_ts):
        # Mirror of bot.Bot._finalize_learning (same counterfactuals).
        entry = trade.get("entry") or {}
        shares = entry.get("shares") or 0.0
        entry_price = entry.get("price") or 0.0
        leg = trade.get("leg")
        held_pnl = None
        if outcome is not None:
            payout = 1.0 if leg == outcome else 0.0
            held_pnl = round(shares * (payout - entry_price), 4)
        first_exit = trade.get("first_exit_signal")
        first_exit_pnl = None
        if first_exit is not None:
            first_exit_pnl = round(
                shares * ((first_exit.get("price") or 0.0) - entry_price), 4)
        fair = entry.get("fair_value")
        fair_right = None
        if outcome is not None and fair is not None:
            fair_right = (fair >= 0.5) == (leg == outcome)
        return {
            "ts": _iso(end_ts), "epoch": end_ts,
            "record": "trade_postmortem",
            "window_slug": trade.get("window_slug"),
            "leg": leg,
            "entry": entry,
            "exit": trade.get("exit"),
            "counterfactuals": {
                "window_outcome": outcome,
                "pnl_if_held_to_settlement_usdc": held_pnl,
                "pnl_if_first_exit_signal_usdc": first_exit_pnl,
                "first_exit_signal": first_exit,
                "entry_slippage_vs_ask": entry.get("slippage_vs_ask"),
                "fair_value_at_entry": fair,
                "fair_value_raw_at_entry": entry.get("fair_value_raw"),
                "fair_on_right_side": fair_right,
            },
        }

    # ------------------------------------------------------------ main loop
    def run(self, data_dir: str) -> list:
        windows = _load_stream(data_dir, "window")
        spots = _load_stream(data_dir, "spot")
        books = _load_stream(data_dir, "us_book")
        # Pre-build the FULL snapshot series per token: the fill
        # simulator matches at signal+delay, which is only possible
        # because the day is a recording (the strategy itself never
        # sees anything but the current book — no lookahead leaks
        # into decisions, only into fill matching, exactly as a live
        # order meets the book that exists when it arrives).
        tokens = set()
        for rec in windows:
            tokens.add(rec["up_token"])
            tokens.add(rec["down_token"])
        for rec in books:
            for leg_key, token in (("up", rec.get("up_token")),
                                   ("down", rec.get("down_token"))):
                if token is None:
                    continue
                levels = rec.get(leg_key) or {}
                series = self.series.get(token)
                if series is None:
                    series = self.series[token] = BookSeries()
                series.add(rec["ts"], _levels_dict(levels.get("bids")),
                           _levels_dict(levels.get("asks")))
        events = []
        for rec in windows:
            events.append((rec["window_start_ts"], 0, "window", rec))
        for rec in spots:
            events.append((rec["ts"], 1, "spot", rec))
        for rec in books:
            events.append((rec["ts"], 2, "book", rec))
        events.sort(key=lambda e: (e[0], e[1]))
        for ts, _ord, kind, rec in events:
            if kind == "window":
                if self.window is not None:
                    self._roll_window()
                self._set_window(rec)
            elif kind == "spot":
                self.feed.now_ts = ts
                self.feed._add(ts, float(rec["price"]))
                self.spot = float(rec["price"])
            else:
                if self.window is None:
                    continue
                if rec.get("slug") not in (None, self.window.slug):
                    continue
                for leg_key, token in (("up", self.window.up_token_id),
                                       ("down", self.window.down_token_id)):
                    levels = rec.get(leg_key) or {}
                    book = self.books.get(token)
                    if book is None:
                        book = self.books[token] = OrderBook(token)
                    book.apply_snapshot(levels.get("bids") or [],
                                        levels.get("asks") or [])
                    book.last_update_ts = ts
                if self.spot is None or ts >= self.window.window_end_ts:
                    continue
                self.feed.now_ts = ts
                sigma = self.feed.sigma_per_second()
                self.scaler.observe_vol(sigma)
                signal = self.strategy.evaluate(
                    now_ts=ts, window=self.window,
                    up_book=self.books.get(self.window.up_token_id),
                    down_book=self.books.get(self.window.down_token_id),
                    spot=self.spot, sigma_per_sec=sigma,
                    momentum_z=self.feed.momentum_z(
                        self.cfg.momentum_lookback_seconds),
                    balance_usdc=max(0.0, self.cash))
                if signal is not None:
                    self._handle_signal(signal, ts)
        if self.window is not None:
            self._roll_window()
        return self.records


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--data", required=True,
                    help="recorder day directory (data/YYYY-MM-DD)")
    ap.add_argument("--out", required=True, help="output .jsonl path")
    ap.add_argument("--fill-model", choices=("realistic", "legacy"),
                    default="realistic")
    a = ap.parse_args(argv)
    cfg = Config()
    cfg.paper_fill_model = a.fill_model
    replay = Replay(cfg, a.fill_model)
    records = replay.run(a.data)
    with open(a.out, "w", encoding="utf-8") as fh:
        for rec in records:
            fh.write(json.dumps(rec, sort_keys=True, default=str) + "\n")
    print(f"replay: {len(records)} post-mortem(s), fill_model={a.fill_model}, "
          f"final simulated cash ${replay.cash:.2f} -> {a.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
