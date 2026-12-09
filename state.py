"""
state.py — Restart-safe accounting state for the bot.

Persisted to `reports/state.json` (atomically, on every change) and
reloaded at startup so a restart — crash, deploy, service bounce —
resumes accounting instead of resetting it:

  * cash                — dry-run simulated cash (live mode: informational
                          only; the venue balance is authoritative there)
  * cum_pnl             — cumulative realized P/L, all time
  * windows_traded/wins — all-time counters
  * day_date/day_pnl/day_windows/day_wins — the CURRENT UTC day's
                          accounting; the daily_summary / day-close
                          numbers are computed from these, so they
                          reflect the full day across restarts
  * open_position       — the open position (leg, shares, entry price,
                          entry spot, window slug, strike, window end)
                          plus its entry context for learning records,
                          or null
  * pending_learning    — closed trades in the current window whose
                          learning records await the window outcome
  * booked_windows      — LIVE ledger only: venue slug ->
                          {"pnl", "date", "source"} for every window
                          whose FINAL P/L has been booked from VENUE
                          truth (at window close from the positions
                          row, or at startup from the venue's
                          resolution activities). Live cum/day P/L and
                          the windows/wins counters are DERIVED from
                          this dict (see Bot._sync_ledger_from_booked);
                          a market is booked exactly once, so restarts
                          never double-count.
  * provisional_windows — LIVE ledger only: venue slug ->
                          {"estimate", "spot_outcome", "date"} for
                          every window that closed with a residual
                          position BEFORE the venue's official final
                          was available (H-20261123-2). The estimate is
                          the bot's spot-based provisional figure —
                          reported, flagged provisional, and NEVER in
                          booked_windows; when the venue final lands,
                          the slug moves to booked_windows with the
                          venue's figure and a settlement_corrected
                          event records the difference.
  * recovered_windows   — DRY-RUN ledger only: Gamma slug ->
                          {"pnl", "outcome", "ts"} for every window
                          the startup settlement recovery booked from
                          the published resolution after the bot missed
                          its close while down (see Bot.
                          recover_settlements). A slug listed here is
                          never re-booked, so restarts cannot
                          double-count a recovered window.
  * ledger_anchor       — LIVE ledger only: the re-anchor marker,
                          written the first time the venue-anchored
                          ledger replaces the legacy local-fill-math
                          figures: {"version", "ts", "date",
                          "markets"}. Its ABSENCE in a legacy state
                          file means the stored cum_pnl/day_pnl are
                          pre-venue-ledger numbers and must be
                          DISCARDED in live mode, never restored (they
                          were corrupted by the 2026-10-17 fill-
                          accounting failures — state printed -$1,776
                          cumulative while venue truth was ~-$21).

On startup, Bot reconciles a persisted open position: if its window is
the live one it is restored; if the window already ended while the bot
was down, the position is marked settled-unknown (an `error` event is
emitted and a learning record with unknown outcome is written) rather
than silently dropped or double-traded.
"""

from __future__ import annotations

import json
import logging
import os
import time
from dataclasses import asdict, dataclass, field
from typing import Optional

log = logging.getLogger("state")

STATE_FILENAME = "state.json"


@dataclass
class BotState:
    cash: Optional[float] = None
    cum_pnl: float = 0.0
    windows_traded: int = 0
    wins: int = 0
    day_date: str = ""
    day_pnl: float = 0.0
    day_windows: int = 0
    day_wins: int = 0
    open_position: Optional[dict] = None
    pending_learning: list = field(default_factory=list)
    # Venue-anchored ledger (live mode; see the module docstring).
    booked_windows: dict = field(default_factory=dict)
    # Live settlement provisionals awaiting the venue final
    # (H-20261123-2; see the module docstring).
    provisional_windows: dict = field(default_factory=dict)
    # Dry-run settlement recovery bookings (see the module docstring).
    recovered_windows: dict = field(default_factory=dict)
    ledger_anchor: Optional[dict] = None
    updated_ts: float = 0.0

    def save(self, path: str) -> None:
        self.updated_ts = time.time()
        tmp = path + ".tmp"
        try:
            with open(tmp, "w", encoding="utf-8") as fh:
                json.dump(asdict(self), fh, indent=2, default=str)
            os.replace(tmp, path)
        except OSError as exc:
            log.error("state: could not persist %s: %s", path, exc)

    @classmethod
    def load(cls, path: str) -> Optional["BotState"]:
        if not os.path.exists(path):
            return None
        try:
            with open(path, encoding="utf-8") as fh:
                data = json.load(fh)
        except (OSError, json.JSONDecodeError) as exc:
            log.error("state: could not read %s (%s); starting fresh", path, exc)
            return None
        known = {f for f in cls.__dataclass_fields__}
        return cls(**{k: v for k, v in data.items() if k in known})
