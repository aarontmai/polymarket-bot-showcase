"""
watchdog.py — In-bot dead-man's switch (Phase 2 robustness, item 6,
2026-12-08).

WHY: launchd restarts a CRASHED bot, but a bot whose event loop is
hung, whose feeds silently froze, or whose window machinery stalled
looks alive from the outside — process running, status.json present,
nothing trading. Every historical blindness incident in this project
(feed TLS failures masked as "not published yet", the US book going
stale for whole sessions) was discovered by a human or a scheduled
watcher reading tea leaves hours later. This watchdog makes the BOT
ITSELF the first detector: it verifies the liveness signals a healthy
bot must produce, emits loud events when one stops, and escalates to a
supervisor-facing status flag when the silence outlasts a grace
period.

SIGNALS (checked every watchdog_check_seconds):
  window_open  — window_open events must keep arriving on the 15-minute
                 cadence. bot.py calls note_window_open() at every
                 window setup. Alert when the last open is older than
                 one window + boundary slack; ESCALATE when no open
                 has arrived for a full grace period (default: one
                 full window beyond the alert threshold — see config).
  spot_feed    — the spot feed's newest sample must keep advancing.
  book_feed    — the currently-priced book's newest update must keep
                 advancing (global book cache and US book poller,
                 whichever bot.py reports as fresher).
  event_loop   — a periodic self-ping: the watchdog's own sleep is
                 timed, and scheduling lag beyond the threshold means
                 the loop is blocked/frozen even if the process lives.

BEHAVIOR (blindness-ladder semantics — detection only):
  * A failing signal emits `watchdog_alert` (once per signal per
    episode) with the signal name and its measured lag.
  * A signal still failing after its grace emits `watchdog_escalated`
    and sets the supervisor-facing flag in status.json:
        status["watchdog"] = {"ok": False, "escalated": True,
                              "restart_requested": <paper only>,
                              "signals": {...}, "updated_ts": ...}
  * Recovery emits `watchdog_recovered` and clears the flag.
  * The watchdog NEVER restarts anything and never touches trading.
    What the supervisor does with `restart_requested` is the launchd
    wrapper's business (documented in ROBUSTNESS_P2_REPORT.md): in
    PAPER mode the standing blindness rules allow ONE boundary
    restart; in LIVE mode the ladder is report-only — a human (or the
    parent agent) decides. The flag is the contract; enforcement
    lives outside the process that might be hung.

Startup grace: a freshly started bot gets watchdog_startup_grace_seconds
before any signal can alert — feeds connect and the first window setup
legitimately takes tens of seconds.
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime, timezone
from typing import Callable, Optional

log = logging.getLogger("watchdog")

WINDOW_SECONDS = 900.0


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


class LivenessWatchdog:
    """Pure detection core + async runner.

    All inputs are injected callables so the logic is unit-testable
    without a Bot:
      emit_fn(event, **payload)     — reporter.emit
      set_status_fn(**fields)       — reporter.set_status
      spot_age_fn() -> float        — seconds since newest spot sample
      book_age_fn() -> float        — seconds since newest book update
      now_fn() -> float             — wall clock (time.time)
    """

    def __init__(self, *, dry_run: bool,
                 emit_fn: Callable, set_status_fn: Callable,
                 spot_age_fn: Callable[[], float],
                 book_age_fn: Callable[[], float],
                 check_seconds: float = 15.0,
                 feed_warn_seconds: float = 60.0,
                 feed_stale_seconds: float = 120.0,
                 window_alert_seconds: float = WINDOW_SECONDS + 60.0,
                 window_grace_seconds: float = WINDOW_SECONDS,
                 loop_lag_warn_seconds: float = 5.0,
                 loop_lag_stale_seconds: float = 30.0,
                 startup_grace_seconds: float = 120.0,
                 now_fn: Callable[[], float] = time.time,
                 mono_fn: Callable[[], float] = time.monotonic):
        self.dry_run = dry_run
        self._emit = emit_fn
        self._set_status = set_status_fn
        self._spot_age = spot_age_fn
        self._book_age = book_age_fn
        self.check_seconds = float(check_seconds)
        self.feed_warn = float(feed_warn_seconds)
        self.feed_stale = float(feed_stale_seconds)
        self.window_alert = float(window_alert_seconds)
        self.window_grace = float(window_grace_seconds)
        self.loop_warn = float(loop_lag_warn_seconds)
        self.loop_stale = float(loop_lag_stale_seconds)
        self.startup_grace = float(startup_grace_seconds)
        self._now = now_fn
        self._mono = mono_fn
        self._started_wall = now_fn()
        self._last_window_open_wall: Optional[float] = None
        self._last_window_slug: Optional[str] = None
        self._loop_lag: float = 0.0
        # Per-signal episode state: {"failing_since": float|None,
        # "alerted": bool, "escalated": bool}
        self._signals: dict[str, dict] = {
            name: {"failing_since": None, "alerted": False,
                   "escalated": False, "lag": 0.0, "ok": True}
            for name in ("window_open", "spot_feed", "book_feed",
                         "event_loop")}
        self._publish_status()

    # -- inputs from bot.py ---------------------------------------------------

    def note_window_open(self, slug: Optional[str] = None) -> None:
        self._last_window_open_wall = self._now()
        self._last_window_slug = slug

    def note_loop_lag(self, lag_seconds: float) -> None:
        self._loop_lag = max(0.0, float(lag_seconds))

    # -- core check (synchronous; unit-testable) --------------------------------

    def _signal_lag(self, name: str) -> float:
        """Current lag for a signal: seconds since it last advanced."""
        if name == "window_open":
            if self._last_window_open_wall is None:
                return self._now() - self._started_wall
            return self._now() - self._last_window_open_wall
        if name == "spot_feed":
            return float(self._spot_age())
        if name == "book_feed":
            return float(self._book_age())
        if name == "event_loop":
            return float(self._loop_lag)
        return 0.0

    def _thresholds(self, name: str) -> tuple[float, float]:
        """(alert_lag, escalate_after_failing_for) per signal."""
        if name == "window_open":
            return self.window_alert, self.window_grace
        if name in ("spot_feed", "book_feed"):
            # Alert when stale past the warn bound; escalate when the
            # staleness reaches the stale bound (absolute, per spec:
            # feed timestamps stale > 120 s escalates).
            return self.feed_warn, max(0.0, self.feed_stale - self.feed_warn)
        return self.loop_warn, max(0.0, self.loop_stale - self.loop_warn)

    def check_once(self) -> dict:
        """Evaluate all signals once. Emits alert/escalated/recovered
        events on transitions and republishes the status flag.
        Returns the status payload (also written via set_status_fn)."""
        now = self._now()
        in_grace = (now - self._started_wall) < self.startup_grace
        for name, st in self._signals.items():
            lag = self._signal_lag(name)
            st["lag"] = round(lag, 2)
            alert_lag, grace = self._thresholds(name)
            failing = (not in_grace) and lag > alert_lag
            if failing:
                if st["failing_since"] is None:
                    st["failing_since"] = now
                st["ok"] = False
                if not st["alerted"]:
                    st["alerted"] = True
                    log.error("WATCHDOG ALERT: signal %s lagging %.1fs "
                              "(alert threshold %.0fs)", name, lag, alert_lag)
                    self._emit("watchdog_alert", signal=name,
                               lag_seconds=round(lag, 2),
                               threshold_seconds=alert_lag,
                               mode="dry_run" if self.dry_run else "live")
                if (not st["escalated"]
                        and now - st["failing_since"] >= grace):
                    st["escalated"] = True
                    log.error("WATCHDOG ESCALATED: signal %s failing for "
                              "%.0fs (lag %.1fs)", name,
                              now - st["failing_since"], lag)
                    self._emit("watchdog_escalated", signal=name,
                               lag_seconds=round(lag, 2),
                               failing_seconds=round(
                                   now - st["failing_since"], 2),
                               mode="dry_run" if self.dry_run else "live",
                               restart_requested=bool(self.dry_run))
            else:
                if st["alerted"]:
                    log.info("WATCHDOG RECOVERED: signal %s (lag %.1fs)",
                             name, lag)
                    self._emit("watchdog_recovered", signal=name,
                               lag_seconds=round(lag, 2),
                               mode="dry_run" if self.dry_run else "live")
                st["failing_since"] = None
                st["alerted"] = False
                st["escalated"] = False
                st["ok"] = True
        return self._publish_status()

    def _publish_status(self) -> dict:
        escalated = any(st["escalated"] for st in self._signals.values())
        alerting = any(st["alerted"] for st in self._signals.values())
        payload = {
            "ok": not alerting,
            "escalated": escalated,
            # The supervisor contract: in PAPER mode a set flag asks
            # the launchd wrapper for ONE boundary restart (standing
            # blindness rules); in LIVE mode it is report-only and
            # always False here — escalation surfaces via events and
            # the external heartbeat instead.
            "restart_requested": bool(escalated and self.dry_run),
            "signals": {name: {"ok": st["ok"],
                               "lag_seconds": st["lag"],
                               "escalated": st["escalated"]}
                        for name, st in self._signals.items()},
            "last_window_open_ts": (
                _iso(self._last_window_open_wall)
                if self._last_window_open_wall else None),
            "updated_ts": _iso(self._now()),
        }
        try:
            self._set_status(watchdog=payload)
        except Exception:
            pass
        return payload

    # -- async runner ------------------------------------------------------------

    async def run(self) -> None:
        """Self-ping loop: each cycle times its own sleep (the lag IS
        the event-loop signal), then runs one check."""
        while True:
            t0 = self._mono()
            await asyncio.sleep(self.check_seconds)
            lag = max(0.0, (self._mono() - t0) - self.check_seconds)
            self.note_loop_lag(lag)
            try:
                self.check_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                log.error("Watchdog check failed: %s", exc)
