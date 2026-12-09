"""learning.py -- postmortem finalization, extracted from bot.py in the Release 1 monolith split.

LearningFinalizer owns the learning-record lifecycle: finalizing postmortems at window close and resolving the pending-learning backlog once the venue publishes its outcome (Fix 3's venue-truth machinery). Method bodies are verbatim from Bot. State lives on the host Bot (see components.py); Bot keeps same-named delegating methods."""

from __future__ import annotations


import logging
import time
from typing import Optional

from components import HostComponent

log = logging.getLogger("bot")

class LearningFinalizer(HostComponent):
    def _finalize_learning(self, trade: dict, outcome: Optional[str],
                           outcome_source: str = "venue") -> dict:
        """Attach window-close counterfactuals to a closed trade:
          * pnl_if_held_to_settlement — entry held to the binary payout
          * pnl_if_first_exit_signal  — exit at the model's FIRST exit
            signal price instead of when the exit actually executed
          * fair_on_right_side        — calibration flag: whether the
            model's fair value for the leg was on the correct side of
            0.5 given the realized outcome
        Entry slippage was recorded at entry (entry.slippage_vs_ask)."""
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
            "window_slug": trade.get("window_slug"),
            "leg": leg,
            "entry": entry,
            "exit": trade.get("exit"),
            # Provenance of the outcome label (fixpack, Fix 3):
            # "venue" (the published resolution — the only label a
            # live record may carry by default), "simulated"
            # (dry-run settlement), "spot_provisional" (legacy
            # fallback, LEARNING_VENUE_OUTCOME_ONLY=false), or
            # "unresolved" (venue never published; outcome None).
            "outcome_source": outcome_source,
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

    async def _resolve_pending_learning(self) -> None:
        """Finalize deferred live post-mortems whose venue outcome
        has since been published (fixpack, Fix 3). Called at every
        window setup and once at startup. A trade whose window the
        venue still has not decisively resolved stays pending —
        explicitly, in persisted state — rather than being labeled
        from the bot's spot reading. After 7 days a still-unresolved
        trade is written out with outcome None /
        outcome_source="unresolved" (an honest unknown, never a
        guess) so the pending set cannot grow without bound."""
        if self.cfg.dry_run or not self.cfg.learning_venue_outcome_only:
            return
        if not self._pending_learning:
            return
        resolver = getattr(self.discovery, "fetch_outcome", None)
        if resolver is None:
            return
        current_slug = self.window.slug if self.window is not None \
            else None
        now = time.time()
        remaining: list[dict] = []
        settled = 0
        for trade in self._pending_learning:
            slug = trade.get("window_slug")
            if not slug or slug == current_slug:
                remaining.append(trade)
                continue
            epoch = self._gamma_epoch(slug)
            outcome: Optional[str] = None
            if epoch is not None:
                try:
                    outcome = await resolver(int(epoch))
                except Exception as exc:
                    log.error("Pending-learning outcome lookup "
                              "failed for %s: %s", slug, exc)
            if outcome is not None:
                rec = self._finalize_learning(
                    trade, outcome, outcome_source="venue")
                self.reporter.learning(rec)
                self.reporter.emit("learning_outcome_resolved",
                                   slug=slug, outcome=outcome)
                settled += 1
                continue
            stamp = (trade.get("exit") or {}).get("ts") \
                or (trade.get("entry") or {}).get("ts") or 0.0
            if stamp and now - float(stamp) > 7 * 86400:
                rec = self._finalize_learning(
                    trade, None, outcome_source="unresolved")
                self.reporter.learning(rec)
                self.reporter.emit("learning_outcome_unresolved",
                                   slug=slug)
                log.error("Learning: post-mortem for %s written "
                          "UNRESOLVED after 7 days — the venue "
                          "never published a decisive outcome; "
                          "labeled unknown, never spot-judged", slug)
                settled += 1
                continue
            remaining.append(trade)
        if settled:
            self._pending_learning = remaining
            self._save_state()
