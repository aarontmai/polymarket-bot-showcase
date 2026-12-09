# RELEASE 1 ASSEMBLY REPORT — 2026-12-08

Tree: `~/polymarket-bot-release1` (mini). **Built and tested only —
NOT deployed, the live bot was never restarted, and the live tree
was never written to** (verified at the end: live `bot.py` md5
`df15c3cb…` still equals the merged-P2 tree it was deployed from).

Final suite: **429 passed, 0 failed** — the expected count at every
stage (assembly 429 → wiring 429 → split 429 → final 429).
py_compile clean on every touched file.

---

## Step 1 — Assembly

Base: fresh copy of the live tree (Phase 1 + C1 + Phase 2, 397
tests), excluding `data/`, `__pycache__`, `backup-*`, `*.log`,
`*.tgz`, `.venv`, `.pytest_cache` (runtime state under `reports/`
and `.env` copied as in the other worktrees).

Applied, byte-identical to their sources (md5-verified):

- From `~/polymarket-bot-fixpack` (412 passed): `bot.py`,
  `config.py`, `execution.py`, `tests/test_fixpack.py`,
  `tests/test_sign_convention_fixes.py`.
- From `~/polymarket-bot-recorder` (414 passed): `tape.py`,
  `resolutions.py`, `tests/test_tape.py`,
  `tests/test_resolutions.py`.

Pre-wiring suite: **429 passed** (412 + 17, as predicted).

### Wiring (tape + resolutions into the assembled bot.py)

The recorder report's line numbers were live-tree numbers; the
fixpack's bot.py is 574 lines longer, so every anchor was found by
name. No semantic conflict between the fixpack's bot.py changes and
any hook point. Hooks, all defensive (a tape/resolutions failure
can never raise into trading):

| Hook | Placement in assembled bot.py |
|---|---|
| Construction | `Bot.__init__`, immediately after the `Recorder` construction: `self.tape = TapeRecorder(cfg, root=cfg.recorder_dir, enabled=cfg.recorder_enabled)`, `self.resolutions = ResolutionRecorder(root=cfg.recorder_dir)` |
| Tape start | `Bot.run`, beside `self.recorder.start()`: the tape's `run()` appended to `self._tasks` |
| `set_market` | End of `Bot._setup_window` (after `_resolve_pending_learning`, before `_save_state`): `self.tape.set_market(self._current_venue_slug())` in a try/except that logs and continues |
| `record_window` | `Bot._roll_window` captures the closing window's start epoch, venue slug, and spot-vs-strike margin (bps, `margin_source="bot_spot_snapshot"`) at its top, then spawns the retry driver below |
| Tape stop | `Bot.run`'s `finally`, next to `self.recorder.stop()`: `await self.tape.stop()` in a try/except |

Two integration decisions worth naming:

1. **Resolution retries.** At roll time Gamma has not resolved
   yet, so a single `record_window` call would only ever record
   `resolved:false` and the venue-final record — the point of the
   module — would never land. The recorder report flagged this and
   suggested piggybacking on `_venue_outcome` /
   `_correct_provisional_finals`. Instead, a small new Bot method,
   `_record_resolution_retries`, drives `record_window` from a
   background task on a widening cadence (0s, 45s, 75s, 180s,
   300s, 600s, 900s — ~35 min) until it returns `resolved=True`.
   The recorder dedups by state, so retries append only the
   unresolved→resolved transition. The task rides `self._tasks`
   (cancelled at shutdown with everything else) and never raises.
   This keeps the fixpack's own resolution consumers untouched.
2. **`set_market` slug source** is `_current_venue_slug()` exactly
   as the recorder report specified. It returns None in dry-run,
   where `set_market` no-ops — the tape's purpose is the live
   account's markets; in paper mode the tape task still runs but
   idles unsubscribed (and its no-credential connection failures
   are caught and backed off inside tape.py, verified in the
   boot check below).

Post-wiring suite: **429 passed**.

---

## Step 2 — Monolith split (zero behavior change)

### Design

Each extracted unit is a class in its own module whose single
explicit dependency is the host `Bot` instance, supplied at
construction (`components.HostComponent`). Method bodies were
moved **verbatim**; inside them, attribute reads/writes that are
not the component's own delegate to the host, so each component
is a stateless behavior unit and **Bot remains the single owner
of all state** (the components hold no state of their own to
diverge). Bot keeps a same-named delegating method for every
extracted method — identical name, signature, and call semantics
— so every existing call site, cross-component call, and test is
untouched. Import direction is one-way: `bot.py` imports the
components; no component imports `bot.py` (the host is referenced
structurally). The only cross-component import is
`budget → reconcile` (see the one adapted line below).

### Split map

`bot.py`: **5076 → 2908 lines** (−2168, −43%). 45 methods, one
class, and one module function extracted:

- **budget.py** (372 lines) — `BudgetCounter`, 10 methods:
  `_budget_path` (property), `_venue_slug_start_ts`
  (staticmethod), `_budget_anchor_window_start`,
  `_load_budget_state`, `_save_budget_state`, `_budget_cumulative`,
  `_publish_budget_status`, `_budget_on_booking`,
  `_budget_stopped`, `_check_budget_drift`. The
  accounting-definition comment block moved with it.
- **reconcile.py** (1479 lines) — `Reconciler`, 25 methods:
  `_book_window`, `reconcile_ledger`, `_book_window_close`,
  `_venue_outcome`, `_correct_provisional_finals`,
  `reconcile_persisted_position`, `_gamma_epoch` (staticmethod),
  `_scan_report_streams`, `_traded_venue_slugs`, `_bot_order_ids`,
  `_attribute_market`, `_quarantine_path` (property),
  `_quarantine_activity`, `_quarantined_total_since`,
  `_fetch_order_detail`, `_finals_attribution`,
  `recover_settlements`, `_discard_remnants`,
  `_book_recovered_window`, `_fetch_venue_position`,
  `_adopt_venue_position`, `_reconcile_loop`, `_reconcile_once`,
  `_self_audit_loop`, `_run_self_audit`. The order-ID
  attribution comment block moved with it.
- **exits.py** (434 lines) — `ExitManager`, 8 methods:
  `_venue_correct_cancel`, `_cancel_and_verify`,
  `_emit_exit_unconfirmed`, `_note_exit_progress`,
  `_apply_exit_ladder`, `_freeze_unverifiable_order`,
  `_ttl_cancel`, `_gateway_confirm_cancel`; plus the
  `_OpenOrderState` class and the `_classify_exit_reason`
  function at module level. **bot.py re-exports both names**, so
  `from bot import Bot, _OpenOrderState, _classify_exit_reason`
  (used by several tests) works unchanged.
- **learning.py** (128 lines) — `LearningFinalizer`:
  `_finalize_learning`, `_resolve_pending_learning`.
- **components.py** (39 lines) — the shared `HostComponent` base.

### Deviations from the suggested seams (with reasons)

- `_book_window` went to **reconcile.py**, not budget.py: its
  only callers are reconcile paths (`reconcile_ledger`,
  `_book_window_close`, `_correct_provisional_finals`). The
  budget counter hooks booking via `_budget_on_booking`
  (budget.py), reached through the host exactly as before.
- `_sync_ledger_from_booked` **stayed in Bot**: it is called from
  `_restore_state`, `run()`, and both the budget and reconcile
  components — orchestrator glue, not one seam's property.
- `_check_budget_drift` went to **budget.py** although it sits
  near the reconcile loop in the file: it is the budget
  counter's own drift check; `_reconcile_loop` (reconcile.py)
  reaches it through the host delegate, as before.
- `_ttl_cancel` went to **exits.py**: it cancels entry orders,
  but it is the cancel-verification machinery's sibling (built
  on `_cancel_and_verify`); the exits seam is cancel/exit
  execution, as its module docstring states.
- `_record_resolution_retries` (new in Step 1) **stayed in Bot**:
  it is orchestration glue for resolutions.py, not learning
  logic.

### The one non-verbatim line

`_venue_slug_start_ts` (budget.py) contained
`Bot._gamma_epoch(slug)`. `_gamma_epoch` now lives in
reconcile.py and no component may import bot.py, so the line
reads `Reconciler._gamma_epoch(slug)` (budget.py imports
Reconciler). Same pure staticmethod, same result — verified by
the audit below and the suite. This is the **only** adapted line
in the split.

### Test adjustments in the split

**None.** Every test file in this tree is byte-identical to its
source (md5-verified): the fixpack's one adjusted test
(`test_sign_convention_fixes.py`, adjusted by the fixpack for
Fix 3, not by this assembly) and all other test files are
unmodified copies. No test imports a component module directly;
all reach the extracted code through Bot's delegates and bot.py's
re-exports, as designed.

### Verification

- **Verbatim audit** (AST, against the pre-split wired bot.py):
  all 45 extracted method bodies byte-identical to the
  originals, the single documented adaptation excepted;
  `_OpenOrderState` and `_classify_exit_reason` byte-identical;
  all 45 delegates present on Bot (including the 2 properties
  and 2 staticmethods, delegating with matching signatures);
  wiring and component construction present. AUDIT PASS.
- **Smoke import**: `import bot, budget, reconcile, exits,
  learning, components, tape, resolutions` clean; re-exports
  resolve (`bot._OpenOrderState.__module__ == "exits"`).
- **Dry-run boot check**: a Bot built on a dry-run Config with a
  stub adapter and temp state/recorder dirs booted `run()` with
  discovery/feeds stubbed to idle, ran 2.5 s, and was cancelled:
  construction of all four components + tape + resolutions
  verified, delegates resolve (`_budget_cumulative()` callable),
  the `finally` path completed, and the tape-stop hook executed
  (`tape._stopped is True`). The tape's no-credential connection
  failures were logged and backed off inside tape.py without
  disturbing the bot — the fail-safe design working as intended.
- **Full suite after the split: 429 passed** (and again on the
  final tree after cache cleanup: 429 passed).

---

## Deploy file list vs the live tree

Modified:
- `bot.py` (fixpack + wiring + split: 4430 → 2908 lines)
- `config.py` (fixpack)
- `execution.py` (fixpack)
- `tests/test_sign_convention_fixes.py` (fixpack's adjustment)

New:
- `budget.py`, `reconcile.py`, `exits.py`, `learning.py`,
  `components.py` (split)
- `tape.py`, `resolutions.py` (recorder build)
- `tests/test_fixpack.py`, `tests/test_tape.py`,
  `tests/test_resolutions.py`

No `.env` changes. First-start effects are the fixpack's (see
`~/polymarket-bot-fixpack/FIXPACK_REPORT.md` deploy notes: the
budget load filter drops the 2200z phantom booking, −71.97 to
the ledger and the budget tally) plus two observational ones:
the tape begins recording market-wide prints for each live
window, and `data/<day>/resolutions.jsonl` begins accruing
venue-final resolution records. Neither touches trading paths.
