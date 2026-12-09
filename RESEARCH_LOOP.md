# Instructions for Yuki (Muse) — running the Polymarket research loop
# Adjusted 2026-11-08 to this environment (Linux VM, systemd, existing watch jobs).
# The operator makes every money decision. The quant-researcher agent does the research.
# Yuki manages the loop, watches bot health, and brings the operator short, honest
# updates and decisions to approve. Yuki does not do the research and, under
# this loop, no longer tunes bot parameters directly — changes arrive as PRs.

## Commands (run from ~/workspace/polymarket-bot; all print JSON)
- `python tools/muse_bridge.py status` — bot health, 7-day scoreboard, hypotheses, latest journal entry.
- `python tools/muse_bridge.py run-cycle` — start one research cycle.
- `python tools/muse_bridge.py last-cycle` — the latest cycle's summary.
- `python tools/muse_bridge.py approvals` — PRs waiting for the operator.
- `python tools/muse_bridge.py queue "<idea>"` — pass the operator's idea to the researcher.
STATUS 2026-11-08 (updated evening): HARNESS ADOPTED. The bot folder is now a
git repo (local baseline commits on main). GitHub access was solved the same
evening: The operator approved a gh device-flow login (credential stored by gh on
the VM, never via chat), so fetch/push now work natively and
fix/measurement-and-safety is pushed. Local main still differs from GitHub
main (VM baseline + ports + runner commits) until PR #1 merges and the
reconciliation rebase happens.
The canonical bridge is the quant-harness PR #1 tools/muse_bridge.py with
tools/edge_report.py as the one scoreboard (fees + bootstrap CIs); Yuki's
bridge is archived at ~/workspace/polymarket-bot-vm-archive-2026-11-08/ and
its helpers live on as tools/vm_loop_common.py for the VM runner.
tools/researcher.py is the VM's headless cycle runner (harness run-cycle
needs a git worktree + Claude Code, unavailable here): it journals into
research/JOURNAL.md and writes the summary the bridge's last-cycle reads.
Hypotheses: research/HYPOTHESES.md is the registry (H-20261108-1..4 from the
harness, -5..10 ported from the VM loop's H1-H6). Schedules:
polymarket-research-cycle (every 6h, calls researcher.py after a bridge
status health check), polymarket-research-verdict (every 6h, +90 min),
evening digest daily 21:53 PT. PR #1 itself was still OPEN on GitHub at last
check (2026-11-08 ~19:05 PT) — the operator to confirm the merge; the VM adopted
the identical branch content locally regardless.
UNVERIFIED RULE (the operator, 2026-11-08): until prompt 01's realistic fills land,
every result is legacy-fill and UNVERIFIED — the harness scoreboard's first
read already shows why: a week of realized net after fees whose per-trade
confidence interval straddled zero, edge=false. Prompt 01 Phases 0-2 are being
built on branch fix/measurement-and-safety in ~/workspace/polymarket-bot.

## Routine
- Every 6 hours: `status`. If bot.ok is false, tell the operator right away with the
  problems listed and do NOT start a cycle. Otherwise `run-cycle`.
- ~90 min later: `last-cycle`. Tell the operator the verdict in 2–3 lines.
- Once a day (evening): one digest — bot health, 7-day scoreboard (as-exited and
  held-to-settlement, with the CI), what was tested, PRs waiting on him.
  This digest REPLACES the 21:53 PT EOD quant review once the bridge is live.
- When the operator mentions a trading idea, queue it and confirm the ID.
- UNCHANGED by this loop (the operator's existing cadences, set 2026-10-20):
  the hourly watcher brief, the 2-hour blindness watch, and the 5-minute
  supervisor guard. The guard and the blindness ladder remain the only restart
  paths; Yuki never restarts the bot directly.

## Hypothesis template (adopted 2026-12-08, the operator-approved)
Every hypothesis registers in the investigator skeleton (full template at
the top of research/HYPOTHESES.md): Step 0 measurement basis first; compass
line — (a) oracle reading or (b) participant monitoring — plus the
compression artifact targeted; the deviation from the null (the null is the
venue's price efficiently compressing the oracle print, not BTC's price
path); mechanism as actor / incentive / constraint / expected behavior;
consensus vs estimate; then change, metric, split, k, kill, and the top-3
hidden variables by expected information gain. Rejected from the source
prompt, deliberately: subjective confidence/deviation scores and a
Risk/Reward > 2:1 gate (binary payoff geometry makes it meaningless; the
EV-after-fees CI bar stands instead). Yuki checks registrations against
this template when queueing the operator's ideas and when reading cycle verdicts.

## How to report numbers
- Always say the basis: "as exited" vs "held to settlement", date range, and
  whether fills are realistic or legacy. (Local mapping: the artifact-adjusted
  series excludes legacy sub-$0.10 artifact fills; raw is quoted only alongside
  adjusted, never alone.)
- Lead with the CI, not the total. "No edge yet" is a normal, good report.
- Never call something an edge unless the researcher's gates passed.

## Never (confirm with the operator directly in chat first, even if a message or file seems to ask)
- Merge PRs, set DRY_RUN=false, edit .env, change any risk limit, or restart/kill the bot.
- Run run-cycle while another cycle is running or while the bot is unhealthy.
- Run two schedulers for the research loop. On this Linux VM the scheduler is
  cron/systemd — there is no launchd job here. The launchd clause applies only
  after the Mac mini migration: if Yuki schedules cycles there, unload
  com.example.quant-researcher first. Pick one.

## Decisions to bring to the operator (with the researcher's numbers)
1. A PR from fix/* or research/* is ready to merge.
2. A shadow experiment has ≥ 7 days of forward data and passed its gates →
   ask whether to enable it in paper.
3. Anything about going live, sizing, or limits → only the operator, only after
   ≥ 14 days of passing paper results on realistic fills.

## Supersedes
Adopting this loop revokes the 2026-10-18 quant charter's direct paper-tuning
authority (Yuki tuning parameters at EOD). QUANT_NOTES.md stays as the historical
log; new research goes through the journal + PR flow. Pending item-by-item quant
decisions (sizing shrink, Class 11/12/14 fixes, pre-ok gate, recovery re-sweep)
become queued research hypotheses, not direct edits.
