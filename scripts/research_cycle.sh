#!/bin/bash
# One headless research cycle by the quant-researcher agent.
# Run by launchd every few hours (deploy/macos/com.example.quant-researcher.plist)
# or by hand:  ./scripts/research_cycle.sh
#
# Safety: works in a SEPARATE git worktree (../polymarket-bot-research), so the
# agent's branch checkouts never touch the code the live/paper bot is running.
# Permissions come from .claude/settings.json (deny list: .env, merges, pushes
# to main, launchctl, kill, ...). The agent reads the bot's reports/ through a
# read-only symlink.
set -euo pipefail

BOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
WORK_DIR="${RESEARCH_WORKTREE:-$BOT_DIR/../polymarket-bot-research}"
LOG_DIR="${HOME}/Library/Logs/quant-researcher"
LOCK="/tmp/quant-researcher.lock"
MAX_TURNS="${RESEARCH_MAX_TURNS:-120}"
TIMEOUT_SECS="${RESEARCH_TIMEOUT_SECS:-5400}"   # 90 min hard stop

mkdir -p "$LOG_DIR"
STAMP="$(date +%Y%m%d-%H%M%S)"
LOG="$LOG_DIR/cycle-$STAMP.log"

# One cycle at a time.
if ! mkdir "$LOCK" 2>/dev/null; then
  echo "$(date) another cycle is running; skipping" >> "$LOG_DIR/skipped.log"
  exit 0
fi
trap 'rmdir "$LOCK"' EXIT

# Separate worktree, refreshed from origin/main each cycle.
cd "$BOT_DIR"
git fetch origin --quiet
if [ ! -d "$WORK_DIR/.git" ] && [ ! -f "$WORK_DIR/.git" ]; then
  git worktree add --detach "$WORK_DIR" origin/main
fi
cd "$WORK_DIR"
git checkout --quiet --detach origin/main

# Research reads the running bot's data; it never writes there.
for d in reports data; do
  [ -e "$BOT_DIR/$d" ] || continue
  [ -L "$d" ] || { rm -rf "$d"; ln -s "$BOT_DIR/$d" "$d"; }
done

PROMPT="Use the quant-researcher subagent to run exactly ONE research cycle as
defined in .claude/agents/quant-researcher.md. Today is $(date +%F). Follow
CLAUDE.md. The bot's live data is in ./reports and ./data (read-only). End with
the subagent's <=10-line summary, verdict first."

# 'timeout' is GNU coreutils; on macOS: brew install coreutils (gtimeout).
TIMEOUT_BIN="$(command -v timeout || command -v gtimeout || true)"
RUN=(claude -p "$PROMPT" --permission-mode acceptEdits --max-turns "$MAX_TURNS")
{
  echo "=== research cycle $STAMP in $WORK_DIR ==="
  if [ -n "$TIMEOUT_BIN" ]; then "$TIMEOUT_BIN" "$TIMEOUT_SECS" "${RUN[@]}"; else "${RUN[@]}"; fi
  echo "=== exit $? ==="
} >> "$LOG" 2>&1

# Keep the last summary somewhere easy to find.
tail -n 30 "$LOG" > "$LOG_DIR/latest-summary.txt"
