#!/bin/bash
# Supervisor entry point for the Polymarket bot on the operator's Mac mini
# (invoked by the launchd agent com.example.polymarket-bot).
# Aligns startup to the next 15-minute window boundary, then execs the bot.
# The bot's mode (paper/live) comes from .env (DRY_RUN) — this script never changes it.
cd "$(dirname "$0")" || exit 1
S=$(date +%s)
W=$(( (900 - (S % 900)) % 900 ))
echo "$(date '+%F %T') supervisor: waiting ${W}s for next window boundary" >> bot-service.log
sleep "$W"
exec .venv/bin/python main.py >> bot-dryrun.log 2>&1
