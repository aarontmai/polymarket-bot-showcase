# Quant research harness — setup and how it works

## Pieces
| File | Role |
|---|---|
| `CLAUDE.md` | Hard guardrails every agent session loads automatically. |
| `tests/test_guardrails.py` | Fails if anyone loosens DRY_RUN default or risk caps. |
| `tools/edge_report.py` | The scoreboard: EV after fees with CIs, held vs exited, exit attribution, calibration. |
| `prompts/01_fix_measurement_and_safety.md` | One-shot prompt that fixes paper fills, live gates, model honesty, Mac deploy. Run this FIRST. |
| `.claude/agents/quant-researcher.md` | The researcher agent: pre-register → test offline → gate → shadow PR. |
| `research/HYPOTHESES.md`, `research/JOURNAL.md` | Its memory: registry (proves nothing was cherry-picked) and journal. |
| `scripts/research_cycle.sh` | One headless cycle in a separate git worktree, with lock + timeout. |
| `deploy/macos/com.example.quant-researcher.plist` | launchd: run a cycle every 6 h. |
| `deploy/claude-settings.json` | Permission allow/deny list for the agent. |
| `tools/muse_bridge.py`, `research/MUSE.md` | Muse integration: JSON commands + Muse's instructions (Muse = manager; replaces the launchd schedule). |

## Setup on the Mac mini
```bash
git clone https://github.com/aarontmai/polymarket-bot-showcase && cd polymarket-bot
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
cp .env.example .env                      # keep DRY_RUN=true
mkdir -p .claude && cp deploy/claude-settings.json .claude/settings.json
npm i -g @anthropic-ai/claude-code && claude   # log in once interactively
brew install gh coreutils && gh auth login

# 1) Run the fix prompt (interactive is better for this one):
claude "$(cat prompts/01_fix_measurement_and_safety.md)"
#    Review + merge its PR yourself. Let the bot paper trade with realistic fills.

# 2) Then turn on the research loop:
sed "s#__REPO__#$PWD#g; s#__HOME__#$HOME#g" deploy/macos/com.example.quant-researcher.plist \
  > ~/Library/LaunchAgents/com.example.quant-researcher.plist
launchctl load ~/Library/LaunchAgents/com.example.quant-researcher.plist
```
Check results: `cat ~/Library/Logs/quant-researcher/latest-summary.txt`, or the
`research/*` PRs on GitHub.

## Your job in the loop
The agent can only propose. You merge PRs, enable shadow flags, and decide
paper → live. Before approving anything, run:
`python tools/edge_report.py --since <date> --holdout-days 7 --fill-basis realistic`
and only trust results where the holdout's lower CI is above zero.

## Cost note
Each cycle is a long agent run. Every 6 h is plenty: 15-min markets give
~96 windows/day, so new evidence accumulates slowly. Raise the interval if
cycles keep ending "insufficient data".
