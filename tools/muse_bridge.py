#!/usr/bin/env python3
"""muse_bridge.py — the one command surface Muse (the operator's agent) uses to run the
quant research loop. Every subcommand prints JSON so Muse can parse it.

  python tools/muse_bridge.py status            # bot health + scoreboard + research state
  python tools/muse_bridge.py run-cycle         # start one research cycle (background)
  python tools/muse_bridge.py queue "idea text" # add an idea for the researcher
  python tools/muse_bridge.py approvals         # open research PRs waiting on the operator
  python tools/muse_bridge.py last-cycle        # summary of the most recent cycle

Read-only except `queue` (appends to research/HYPOTHESES.md) and `run-cycle`
(launches scripts/research_cycle.sh). It can never merge, go live, or change
config — those stay with the operator (see research/MUSE.md).
"""
from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import sys
import time
from datetime import datetime, timedelta, timezone

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPORTS = os.path.join(ROOT, "reports")
HYP = os.path.join(ROOT, "research", "HYPOTHESES.md")
JOURNAL = os.path.join(ROOT, "research", "JOURNAL.md")
LOG_DIR = os.path.expanduser("~/Library/Logs/quant-researcher")
LOCK = "/tmp/quant-researcher.lock"
STALE_STATUS_SECONDS = 120


def out(obj, code=0):
    print(json.dumps(obj, indent=2, default=str))
    return code


def _bot_health():
    path = os.path.join(REPORTS, "status.json")
    try:
        with open(path, encoding="utf-8") as fh:
            st = json.load(fh)
        age = time.time() - os.path.getmtime(path)
    except (OSError, json.JSONDecodeError) as exc:
        return {"ok": False, "problem": f"status.json unreadable: {exc}"}
    problems = []
    if age > STALE_STATUS_SECONDS:
        problems.append(f"status.json not updated for {int(age)}s (bot down?)")
    feeds = st.get("feed_mode") or {}
    for k, v in feeds.items():
        if v in ("down", None):
            problems.append(f"{k} feed down")
    if st.get("entries_halted"):
        problems.append("entries halted (fuse)")
    return {
        "ok": not problems,
        "problems": problems,
        "mode": st.get("mode"),
        "book_source": st.get("book_source"),
        "status_age_seconds": int(age),
        "open_position": st.get("open_position"),
    }


def _scoreboard(days=7):
    since = (datetime.now(timezone.utc) - timedelta(days=days)).strftime("%Y-%m-%d")
    cmd = [sys.executable, os.path.join(ROOT, "tools", "edge_report.py"),
           "--path", os.path.join(REPORTS, "learning.jsonl"),
           "--since", since, "--json"]
    try:
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=120, cwd=ROOT)
        data = json.loads(res.stdout)["all"]
    except Exception as exc:  # noqa: BLE001 — report, don't crash Muse
        return {"error": f"edge_report failed: {exc}"}
    keep = ("n", "realized_net", "held_net", "exit_attribution", "calibration")
    return {"since": since, **{k: data.get(k) for k in keep}}


def _hypotheses():
    try:
        text = open(HYP, encoding="utf-8").read()
    except OSError:
        return []
    return [{"id": m.group(1), "name": m.group(2).strip(), "status": m.group(3)}
            for m in re.finditer(r"^## (H-\d{8}-\d+) — (.+?)\s+\[([\w-]+)\]\s*$",
                                 text, re.M)]


def _latest_journal_entry():
    try:
        text = open(JOURNAL, encoding="utf-8").read()
    except OSError:
        return None
    parts = re.split(r"\n(?=## )", text)
    return parts[-1].strip() if len(parts) > 1 else None


def cmd_status(_args):
    return out({
        "bot": _bot_health(),
        "scoreboard_7d": _scoreboard(),
        "hypotheses": _hypotheses(),
        "latest_journal": _latest_journal_entry(),
        "cycle_running": os.path.isdir(LOCK),
    })


def cmd_run_cycle(_args):
    if os.path.isdir(LOCK):
        return out({"started": False, "reason": "a cycle is already running"})
    health = _bot_health()
    script = os.path.join(ROOT, "scripts", "research_cycle.sh")
    os.makedirs(LOG_DIR, exist_ok=True)
    with open(os.path.join(LOG_DIR, "muse-launch.log"), "a") as log:
        proc = subprocess.Popen(["/bin/bash", script], cwd=ROOT, stdout=log,
                                stderr=subprocess.STDOUT, start_new_session=True)
    return out({"started": True, "pid": proc.pid,
                "note": "takes up to 90 min; check `last-cycle` afterwards",
                "bot_health_at_start": health})


def cmd_queue(args):
    idea = " ".join(args).strip()
    if not idea:
        return out({"queued": False, "reason": "empty idea"}, 1)
    ids = [h["id"] for h in _hypotheses()]
    today = datetime.now().strftime("%Y%m%d")
    n = 1 + sum(1 for i in ids if i.startswith(f"H-{today}-"))
    hid = f"H-{today}-{n}"
    block = (f"\n## {hid} — {idea[:60]}   [queued]\n"
             f"Source: suggested via Muse on {datetime.now():%Y-%m-%d %H:%M}.\n"
             f"Idea: {idea}\n"
             f"Mechanism / change / metric / split / k / kill: to be filled by the "
             f"researcher at registration.\n")
    with open(HYP, "a", encoding="utf-8") as fh:
        fh.write(block)
    return out({"queued": True, "id": hid})


def cmd_approvals(_args):
    if not shutil.which("gh"):
        return out({"error": "gh CLI not installed"}, 1)
    res = subprocess.run(
        ["gh", "pr", "list", "--state", "open", "--json",
         "number,title,headRefName,url,createdAt"],
        capture_output=True, text=True, cwd=ROOT, timeout=60)
    try:
        prs = json.loads(res.stdout or "[]")
    except json.JSONDecodeError:
        return out({"error": res.stderr.strip() or "gh returned no JSON"}, 1)
    prs = [p for p in prs
           if p["headRefName"].startswith(("research/", "fix/"))]
    return out({"waiting_on_operator": prs})


def cmd_last_cycle(_args):
    path = os.path.join(LOG_DIR, "latest-summary.txt")
    try:
        txt = open(path, encoding="utf-8").read()
        age = time.time() - os.path.getmtime(path)
    except OSError:
        return out({"summary": None, "note": "no cycle has finished yet"})
    return out({"summary": txt, "finished_minutes_ago": int(age // 60)})


COMMANDS = {
    "status": cmd_status, "run-cycle": cmd_run_cycle, "queue": cmd_queue,
    "approvals": cmd_approvals, "last-cycle": cmd_last_cycle,
}


def main(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    if not argv or argv[0] not in COMMANDS:
        return out({"error": "usage", "commands": list(COMMANDS)}, 2)
    return COMMANDS[argv[0]](argv[1:])


if __name__ == "__main__":
    sys.exit(main())
