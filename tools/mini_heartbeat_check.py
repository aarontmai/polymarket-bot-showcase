#!/usr/bin/env python3
"""
mini_heartbeat_check.py — EXTERNAL heartbeat for the Mac-mini bot
(Phase 2 robustness, item 7c, 2026-12-08).

Runs on the PARENT side (Muse's VM), NOT on the mini. It reads the
mini bot's reports/status.json over the existing SSH tunnel and checks
the one number that proves end-to-end life: status.json's `updated_ts`
(the bot rewrites status.json on every event and every periodic tick,
so a fresh timestamp means the process is up, its loop is turning, and
the reports directory is writable).

Exit codes (cron-friendly):
    0  OK        — mini reachable, status fresh
    1  STALE     — mini reachable, but status.json is older than
                   --max-age seconds (bot hung, supervisor dead, or
                   the mini is at a login screen with no session)
    2  UNREACHABLE — the SSH read itself failed (mini off/asleep,
                   Tailscale down, tunnel down)

Stdout carries one human/agent-readable line; on failure it says
WHICH failure, because the remedies differ (STALE -> check the bot /
login session on the mini; UNREACHABLE -> check power/Tailscale).

Usage:
    python3 tools/mini_heartbeat_check.py [--max-age 600]
        [--host 192.0.2.10] [--user mai]
        [--remote-status /Users/<user>/polymarket-bot/reports/status.json]
        [--proxy-port 3130] [--tunnel-helper ~/workspace/tools/tunnel_connect.py]
        [--key ~/.ssh/id_ed25519] [--timeout 30]

Wire it from cron every ~10 minutes and alert on non-zero exit.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import datetime, timezone


def parse_status_ts(payload: dict) -> float | None:
    """status.json -> epoch of updated_ts (None if absent/unparseable)."""
    raw = payload.get("updated_ts")
    if not isinstance(raw, str):
        return None
    try:
        dt = datetime.fromisoformat(raw.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.timestamp()


def evaluate(payload: dict | None, *, now: float, max_age: float) -> tuple[int, str]:
    """Pure verdict: (exit_code, message). payload None = read failed
    is handled by the caller (exit 2); here payload is a parsed dict."""
    ts = parse_status_ts(payload or {})
    if ts is None:
        return 1, "STALE: status.json has no parseable updated_ts"
    age = now - ts
    mode = payload.get("mode", "?")
    watchdog = payload.get("watchdog") or {}
    wd = ""
    if watchdog.get("escalated"):
        wd = " [watchdog ESCALATED: %s]" % ", ".join(
            name for name, s in (watchdog.get("signals") or {}).items()
            if s.get("escalated"))
    if age > max_age:
        return 1, (f"STALE: status.json is {age:.0f}s old "
                   f"(limit {max_age:.0f}s, mode={mode}){wd}")
    return 0, f"OK: mini bot alive (mode={mode}, status {age:.0f}s old){wd}"


def read_remote_status(args) -> dict:
    """cat the remote status.json through the tunnel proxy."""
    proxy = (f"python3 {os.path.expanduser(args.tunnel_helper)} %h %p")
    cmd = ["ssh",
           "-o", f"ProxyCommand={proxy}",
           "-o", "StrictHostKeyChecking=accept-new",
           "-o", "BatchMode=yes",
           "-o", f"ConnectTimeout={args.timeout}",
           "-i", os.path.expanduser(args.key),
           f"{args.user}@{args.host}",
           f"cat {args.remote_status}"]
    env = dict(os.environ)
    env["PROXY_PORT"] = str(args.proxy_port)
    proc = subprocess.run(cmd, capture_output=True, text=True,
                          timeout=args.timeout + 30, env=env)
    if proc.returncode != 0:
        raise RuntimeError(proc.stderr.strip()[:300] or f"ssh exit {proc.returncode}")
    return json.loads(proc.stdout)


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--max-age", type=float, default=600.0,
                    help="max status.json age in seconds (default 600)")
    ap.add_argument("--host", default="192.0.2.10")
    ap.add_argument("--user", default="mai")
    ap.add_argument("--remote-status",
                    default="/Users/<user>/polymarket-bot/reports/status.json")
    ap.add_argument("--proxy-port", type=int, default=3130)
    ap.add_argument("--tunnel-helper",
                    default="~/workspace/tools/tunnel_connect.py")
    ap.add_argument("--key", default="~/.ssh/id_ed25519")
    ap.add_argument("--timeout", type=int, default=30)
    args = ap.parse_args(argv)
    try:
        payload = read_remote_status(args)
    except Exception as exc:
        print(f"UNREACHABLE: could not read mini status.json: {exc}")
        return 2
    code, message = evaluate(payload, now=datetime.now(timezone.utc).timestamp(),
                             max_age=args.max_age)
    print(message)
    return code


if __name__ == "__main__":
    sys.exit(main())
