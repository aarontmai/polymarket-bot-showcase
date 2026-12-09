# LaunchDaemon migration — PREPARED, NOT APPLIED (Phase 2 item 7, 2026-12-08)

## Why

The bot runs as a **LaunchAgent** in mai's GUI session
(`gui/501/com.example.polymarket-bot`, `~/Library/LaunchAgents/`). If mai
logs out, or the mini reboots and sits at the login screen, no session
exists and the bot does not run. Verified live 2026-12-08 via
`launchctl print gui/501/com.example.polymarket-bot` (state: running,
caffeinate wrapper, KeepAlive).

## The FileVault fact that shapes everything

`fdesetup status` → **FileVault is On**, and
`sysadminctl -autologin status` → *"Automatic login is disabled because
FileVault is enabled."* Consequences:

- **Auto-login is unavailable** unless the operator disables FileVault
  (a security trade-off that is his call alone; NOT recommended just
  for this).
- **No supervisor of any kind survives an unattended reboot**: the
  disk stays locked until a human types the password at the pre-boot
  FileVault screen. What a LaunchDaemon buys is everything *after*
  that unlock: the bot starts with the system, no interactive login
  needed, and keeps running across logouts.

## Route A (recommended): system LaunchDaemon running as mai

Prepared plist: `deploy/macos/com.example.polymarket-bot.daemon.plist`
(same label, same caffeinate + `run_bot_mac.sh` entry point,
`UserName=mai`, system domain).

What was checked and does NOT break:

- **.env keys** — `/Users/<user>/polymarket-bot/.env` is `0600 <user>:staff`.
  The daemon runs *as mai*, so it reads its own file exactly as today.
  (Running as root would also read it, but root-written reports/state
  would become root-owned and break mai's SSH maintenance — hence
  `UserName=mai`.)
- **Python/uv paths** — no uv at runtime: `run_bot_mac.sh` execs
  `.venv/bin/python`, a symlink into
  `/Users/<user>/.local/share/uv/python/cpython-3.12-.../bin/python3.12`,
  all under mai's home and executed as mai. Identical to today.
- **File ownership** — unchanged (uid 501 writes everything).
- **Tailscale** — the tailnet runs as a system network extension
  (`io.tailscale.ipn.macsys`), independent of any login session, so
  SSH/tunnel reachability is the same or better pre-login.
- **caffeinate** — kept as the wrapper; harmless in the system domain
  and still asserts against idle/system sleep on AC power.

What changes / residual risks:

- Daemons start before the network is fully up on some boots. The
  bot's feeds already retry with backoff and the runner aligns to the
  next 15-min boundary, so a slow network costs at most one window.
- No GUI session means no keychain prompts — the bot uses none (keys
  are in `.env`).
- The FileVault pre-boot password is still required after a power
  loss/reboot (see above). Nothing in software removes that.

### Migration checklist (the operator runs the sudo steps; ~5 minutes)

1. Pick a moment BETWEEN windows (the runner aligns starts to :00/:15/
   :30/:45 anyway; a mid-window stop forfeits that window's trading —
   the bot reconciles on restart).
2. Stop the agent and make sure it stays stopped:
   `launchctl bootout gui/501/com.example.polymarket-bot`
   then move the agent plist aside so a later login cannot resurrect
   a second supervisor:
   `mv ~/Library/LaunchAgents/com.example.polymarket-bot.plist ~/polymarket-bot/backup-launchagent-plist/`
3. Install the daemon (sudo, the operator's password):
   `sudo cp ~/polymarket-bot/deploy/macos/com.example.polymarket-bot.daemon.plist /Library/LaunchDaemons/com.example.polymarket-bot.plist`
   `sudo chown root:wheel /Library/LaunchDaemons/com.example.polymarket-bot.plist`
   `sudo launchctl bootstrap system /Library/LaunchDaemons/com.example.polymarket-bot.plist`
4. Verify exactly ONE supervisor and ONE bot process:
   `launchctl print system/com.example.polymarket-bot | head -20`
   `pgrep -fl "main.py"` (one line), and status.json `updated_ts`
   advancing with `mode` unchanged (the migration never touches .env).
5. Rollback if anything looks wrong:
   `sudo launchctl bootout system/com.example.polymarket-bot`,
   restore the agent plist to `~/Library/LaunchAgents/`,
   `launchctl bootstrap gui/501 ~/Library/LaunchAgents/com.example.polymarket-bot.plist`.

## Route B: auto-login (documented, NOT recommended)

What the operator would have to do: open System Settings → General → Login
Items is *not* the place; auto-login lives in System Settings → Users
& Groups → "Automatically log in as" — but on this machine that menu
is disabled because FileVault is on, so the real sequence is: System
Settings → Privacy & Security → FileVault → Turn Off (enter password,
wait for decryption), then enable auto-login for mai. That removes
disk encryption at rest from a machine holding live trading keys, in
exchange for surviving unattended reboots. Route A plus typing the
FileVault password after the rare reboot is the better trade; Route B
is recorded here only so the option is explicit.

## Route C (complementary, built): external heartbeat

`tools/mini_heartbeat_check.py` (this worktree) runs on the parent VM,
reads the mini's `reports/status.json` over the existing SSH tunnel,
and exits 0 (fresh) / 1 (stale > 10 min) / 2 (unreachable) — so a dead
session, a hung bot, or a dark mini each surface as a distinct signal
on a cron the parent controls, regardless of which supervisor route is
chosen. The parent wires the cron; this phase ships the checker.
