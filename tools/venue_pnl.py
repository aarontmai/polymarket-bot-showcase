"""venue_pnl.py — read-only lifetime P&L pull for the operator's Polymarket US account.

Usage (from the repo root, venv python):
    .venv/bin/python tools/venue_pnl.py

Uses the bot's own SDK client + .env credentials (never printed).
Prints: balances, open positions, lifetime deposits/withdrawals by status,
pending withdrawals, realized P&L total, and top/bottom markets.
No orders, no config changes.
"""
import sys
from collections import defaultdict

sys.path.insert(0, ".")
import netutil  # noqa: F401  (sanitizes no_proxy for httpx, pins egress CA)

from config import Config
from polymarket_us import PolymarketUS

cfg = Config.from_env(".env")
missing = cfg.missing_live_credentials()
if missing:
    print("MISSING CREDENTIALS:", missing)
    sys.exit(1)

client = PolymarketUS(
    key_id=cfg.us_api_key_id,
    secret_key=cfg.us_secret_key,
    api_base_url=cfg.us_api_base_url,
    timeout=30.0,
    max_retries=2,
)

bal = client.account.balances()["balances"][0]
print(f"balance=${bal['currentBalance']:.2f} buying_power=${bal['buyingPower']:.2f} "
      f"cash=${bal['displayedCash']:.2f} withdrawable=${bal['availableToWithdraw']:.2f} "
      f"deposit_reserved=${bal['depositReservation']:.2f}")

pos = client.portfolio.positions()["positions"]
unreal = 0.0
for slug, p in pos.items():
    cost = float(p["cost"]["value"]) if p.get("cost") else 0.0
    val = float(p["cashValue"]["value"]) if p.get("cashValue") else 0.0
    unreal += val - cost
    print(f"OPEN {slug}: qty={p.get('netPosition')} cost=${cost:.2f} value=${val:.2f}")
print(f"OPEN unrealized=${unreal:.2f}")

dep = defaultdict(float)
wd = defaultdict(float)
realized = defaultdict(float)
cursor = None
while True:
    params = {"limit": 100}
    if cursor:
        params["cursor"] = cursor
    resp = client.portfolio.activities(params)
    for a in resp.get("activities", []):
        t = a.get("type")
        if t in ("ACTIVITY_TYPE_ACCOUNT_DEPOSIT", "ACTIVITY_TYPE_ACCOUNT_ADVANCED_DEPOSIT"):
            for tx in (a.get("accountBalanceChange") or {}).get("transactions", []):
                dep[tx.get("status")] += float((tx.get("amount") or {}).get("value", 0) or 0)
        elif t == "ACTIVITY_TYPE_ACCOUNT_WITHDRAWAL":
            for tx in (a.get("accountBalanceChange") or {}).get("transactions", []):
                wd[tx.get("status")] += float((tx.get("amount") or {}).get("value", 0) or 0)
        elif t == "ACTIVITY_TYPE_TRADE":
            tr = a.get("trade") or {}
            rp = tr.get("realizedPnl") or {}
            realized[tr.get("marketSlug", "?")] += float(rp.get("value", 0) or 0)
        elif t == "ACTIVITY_TYPE_POSITION_RESOLUTION":
            # Settlement wins/losses (e.g. Texas vs Missouri +$3,662.24) land here,
            # NOT in trade realizedPnl — count the increment to avoid double-counting
            # partial closes already realized in trades.
            pr = a.get("positionResolution") or {}
            b = float(((pr.get("beforePosition") or {}).get("realized") or {}).get("value", 0) or 0)
            af = float(((pr.get("afterPosition") or {}).get("realized") or {}).get("value", 0) or 0)
            realized[pr.get("marketSlug", "?")] += (af - b)
    cursor = resp.get("nextCursor")
    if resp.get("eof") or not cursor:
        break

in_total = dep["ACCOUNT_BALANCE_CHANGE_STATUS_COMPLETED"] + dep["ACCOUNT_BALANCE_CHANGE_STATUS_PENDING"]
out_total = sum(wd.values())
# Balance basis must use buying power (excludes in-flight withdrawals) to avoid
# double-counting pending withdrawals that currentBalance still includes.
bp = bal["buyingPower"]
lifetime = bp + out_total - in_total
print(f"deposits completed=${dep['ACCOUNT_BALANCE_CHANGE_STATUS_COMPLETED']:.2f} "
      f"pending=${dep['ACCOUNT_BALANCE_CHANGE_STATUS_PENDING']:.2f} "
      f"rejected=${dep['ACCOUNT_BALANCE_CHANGE_STATUS_REJECTED']:.2f}")
print(f"withdrawals completed=${wd['ACCOUNT_BALANCE_CHANGE_STATUS_COMPLETED']:.2f} "
      f"pending=${wd['ACCOUNT_BALANCE_CHANGE_STATUS_PENDING']:.2f}")
venue_realized = sum(realized.values())
print(f"LIFETIME realized P&L (venue basis, trades+resolutions) = ${venue_realized:.2f} "
      f"(mark-to-market ${venue_realized + unreal:.2f})")
print(f"balance-basis estimate = ${lifetime:.2f} "
      f"(net of fees, but UNDERSTATES while positions are open: buying power "
      f"excludes margin held on open positions)")
top = sorted(realized.items(), key=lambda kv: -kv[1])[:3]
bot = sorted(realized.items(), key=lambda kv: kv[1])[:3]
print("TOP:", [(k, round(v, 2)) for k, v in top])
print("BOTTOM:", [(k, round(v, 2)) for k, v in bot])
