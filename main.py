"""
main.py — Entry point.

Usage:
    python main.py                 # dry-run (default; DRY_RUN=true in .env)
    python main.py --env .env      # explicit env file
    python main.py --live          # attempt LIVE mode (see guards below)

LIVE-mode guards (deliberate, in order):
  1. Credentials: DRY_RUN=false requires the Polymarket US Ed25519
     keypair (POLYMARKET_US_API_KEY_ID + POLYMARKET_US_ED25519_PRIVATE_KEY).
     Missing -> refuse to start.
  2. Adapter: the Polymarket US execution adapter must be complete
     (PolymarketUSAdapter.LIVE_IMPLEMENTED). It was finished against
     docs.polymarket.us on 2026-10-17 — the flag is the tripwire if it
     is ever regressed to a stub.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys

from bot import Bot
from config import Config
from execution import PolymarketUSAdapter


def _setup_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level, logging.INFO),
        format="%(asctime)s %(levelname)-7s %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


async def _amain(cfg: Config) -> None:
    if cfg.dry_run:
        bot = Bot(cfg)
    else:
        # LIVE: wire the real Polymarket US adapter (previously the Bot
        # silently defaulted to the dry-run adapter even in live mode).
        bot = Bot(cfg, adapter=PolymarketUSAdapter(cfg))
    await bot.run()


def main() -> int:
    parser = argparse.ArgumentParser(description="Polymarket US 15m BTC Up/Down scalping bot")
    parser.add_argument("--env", default=".env", help="path to .env file")
    parser.add_argument("--live", action="store_true", help="run LIVE (overrides DRY_RUN)")
    parser.add_argument("--dry-run", action="store_true", help="force dry-run")
    args = parser.parse_args()

    cfg = Config.from_env(args.env)
    if args.live:
        cfg.dry_run = False
    if args.dry_run:
        cfg.dry_run = True
    _setup_logging(cfg.log_level)
    log = logging.getLogger("main")

    if not cfg.dry_run:
        missing = cfg.missing_live_credentials()
        if missing:
            log.error("Refusing LIVE start — missing credentials in .env: %s",
                      ", ".join(missing))
            log.error("Generate an Ed25519 keypair at polymarket.us/developer "
                      "and put it in .env (never in chat). See README.")
            return 2
        if not PolymarketUSAdapter.LIVE_IMPLEMENTED:
            log.error("Refusing LIVE start — the Polymarket US execution adapter "
                      "is incomplete (execution.py). Run with DRY_RUN=true "
                      "until it is finished against docs.polymarket.us.")
            return 3

    log.info("Mode: %s", "DRY-RUN (simulated)" if cfg.dry_run else "LIVE")
    try:
        asyncio.run(_amain(cfg))
    except KeyboardInterrupt:
        log.info("Stopped by user")
    return 0


if __name__ == "__main__":
    sys.exit(main())
