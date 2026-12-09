"""
resolutions.py — Venue-final resolution recording (BUILD TASK C,
2026-12-08; NOT yet wired into bot.py — see
RECORDER_BUILD_REPORT.md for the assembly hook points).

WHY: the 2026-12-08 label-hygiene audit found that 6.83% of the
bot's historical training labels disagreed with the venue's
published resolutions, because postmortem outcomes were judged by
the bot's OWN final spot print vs its strike snapshot instead of
the venue's resolution. The audit's standing instruction: all
future fits consume venue-final labels only. This module makes
that true BY CONSTRUCTION: at every window close the bot records
the Gamma-published resolution into `data/YYYY-MM-DD/
resolutions.jsonl`, next to the other recorder streams, so any
research loader can join venue-final labels from the recorder
itself instead of re-fetching Gamma after the fact.

SOURCE: the Gamma API the bot already uses for discovery
(discovery.py MarketDiscovery.fetch_outcome reads the same
payload). The decisiveness rule here is IDENTICAL to
fetch_outcome's: the market is closed AND outcomePrices holds
exactly one winner (>= 0.999) with every other price <= 0.001.
Anything else is recorded as resolved=false — the record is the
audit trail of the check, never a guess.

RECORD (one JSON line per state change per window):
  {ts, kind: "resolution", slug, venue_slug, start_epoch,
   resolved, outcome ("UP"|"DOWN"|null), resolution_ts,
   outcome_prices, closed, source: "gamma",
   margin_bps, margin_source}

  * resolution_ts — the Gamma market's closedTime when published
    (fallbacks: the event's endDate, then null). This is when the
    VENUE says it resolved, not when we happened to look.
  * margin_bps / margin_source — Gamma does not publish the
    settlement margin (the Chainlink TWAP vs strike distance), so
    margin_bps is null unless the CALLER supplies one (e.g. the
    bot's own final-spot-vs-strike distance at roll time), in
    which case margin_source must say where it came from
    ("bot_spot_snapshot" etc.). An unsourced margin is never
    written.

DURABILITY: resolutions are one small record per window — the
append is a single write + flush + fsync (plus a directory fsync
when the file is created), done off the event loop via
asyncio.to_thread. Repeats of the same state for the same slug
are deduplicated (the file is scanned once per process; state
lives in memory after that), so a caller may poll on its own
cadence without spamming the file: only the unresolved->resolved
transition (or the first sighting) appends.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from datetime import datetime, timezone
from typing import Awaitable, Callable, Optional

log = logging.getLogger("resolutions")

GAMMA_HOST = "https://gamma-api.polymarket.com"
WINDOW_SECONDS = 900


def _utc_day(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).strftime("%Y-%m-%d")


def _fsync_dir(path: str) -> None:
    try:
        fd = os.open(path, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError:
        pass


def _as_list(value) -> list:
    """Gamma sometimes returns JSON-encoded strings, sometimes real
    lists (same helper shape as discovery.py)."""
    if value is None:
        return []
    if isinstance(value, list):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
        except (TypeError, ValueError):
            return []
        return parsed if isinstance(parsed, list) else []
    return []


def _parse_iso(value) -> Optional[float]:
    if not value or not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(
            value.replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def parse_gamma_resolution(events, *, slug: Optional[str] = None) -> Optional[dict]:
    """A Gamma /events response (parsed JSON) -> a resolution
    verdict dict, or None when the payload has no event/market to
    judge at all. Pure function; mirrors discovery.fetch_outcome's
    decisiveness rule exactly.

    Returns {slug, resolved, outcome, resolution_ts,
    outcome_prices, closed}."""
    if not events or not isinstance(events, list):
        return None
    event = events[0]
    if not isinstance(event, dict):
        return None
    markets = event.get("markets") or []
    if not markets:
        return None
    market = markets[0]
    if not isinstance(market, dict):
        return None
    out_slug = slug or event.get("slug") or market.get("slug")
    closed = bool(market.get("closed"))
    outcomes = [str(o).lower() for o in _as_list(market.get("outcomes"))]
    raw_prices = _as_list(market.get("outcomePrices"))
    prices: list = []
    try:
        prices = [float(p) for p in raw_prices]
    except (TypeError, ValueError):
        prices = []
    resolution_ts = (_parse_iso(market.get("closedTime"))
                     or _parse_iso(event.get("endDate"))
                     or _parse_iso(market.get("endDate")))
    resolved = False
    outcome: Optional[str] = None
    if closed and len(outcomes) >= 2 and len(prices) == len(outcomes):
        winners = [i for i, p in enumerate(prices) if p >= 0.999]
        if len(winners) == 1 and all(
                p <= 0.001 for i, p in enumerate(prices)
                if i != winners[0]):
            name = outcomes[winners[0]]
            if name in ("up", "down"):
                resolved = True
                outcome = name.upper()
    return {
        "slug": out_slug,
        "resolved": resolved,
        "outcome": outcome,
        "resolution_ts": resolution_ts,
        "outcome_prices": prices,
        "closed": closed,
    }


async def _default_fetcher(slug: str) -> Optional[list]:
    """GET Gamma /events?slug=... — the same call discovery.py
    makes, with the same TLS handling (netutil pins the egress CA).
    Lazy imports keep unit tests hermetic."""
    import httpx

    import netutil

    async with httpx.AsyncClient(
            timeout=10.0, verify=netutil.httpx_verify()) as client:
        resp = await client.get(f"{GAMMA_HOST}/events",
                                params={"slug": slug})
        resp.raise_for_status()
        return resp.json()


class ResolutionRecorder:
    """Fetches and durably records venue-final resolutions.

    Host contract (bot.py at assembly time): construct alongside
    the Recorder in Bot.__init__; call
    `await resolutions.record_window(start_epoch, venue_slug=...)`
    from Bot._roll_window for the closing window, and retry on the
    caller's cadence until it returns resolved=True (Gamma
    publication lag is normal — the bot's settlement-recovery path
    already retries fetch_outcome the same way at startup).
    """

    def __init__(self, root: str = "data",
                 fetcher: Optional[Callable[[str], Awaitable]] = None):
        self.root = root
        self._fetcher = fetcher or _default_fetcher
        # slug -> last recorded resolved flag, per day-file. Loaded
        # lazily from disk on first touch of each day so restarts
        # do not re-append states a previous process recorded.
        self._seen: dict[str, dict[str, bool]] = {}

    # ------------------------------------------------------------ paths
    def _path_for(self, start_epoch: float) -> str:
        return os.path.join(self.root, _utc_day(start_epoch),
                            "resolutions.jsonl")

    def _load_seen(self, day: str, path: str) -> dict:
        seen = self._seen.get(day)
        if seen is not None:
            return seen
        seen = {}
        try:
            with open(path, "r", encoding="utf-8") as fh:
                for line in fh:
                    try:
                        rec = json.loads(line)
                    except ValueError:
                        continue  # torn tail line — skippable by design
                    if rec.get("slug"):
                        seen[rec["slug"]] = bool(rec.get("resolved"))
        except OSError:
            pass
        self._seen[day] = seen
        return seen

    # ------------------------------------------------------------ appends
    @staticmethod
    def _append_sync(path: str, record: dict) -> None:
        day_dir = os.path.dirname(path)
        os.makedirs(day_dir, exist_ok=True)
        created = not os.path.exists(path)
        line = json.dumps(record, separators=(",", ":"),
                          sort_keys=True, default=str) + "\n"
        with open(path, "a", encoding="utf-8") as fh:
            fh.write(line)
            fh.flush()
            os.fsync(fh.fileno())
        if created:
            _fsync_dir(day_dir)

    # ------------------------------------------------------------ API
    async def record_window(self, start_epoch: float, *,
                            venue_slug: Optional[str] = None,
                            margin_bps: Optional[float] = None,
                            margin_source: Optional[str] = None,
                            force: bool = False) -> Optional[dict]:
        """Fetch the Gamma resolution for the window starting at
        `start_epoch` and append it to that UTC day's
        resolutions.jsonl when it is new information (first
        sighting, or the unresolved->resolved transition).

        Returns the record dict (appended or not), or None when
        Gamma could not be read / returned nothing judgeable —
        the caller retries later; nothing is guessed."""
        slug = f"btc-updown-15m-{int(start_epoch)}"
        try:
            events = await self._fetcher(slug)
        except Exception as exc:
            log.warning("Resolution fetch failed for %s: %s", slug, exc)
            return None
        verdict = parse_gamma_resolution(events, slug=slug)
        if verdict is None:
            return None
        record = {
            "ts": time.time(),
            "kind": "resolution",
            "slug": slug,
            "venue_slug": venue_slug,
            "start_epoch": int(start_epoch),
            "resolved": verdict["resolved"],
            "outcome": verdict["outcome"],
            "resolution_ts": verdict["resolution_ts"],
            "outcome_prices": verdict["outcome_prices"],
            "closed": verdict["closed"],
            "source": "gamma",
            "margin_bps": (float(margin_bps)
                           if margin_bps is not None else None),
            "margin_source": margin_source if margin_bps is not None
            else None,
        }
        path = self._path_for(start_epoch)
        day = _utc_day(start_epoch)
        seen = self._load_seen(day, path)
        prior = seen.get(slug)
        is_new = prior is None or (verdict["resolved"] and not prior)
        if is_new or force:
            await asyncio.to_thread(self._append_sync, path, record)
            seen[slug] = verdict["resolved"]
        return record
