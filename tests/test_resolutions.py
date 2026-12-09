"""Resolution recorder tests (BUILD TASK C, 2026-12-08).

Gamma payloads are recorded-shape fixtures (the fields
discovery.py's fetch_outcome consumes: closed, outcomes,
outcomePrices — Gamma returns the lists JSON-string-encoded, so
the fixtures use that form) served through a fake fetcher.
No network.
"""

import asyncio
import json
import os

import pytest

from resolutions import ResolutionRecorder, parse_gamma_resolution

EPOCH = 1796769000  # 2026-12-08T22:30:00Z
SLUG = "btc-updown-15m-1796769000"
DAY = "2026-12-08"


def gamma_event(*, closed=True, prices='["1", "0"]',
                outcomes='["Up", "Down"]', closed_time="2026-12-08T22:47:11Z"):
    market = {
        "slug": SLUG,
        "closed": closed,
        "outcomes": outcomes,
        "outcomePrices": prices,
        "endDate": "2026-12-08T22:45:00Z",
    }
    if closed_time is not None:
        market["closedTime"] = closed_time
    return [{"slug": SLUG, "endDate": "2026-12-08T22:45:00Z",
             "markets": [market]}]


# ------------------------------------------------------------ parsing

def test_parse_decisive_up():
    v = parse_gamma_resolution(gamma_event())
    assert v["resolved"] is True
    assert v["outcome"] == "UP"
    assert v["closed"] is True
    assert v["outcome_prices"] == [1.0, 0.0]
    assert v["resolution_ts"] == pytest.approx(1796770031.0)


def test_parse_decisive_down():
    v = parse_gamma_resolution(gamma_event(prices='["0", "1"]'))
    assert v["resolved"] is True
    assert v["outcome"] == "DOWN"


def test_parse_unresolved_when_not_closed():
    v = parse_gamma_resolution(gamma_event(closed=False,
                                           prices='["0.5", "0.5"]'))
    assert v["resolved"] is False
    assert v["outcome"] is None


def test_parse_ambiguous_prices_not_decisive():
    # Closed but no >=0.999 winner: NOT a resolution (the
    # fetch_outcome rule — never guess).
    v = parse_gamma_resolution(gamma_event(prices='["0.99", "0.01"]'))
    assert v["resolved"] is False
    v2 = parse_gamma_resolution(gamma_event(prices='["1", "0.5"]'))
    assert v2["resolved"] is False


def test_parse_junk():
    assert parse_gamma_resolution(None) is None
    assert parse_gamma_resolution([]) is None
    assert parse_gamma_resolution([{"markets": []}]) is None
    v = parse_gamma_resolution(gamma_event(prices="not json"))
    assert v["resolved"] is False


# ------------------------------------------------------------ recorder

def _read_records(root):
    path = os.path.join(root, DAY, "resolutions.jsonl")
    if not os.path.exists(path):
        return []
    with open(path, encoding="utf-8") as fh:
        return [json.loads(line) for line in fh if line.strip()]


def test_record_window_appends_once_per_state(tmp_path):
    calls = {"n": 0}

    async def fetcher(slug):
        calls["n"] += 1
        assert slug == SLUG
        if calls["n"] < 3:
            return gamma_event(closed=False, prices='["0.5", "0.5"]')
        return gamma_event()

    async def main():
        rec = ResolutionRecorder(root=str(tmp_path), fetcher=fetcher)
        venue = "cpc-btc-updown-15m-2026-12-08-2230z"
        r1 = await rec.record_window(EPOCH, venue_slug=venue)
        r2 = await rec.record_window(EPOCH, venue_slug=venue)  # deduped
        r3 = await rec.record_window(EPOCH, venue_slug=venue)  # appended
        r4 = await rec.record_window(EPOCH, venue_slug=venue)  # deduped
        return r1, r2, r3, r4

    r1, r2, r3, r4 = asyncio.run(main())
    assert r1["resolved"] is False
    assert r2["resolved"] is False
    assert r3["resolved"] is True and r3["outcome"] == "UP"
    assert r4["resolved"] is True
    records = _read_records(str(tmp_path))
    assert len(records) == 2
    assert records[0]["resolved"] is False
    assert records[1]["resolved"] is True
    assert records[1]["outcome"] == "UP"
    assert records[1]["source"] == "gamma"
    assert records[1]["venue_slug"] == \
        "cpc-btc-updown-15m-2026-12-08-2230z"
    assert records[1]["start_epoch"] == EPOCH
    # No caller margin supplied -> null, never invented.
    assert records[1]["margin_bps"] is None
    assert records[1]["margin_source"] is None


def test_record_window_margin_must_be_sourced(tmp_path):
    async def fetcher(slug):
        return gamma_event()

    async def main():
        rec = ResolutionRecorder(root=str(tmp_path), fetcher=fetcher)
        return await rec.record_window(
            EPOCH, margin_bps=12.5, margin_source="bot_spot_snapshot")

    rec = asyncio.run(main())
    assert rec["margin_bps"] == 12.5
    assert rec["margin_source"] == "bot_spot_snapshot"
    records = _read_records(str(tmp_path))
    assert records[0]["margin_bps"] == 12.5


def test_record_window_fetch_failure_is_none(tmp_path):
    async def fetcher(slug):
        raise RuntimeError("gamma unreachable")

    async def main():
        rec = ResolutionRecorder(root=str(tmp_path), fetcher=fetcher)
        return await rec.record_window(EPOCH)

    assert asyncio.run(main()) is None
    assert _read_records(str(tmp_path)) == []


def test_record_window_dedup_survives_restart(tmp_path):
    async def fetcher(slug):
        return gamma_event()

    async def main():
        first = ResolutionRecorder(root=str(tmp_path), fetcher=fetcher)
        await first.record_window(EPOCH)
        # A new process (new recorder) must not re-append the same
        # resolved state — the day file is the memory.
        second = ResolutionRecorder(root=str(tmp_path), fetcher=fetcher)
        await second.record_window(EPOCH)

    asyncio.run(main())
    assert len(_read_records(str(tmp_path))) == 1
