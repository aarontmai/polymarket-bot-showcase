import json

from tools import muse_bridge as mb


def _run(capsys, *args):
    code = mb.main(list(args))
    return code, json.loads(capsys.readouterr().out)


def test_usage(capsys):
    code, out = _run(capsys)
    assert code == 2 and "status" in out["commands"]


def test_queue_appends(tmp_path, monkeypatch, capsys):
    hyp = tmp_path / "HYPOTHESES.md"
    hyp.write_text("# registry\n\n## H-20261108-1 — x   [queued]\n")
    monkeypatch.setattr(mb, "HYP", str(hyp))
    code, out = _run(capsys, "queue", "fade", "the", "favorite")
    assert code == 0 and out["queued"]
    assert out["id"] in hyp.read_text()
    assert any(h["id"] == out["id"] for h in mb._hypotheses())


def test_status_flags_missing_bot(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(mb, "REPORTS", str(tmp_path))
    monkeypatch.setattr(mb, "_scoreboard", lambda days=7: {})
    code, out = _run(capsys, "status")
    assert code == 0 and out["bot"]["ok"] is False


def test_status_healthy(tmp_path, monkeypatch, capsys):
    (tmp_path / "status.json").write_text(json.dumps(
        {"mode": "dry_run", "feed_mode": {"spot": "ws", "book": "ws"}}))
    monkeypatch.setattr(mb, "REPORTS", str(tmp_path))
    monkeypatch.setattr(mb, "_scoreboard", lambda days=7: {})
    code, out = _run(capsys, "status")
    assert out["bot"]["ok"] is True
