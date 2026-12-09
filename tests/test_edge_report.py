import json

from tools import edge_report as er


def _rec(slug, leg, ts, price, shares, fair, outcome, rule, exit_price, realized):
    payout = 1.0 if leg == outcome else 0.0
    return {
        "record": "trade_postmortem", "window_slug": slug, "leg": leg,
        "entry": {"ts": ts, "price": price, "shares": shares,
                  "fair_value": fair, "tau_seconds": 500},
        "exit": {"exit_rule": rule, "price": exit_price,
                 "realized_pnl_usdc": realized},
        "counterfactuals": {"window_outcome": outcome,
                            "pnl_if_held_to_settlement_usdc":
                                round(shares * (payout - price), 4)},
    }


def test_report_basics(tmp_path, capsys):
    p = tmp_path / "learning.jsonl"
    recs = [
        _rec("btc-updown-15m-1792000000", "UP", 1, 0.70, 100, 0.80, "UP",
             "settlement", None, 30.0),
        _rec("btc-updown-15m-1792000900", "UP", 2, 0.72, 100, 0.78, "DOWN",
             "stop_loss", 0.60, -12.0),
        # duplicate key -> last wins
        _rec("btc-updown-15m-1792000900", "UP", 2, 0.72, 100, 0.78, "DOWN",
             "stop_loss", 0.62, -10.0),
        # penny fill excluded by default
        _rec("btc-updown-15m-1792001800", "DOWN", 3, 0.04, 800, 0.76, "DOWN",
             "settlement", None, 768.0),
    ]
    p.write_text("\n".join(json.dumps(r) for r in recs) + "\n")
    assert er.main(["--path", str(p), "--json"]) == 0
    out = json.loads(capsys.readouterr().out)["all"]
    assert out["n"] == 2
    # held: +30 and -72, minus entry fees
    fee1 = 0.0695 * 0.70 * 0.30 * 100
    fee2 = 0.0695 * 0.72 * 0.28 * 100
    assert abs(out["held_net"]["total"] - round(30 - 72 - fee1 - fee2, 2)) < 0.02
    stop = out["exit_attribution"]["stop_loss"]
    assert stop["n"] == 1 and stop["delta_vs_held"] > 0  # stop saved money vs holding


def test_missing_file(tmp_path):
    assert er.main(["--path", str(tmp_path / "nope.jsonl")]) == 2
