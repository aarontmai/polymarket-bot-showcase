"""C1 stale-quote module tests (Study 20261208-c1-shadow build).

The module is duck-typed against the Bot, so these tests drive it
with a fake host: recorded-move spot fixtures, a fake book, and a
fake gateway — plus the REAL ExecutionGateway for the aggregate-cap
accounting tests (a C1 fill must consume regular headroom and vice
versa, through the same note_fill funnel as every other fill).
"""

import asyncio
from types import SimpleNamespace

import pytest

from c1 import C1Trader
from config import Config
from execution import OrderResult
from gateway import ExecutionGateway
from strategy import Position

T0 = 1_700_000_000.0
SLUG = "btc-updown-15m-1700000100"


class Clock:
    def __init__(self, t=T0):
        self.t = t

    def __call__(self):
        return self.t


class FakeSpotFeed:
    def __init__(self, samples):
        self._samples = list(samples)  # [(ts, price)]

    def latest(self):
        if not self._samples:
            return None
        ts, price = self._samples[-1]
        return price, ts

    def price_at_or_before(self, ts):
        for s_ts, s_price in reversed(self._samples):
            if s_ts <= ts:
                return s_price
        return None


class FakeWindow:
    def __init__(self, tau=600.0):
        self.slug = SLUG
        self.up_token_id = "UPTOK"
        self.down_token_id = "DNTOK"
        self.min_order_size = 5.0
        self.tick_size = 0.01
        self.tau = tau

    def token_for(self, label):
        return self.up_token_id if label == "UP" else self.down_token_id

    def seconds_remaining(self):
        return self.tau


class FakeBook:
    def __init__(self, ask=None, bid=None, age=0.5):
        self._ask = ask
        self._bid = bid
        self._age = age

    def best_ask(self):
        return self._ask

    def best_bid(self):
        return self._bid

    def age_seconds(self):
        return self._age


class FakeGateway:
    def __init__(self, headroom=25.0):
        self.headroom = headroom
        self.locked = False
        self.leg_reason = None

    def lock_engaged(self):
        return self.locked

    def check_leg_already_filled(self, token):
        return self.leg_reason

    def check_leg_frozen(self, token):
        return None

    def cap_headroom_usd(self, token):
        return self.headroom


class FakeReporter:
    def __init__(self):
        self.events = []
        self.records = []

    def emit(self, event, **payload):
        self.events.append({"event": event, **payload})

    def learning(self, record):
        self.records.append(record)

    def by_event(self, name):
        return [e for e in self.events if e["event"] == name]


class FakeStrategy:
    def __init__(self):
        self.position = None


class FakeHost:
    def __init__(self, clock, *, mode="shadow", move_bps_ret=20.0,
                 up_ask=(0.58, 300.0), up_bid=(0.57, 300.0),
                 tau=600.0, headroom=25.0):
        self.cfg = SimpleNamespace(
            c1_mode=mode, c1_move_bps=15.0, c1_min_tau_seconds=120.0,
            c1_max_tau_seconds=780.0, c1_max_size_usdc=25.0,
            c1_max_hold_seconds=35.0, c1_spacing_seconds=180.0,
            entry_max_book_age_seconds=3.0,
            max_position_size_usdc=25.0, dry_run=False)
        self.clock = clock
        p_prev = 100.0
        p_now = 100.0 * (1.0 + move_bps_ret / 1e4)
        self.spot_feed = FakeSpotFeed(
            [(clock.t - 60.0, p_prev), (clock.t, p_now)])
        self.window = FakeWindow(tau=tau)
        self.strategy = FakeStrategy()
        self.gateway = FakeGateway(headroom=headroom)
        self.reporter = FakeReporter()
        self._open_orders = {}
        self._books_meta = {"source": "us"}
        self.up_book = FakeBook(ask=up_ask, bid=up_bid)
        self.down_book = FakeBook(ask=(0.43, 300.0), bid=(0.42, 300.0))
        self.executed = []
        self.fill_buys = True
        self.fill_sells = True

    def _books_for_window(self):
        return self.up_book, self.down_book

    async def _execute(self, signal, spot):
        self.executed.append(signal)
        if signal.kind == "BUY" and self.fill_buys:
            self.strategy.position = Position(
                token_id=signal.token_id, label=signal.label,
                shares=signal.shares, entry_price=signal.limit_price,
                entry_spot=spot, opened_ts=self.clock.t)
        elif signal.kind == "SELL" and self.fill_sells:
            self.strategy.position = None


def make_trader(host, clock):
    return C1Trader(host, now_fn=clock)


def run(coro):
    return asyncio.run(coro)


@pytest.fixture()
def clock():
    return Clock()


# ------------------------------------------------------------- detection

def test_shadow_detects_move_and_places_zero_orders(clock):
    host = FakeHost(clock, mode="shadow")
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    sigs = host.reporter.by_event("c1_signal")
    assert len(sigs) == 1
    assert sigs[0]["leg"] == "UP"
    assert sigs[0]["ask"] == 0.58
    assert sigs[0]["ret60_bps"] == pytest.approx(20.0)
    assert host.executed == []  # shadow NEVER orders
    assert any(r.get("record") == "c1_signal"
               for r in host.reporter.records)


def test_below_threshold_move_no_signal(clock):
    host = FakeHost(clock, mode="shadow", move_bps_ret=10.0)
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.reporter.by_event("c1_signal") == []
    assert host.executed == []


def test_down_move_favors_down_leg(clock):
    host = FakeHost(clock, mode="shadow", move_bps_ret=-25.0)
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    sigs = host.reporter.by_event("c1_signal")
    assert len(sigs) == 1
    assert sigs[0]["leg"] == "DOWN"
    assert sigs[0]["ask"] == 0.43


@pytest.mark.parametrize("tau", [100.0, 119.0, 800.0, 900.0])
def test_tau_band_gating(clock, tau):
    host = FakeHost(clock, mode="shadow", tau=tau)
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.reporter.by_event("c1_signal") == []
    assert host.executed == []


def test_off_mode_inert(clock):
    host = FakeHost(clock, mode="off")
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.reporter.events == []
    assert host.executed == []


# ------------------------------------------------------------- probe entry

def test_probe_ioc_priced_at_stale_ask_never_above(clock):
    host = FakeHost(clock, mode="probe")
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert len(host.executed) == 1
    sig = host.executed[0]
    assert sig.kind == "BUY"
    assert sig.c1 is True
    assert sig.time_in_force == "IOC"
    assert sig.limit_price == 0.58  # exactly the stale ask
    assert sig.shares == pytest.approx(43.10)  # $25 / 0.58, floored
    assert sig.usdc <= 25.0


def test_probe_shares_capped_at_quoted_size(clock):
    host = FakeHost(clock, mode="probe", up_ask=(0.58, 10.0))
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.executed[0].shares == pytest.approx(10.0)
    assert host.executed[0].limit_price == 0.58


def test_probe_sizing_capped_by_gateway_headroom(clock):
    host = FakeHost(clock, mode="probe", headroom=10.0)
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    sig = host.executed[0]
    assert sig.usdc <= 10.0
    assert sig.shares == pytest.approx(17.24)


# ------------------------------------------------------------- fail-closed

def test_regular_position_blocks_c1(clock):
    host = FakeHost(clock, mode="probe")
    host.strategy.position = Position(
        token_id="UPTOK", label="UP", shares=10.0, entry_price=0.5,
        entry_spot=100.0, opened_ts=clock.t)
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.executed == []
    skips = host.reporter.by_event("c1_skip")
    assert any(s["reason"] == "position_open" for s in skips)


def test_unresolved_order_blocks_c1(clock):
    host = FakeHost(clock, mode="probe")
    host._open_orders = {"ord-1": object()}
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.executed == []
    assert any(s["reason"] == "unresolved_order"
               for s in host.reporter.by_event("c1_skip"))


def test_entry_lock_blocks_c1(clock):
    host = FakeHost(clock, mode="probe")
    host.gateway.locked = True
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.executed == []
    assert any(s["reason"] == "entry_lock"
               for s in host.reporter.by_event("c1_skip"))


def test_stale_book_blocks_c1(clock):
    host = FakeHost(clock, mode="probe")
    host.up_book = FakeBook(ask=(0.58, 300.0), bid=(0.57, 300.0),
                            age=10.0)
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.executed == []
    assert any(s["reason"] == "stale_book"
               for s in host.reporter.by_event("c1_skip"))


def test_no_ask_blocks_c1(clock):
    host = FakeHost(clock, mode="probe")
    host.up_book = FakeBook(ask=None, bid=(0.57, 300.0))
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.executed == []
    assert any(s["reason"] == "no_ask"
               for s in host.reporter.by_event("c1_skip"))


def test_non_us_book_source_blocks_c1(clock):
    host = FakeHost(clock, mode="probe")
    host._books_meta = {"source": "global"}
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.executed == []
    assert any(s["reason"] == "book_source"
               for s in host.reporter.by_event("c1_skip"))


def test_headroom_below_min_order_blocks_c1(clock):
    host = FakeHost(clock, mode="probe", headroom=2.0)  # < 5 sh x 0.58
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert host.executed == []
    assert any(s["reason"] == "headroom_too_small"
               for s in host.reporter.by_event("c1_skip"))


# ------------------------------------------------- shadow refresh capture

def _feed_snapshot(c1, tt, up_bid_price, up_ask_price):
    c1.on_book_snapshot(
        SLUG,
        [{"price": up_bid_price, "size": 100.0}],
        [{"price": up_ask_price, "size": 100.0}],
        tt)


def test_shadow_refresh_capture(clock):
    host = FakeHost(clock, mode="shadow")
    c1 = make_trader(host, clock)
    _feed_snapshot(c1, 111, 0.57, 0.58)
    run(c1.on_tick())  # signal at T0
    assert len(host.reporter.by_event("c1_signal")) == 1
    clock.t += 10.0
    _feed_snapshot(c1, 222, 0.63, 0.64)  # venue refresh: bid now 0.63
    run(c1.on_tick())
    exits = host.reporter.by_event("c1_shadow_exit")
    assert len(exits) == 1
    assert exits[0]["exit_trigger"] == "refresh"
    assert exits[0]["bid_next"] == 0.63
    assert exits[0]["ev_b_share_net"] > 0
    assert host.executed == []


def test_shadow_max_hold_capture(clock):
    host = FakeHost(clock, mode="shadow")
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    clock.t += 36.0  # no refresh; 35 s max hold reached
    run(c1.on_tick())
    exits = host.reporter.by_event("c1_shadow_exit")
    assert len(exits) == 1
    assert exits[0]["exit_trigger"] == "max_hold"


# ------------------------------------------------------------- probe exit

def _probe_with_position(clock, **kw):
    host = FakeHost(clock, mode="probe", **kw)
    c1 = make_trader(host, clock)
    _feed_snapshot(c1, 111, 0.57, 0.58)
    run(c1.on_tick())          # BUY placed + filled by the fake host
    assert len(host.executed) == 1
    run(c1.on_tick())          # pending resolves into a C1 position
    assert host.strategy.position is not None
    return host, c1


def test_probe_exit_at_refresh(clock):
    host, c1 = _probe_with_position(clock)
    host.up_book = FakeBook(ask=(0.64, 300.0), bid=(0.63, 300.0))
    clock.t += 10.0
    _feed_snapshot(c1, 222, 0.63, 0.64)  # venue state change
    run(c1.on_tick())
    sells = [s for s in host.executed if s.kind == "SELL"]
    assert len(sells) == 1
    assert sells[0].exit_rule == "c1_refresh_exit"
    assert sells[0].limit_price == 0.63  # marketable: at the bid
    assert sells[0].c1 is True
    attempts = host.reporter.by_event("c1_exit_attempt")
    assert attempts and attempts[0]["trigger"] == "refresh"


def test_probe_exit_at_max_hold(clock):
    host, c1 = _probe_with_position(clock)
    clock.t += 36.0
    run(c1.on_tick())
    sells = [s for s in host.executed if s.kind == "SELL"]
    assert len(sells) == 1
    attempts = host.reporter.by_event("c1_exit_attempt")
    assert attempts and attempts[0]["trigger"] == "max_hold"


def test_probe_handoff_when_exit_survives(clock):
    host, c1 = _probe_with_position(clock)
    host.fill_sells = False  # the refresh exit does not fill
    clock.t += 36.0
    run(c1.on_tick())        # exit attempt fires
    assert len([s for s in host.executed if s.kind == "SELL"]) == 1
    clock.t += 4.0           # past the handoff grace
    run(c1.on_tick())
    assert any(e["reason"] == "position_survived_refresh_exit"
               for e in host.reporter.by_event("c1_exit_handoff"))
    clock.t += 30.0
    run(c1.on_tick())        # C1 never tries again — standard rules own it
    assert len([s for s in host.executed if s.kind == "SELL"]) == 1


def test_probe_unfilled_entry_is_unconfirmed_not_a_position(clock):
    host = FakeHost(clock, mode="probe")
    host.fill_buys = False   # IOC lifts nothing
    c1 = make_trader(host, clock)
    run(c1.on_tick())
    assert len(host.executed) == 1
    clock.t += 7.0           # past the pending timeout, no open orders
    run(c1.on_tick())
    unc = host.reporter.by_event("c1_entry_unconfirmed")
    assert len(unc) == 1
    assert unc[0]["reason"] == "no_fill_or_refused"


# --------------------------------------- aggregate cap accounting (real GW)

def test_gateway_headroom_and_fill_accounting():
    cfg = Config()
    assert cfg.c1_mode == "off"  # default: module inert
    # The live tree sets the $25 aggregate cap via .env; bare
    # Config() defaults it to 100, so set it explicitly here.
    cfg = Config(max_position_size_usdc=25.0)
    gw = ExecutionGateway(cfg)
    assert gw.cap_headroom_usd("TOK") == pytest.approx(25.0)
    # A confirmed BUY fill of $15 through the single note_fill funnel
    # (exactly how a C1 fill would land) consumes regular headroom.
    gw.register_result(
        "k1", side="BUY",
        result=OrderResult("o1", "filled", filled_shares=25.0,
                           avg_price=0.60),
        intended_usd=15.0, token_id="TOK")
    assert gw.cap_headroom_usd("TOK") == pytest.approx(10.0)
    # The enforcing check agrees with the headroom read.
    assert gw.check_position_cap("TOK", 10.0) is None
    assert gw.check_position_cap("TOK", 10.01) is not None
    # A working (unfilled) BUY commitment also consumes headroom.
    gw.register_result(
        "k2", side="BUY",
        result=OrderResult("o2", "open", filled_shares=0.0,
                           avg_price=0.0),
        intended_usd=4.0, token_id="TOK")
    assert gw.cap_headroom_usd("TOK") == pytest.approx(6.0)


def test_config_env_override(monkeypatch):
    monkeypatch.setenv("C1_MODE", "shadow")
    monkeypatch.setenv("C1_MOVE_BPS", "20")
    cfg = Config.from_env()
    assert cfg.c1_mode == "shadow"
    assert cfg.c1_move_bps == 20.0
