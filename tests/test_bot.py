import os
import sys
from datetime import UTC, datetime
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from bot import (
    align_down,
    client_order_id,
    day_tag,
    estimate_cycles_remaining,
    parallel_width,
    volume_client_order_id,
    volume_cycle_plan,
)


def test_day_tag_uses_utc():
    assert day_tag(datetime(2026, 12, 23, 0, 35, tzinfo=UTC)) == "20261223"


def test_client_order_id_stable_and_unique():
    assert client_order_id("20261223", "BTC-USDT", "buy", 1) == "p20261223-btc-b01"
    assert client_order_id("20261223", "BTC-USDT", "sell", 1) == "p20261223-btc-s01"
    ids = {
        client_order_id("20261223", pair, "buy", seq)
        for pair in ("BTC-USDT", "ETH-USDT", "SOL-USDT", "BNB-USDT", "XRP-USDT")
        for seq in range(1, 11)
    }
    assert len(ids) == 50


def test_parallel_width_by_balance():
    target = Decimal("500")
    assert parallel_width(Decimal("250"), target, 5) == 1
    assert parallel_width(Decimal("500"), target, 5) == 1
    assert parallel_width(Decimal("1499"), target, 5) == 2
    assert parallel_width(Decimal("2500"), target, 5) == 5
    assert parallel_width(Decimal("99999"), target, 5) == 5


def test_align_down_to_step():
    assert align_down(Decimal("0.123456789"), Decimal("0.00000001")) == Decimal("0.12345678")
    assert align_down(Decimal("10"), Decimal("0")) == Decimal("10")


def test_volume_cycle_plan_splits_with_buffer():
    per_pair, deployed = volume_cycle_plan(Decimal("1000"), 5)
    assert per_pair == Decimal("198.00")  # 99% of $1000 / 5
    assert deployed == Decimal("990.00")
    # Odd balance floors per-pair to cents and never overdraws.
    per_pair, deployed = volume_cycle_plan(Decimal("1000.03"), 5)
    assert per_pair == Decimal("198.00")
    assert deployed <= Decimal("1000.03") * Decimal("0.99")
    assert volume_cycle_plan(Decimal("0"), 5) == (Decimal("0"), Decimal("0"))


def test_estimate_cycles_remaining():
    # $1000 modal -> ideal $1980 volume/cycle -> 500k needs 253 cycles.
    assert estimate_cycles_remaining(Decimal("500000"), Decimal("1980")) == 253
    assert estimate_cycles_remaining(Decimal("20000"), Decimal("1980")) == 11
    assert estimate_cycles_remaining(Decimal("0"), Decimal("1980")) == 0
    assert estimate_cycles_remaining(Decimal("500000"), Decimal("0")) is None


def test_volume_client_order_id_unique_and_no_collision_with_daily():
    cid = volume_client_order_id("261223101500", 7, "BTC-USDT", "buy")
    assert cid == "v261223101500-0007-btc-b"
    assert not cid.startswith("p")  # daily/convert ids start with p<tag>-
    ids = {
        volume_client_order_id("261223101500", cycle, pair, side)
        for cycle in range(1, 254)
        for pair in ("BTC-USDT", "ETH-USDT", "SOL-USDT", "BNB-USDT", "XRP-USDT")
        for side in ("buy", "sell")
    }
    assert len(ids) == 253 * 5 * 2
    assert all(len(i) <= 32 for i in ids)


# --- volume sell settlement polling / retry / equity floor (mocked) ---

import asyncio
from types import SimpleNamespace

import pytest

from bot import Bot, Config, floor_breached, held_value_usd


def make_bot(available_seq, sell_outcomes):
    """Bot with a scripted available() and scripted sell outcomes.

    sell_outcomes: list per create() call of ("filled", quote) or
    ("terminal", status) or ("raise", exc) or ("unknown", None).
    """
    bot = Bot.__new__(Bot)
    bot.cfg = Config(
        pairs=("BTC-USDT", "ETH-USDT", "SOL-USDT", "BNB-USDT", "XRP-USDT"),
        buy_usd=Decimal("50"), target_usd=Decimal("500"),
        interval_sec=300, max_rounds=20, dry_run=False,
    )
    bot.tag = "20261223"
    bot.pairs_info = {"ETH-USDT": {"stepSize": "0.00000001", "status": "ENABLED"}}
    bot.asset_ids = {}
    seq = list(available_seq)
    bot.available_calls = 0

    async def fake_available(asset):
        bot.available_calls += 1
        return seq.pop(0) if len(seq) > 1 else seq[0]

    bot.available = fake_available
    bot.created = []
    outcomes = list(sell_outcomes)
    bot._outcome_by_cid = {}

    async def fake_create(**kwargs):
        bot.created.append(kwargs)
        outcome = outcomes.pop(0)
        if outcome[0] == "raise":
            raise outcome[1]
        bot._outcome_by_cid[kwargs["client_order_id"]] = outcome
        return SimpleNamespace(status="accepted")

    async def fake_wait_terminal(cid, timeout=60.0):
        kind, value = bot._outcome_by_cid[cid]
        if kind == "filled":
            return SimpleNamespace(status="filled", cum_quote=lambda: value)
        if kind == "terminal":
            return SimpleNamespace(status=value, cum_quote=lambda: Decimal("0"))
        return None  # unknown outcome

    bot.client = SimpleNamespace(orders=SimpleNamespace(create=fake_create))
    bot.wait_terminal = fake_wait_terminal
    return bot


FAST = dict(poll_timeout=0.2, poll_interval=0.01, retry_delay=0.01)


def test_volume_sell_waits_for_base_credit_then_sells():
    # available=0 twice (settlement lag), then the credit lands.
    bot = make_bot(
        [Decimal("0"), Decimal("0"), Decimal("2")],
        [("filled", Decimal("950"))],
    )
    filled, sold = asyncio.run(bot._volume_sell("ETH-USDT", Decimal("2"), "vX-0001-eth-s", **FAST))
    assert filled == Decimal("950")
    assert sold == Decimal("2")
    assert bot.available_calls == 3
    assert bot.created[0]["qty"] == "2"


def test_volume_sell_sells_partial_credit_after_timeout():
    # Only half the base ever lands: sell min(available, net_base).
    bot = make_bot([Decimal("1")], [("filled", Decimal("475"))])
    filled, sold = asyncio.run(bot._volume_sell("ETH-USDT", Decimal("2"), "vX-0001-eth-s", **FAST))
    assert (filled, sold) == (Decimal("475"), Decimal("1"))


def test_volume_sell_retries_when_balance_stays_zero_then_lands():
    # Attempt 1 polls to timeout at 0; attempt 2 sees the credit.
    bot = make_bot(
        [Decimal("0")] * 10 + [Decimal("2")],
        [("filled", Decimal("950"))],
    )
    filled, sold = asyncio.run(
        bot._volume_sell("ETH-USDT", Decimal("2"), "vX-0001-eth-s",
                         poll_timeout=0.05, poll_interval=0.01, retry_delay=0.01)
    )
    assert (filled, sold) == (Decimal("950"), Decimal("2"))
    assert len(bot.created) == 1  # no order placed while balance was 0


def test_volume_sell_gives_up_after_attempts_when_never_credited():
    bot = make_bot([Decimal("0")], [])
    with pytest.raises(RuntimeError, match="failed after 3 attempt"):
        asyncio.run(bot._volume_sell("ETH-USDT", Decimal("2"), "vX-0001-eth-s", **FAST))
    assert bot.created == []


def test_volume_sell_retries_terminal_unfilled_with_new_cid():
    bot = make_bot(
        [Decimal("2")],
        [("terminal", "rejected"), ("filled", Decimal("950"))],
    )
    filled, sold = asyncio.run(bot._volume_sell("ETH-USDT", Decimal("2"), "vX-0001-eth-s", **FAST))
    assert filled == Decimal("950")
    cids = [c["client_order_id"] for c in bot.created]
    assert cids == ["vX-0001-eth-s", "vX-0001-eth-s-2"]


def test_volume_sell_retries_create_failure():
    bot = make_bot(
        [Decimal("2")],
        [("raise", RuntimeError("insufficient available")), ("filled", Decimal("950"))],
    )
    filled, _sold = asyncio.run(bot._volume_sell("ETH-USDT", Decimal("2"), "vX-0001-eth-s", **FAST))
    assert filled == Decimal("950")
    assert len(bot.created) == 2


def test_volume_sell_never_retries_unknown_outcome():
    # Order accepted but unreadable: retrying could double-sell.
    bot = make_bot([Decimal("2")], [("unknown", None)])
    with pytest.raises(RuntimeError, match="did not fill"):
        asyncio.run(bot._volume_sell("ETH-USDT", Decimal("2"), "vX-0001-eth-s", **FAST))
    assert len(bot.created) == 1


def test_floor_uses_equity_not_usdt_alone():
    floor = Decimal("2418")  # 50% of $4,836 start (live run 51236741567)
    # USDT crashed to $1,957 because 3 pairs' base is still held (~$2,900
    # buy cost): equity is intact, floor must NOT trip.
    pending = {"ETH-USDT": (Decimal("1"), Decimal("967")),
               "SOL-USDT": (Decimal("1"), Decimal("967")),
               "BNB-USDT": (Decimal("1"), Decimal("967"))}
    assert held_value_usd(pending) == Decimal("2901") * Decimal("0.95")
    assert not floor_breached(Decimal("1957"), pending, floor)
    # Real loss: little held, USDT below floor -> trips.
    assert floor_breached(Decimal("1957"), {}, floor)
    assert floor_breached(Decimal("1000"), {"ETH-USDT": (Decimal("1"), Decimal("100"))}, floor)
    # Healthy USDT never trips.
    assert not floor_breached(Decimal("4836"), {}, floor)


def test_sell_held_reports_pending_remainder_and_failures():
    bot = make_bot([Decimal("1")], [("filled", Decimal("475"))])
    # Patch _volume_sell to the fast timings via wrapper.
    orig = bot._volume_sell
    bot._volume_sell = lambda s, q, c: orig(s, q, c, **FAST)
    filled, pending = asyncio.run(bot._sell_held(
        [("ETH-USDT", Decimal("2"), Decimal("950"))],
        lambda s: "vX-0001-eth-s", "Cycle 1",
    ))
    assert filled == Decimal("475")
    assert pending == {"ETH-USDT": (Decimal("1"), Decimal("475"))}


# --- scheduled maker mode: idempotency volume + drag guard (pure) ---

from bot import drag_guard_stop, maker_client_order_id, today_bot_volume


def _hist_order(cid, quote):
    return SimpleNamespace(client_order_id=cid, cum_quote=lambda q=quote: q)


def test_maker_client_order_id_unique_and_dated():
    cid = maker_client_order_id("261227133000", 7, "BTC-USDT", "buy")
    assert cid == "k261227133000-0007-btc-b"
    assert len(cid) <= 32
    # Same cycle numbers on a same-day rerun cannot collide (run tag differs).
    assert maker_client_order_id("261227144500", 7, "BTC-USDT", "buy") != cid


def test_today_bot_volume_counts_only_todays_bot_volume_ids():
    orders = [
        _hist_order("v261227133000-0001-btc-b", Decimal("600")),   # market volume
        _hist_order("k261227133000-0001-eth-s", Decimal("590")),   # maker
        _hist_order("k261227133000-0001-eth-s-t", Decimal("10")),  # taker cleanup
        _hist_order("m261227090000-0001-sol-b", Decimal("100")),   # maker-test
        _hist_order("p20261227-btc-b01", Decimal("50")),           # daily mode: no
        _hist_order("p20261227-avax-x133000", Decimal("200")),     # convert: no
        _hist_order("v261226133000-0001-btc-b", Decimal("600")),   # yesterday: no
        _hist_order("", Decimal("999")),
        _hist_order(None, Decimal("999")),
    ]
    assert today_bot_volume(orders, "261227") == Decimal("1300")
    assert today_bot_volume([], "261227") == Decimal("0")


def test_drag_guard_hard_cap_and_projection():
    cap = Decimal("300")
    target = Decimal("500000")
    # Under cap, small sample: no stop even at a bad rate.
    assert drag_guard_stop(Decimal("100"), Decimal("10000"), target, cap) is None
    # Hard cap.
    assert "drag cap" in drag_guard_stop(Decimal("301"), Decimal("10000"), target, cap)
    # Projection: $100 drag on $100k projects to $500 at 500k > $300 cap.
    assert "projection" in drag_guard_stop(Decimal("100"), Decimal("100000"), target, cap)
    # Healthy maker rate: $31 on $100k projects to $155, under cap.
    assert drag_guard_stop(Decimal("31"), Decimal("100000"), target, cap) is None
    # Profit (negative drag) never stops.
    assert drag_guard_stop(Decimal("-50"), Decimal("400000"), target, cap) is None
