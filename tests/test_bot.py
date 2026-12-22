import os
import sys
from datetime import UTC, datetime
from decimal import Decimal

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from bot import align_down, client_order_id, day_tag, parallel_width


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
