#!/usr/bin/env python3
"""Polyester Testnet daily-claim + volume bot.

Strategy (defaults, all overridable by env):
  * Claim the daily reward once per UTC day (scheduled 07:35 WIB = 00:35 UTC).
  * Trade 5 USDT pairs: market-buy $50 per pair, one round every 5 minutes,
    until each pair has filled >= $500 of buys, then market-sell everything
    that pair's buys received (net of base-asset fees).
  * Pairs run in parallel only as far as the USDT balance allows
    (one pair needs ~$500 held until its sell), so a small balance still
    finishes all 5 pairs by recycling the sell proceeds.
  * Mode `volume`: claim + convert, then repeat full-balance round trips
    (split ~99% of USDT across the pairs, market-buy all in parallel, then
    market-sell everything received) until cumulative filled buy+sell quote
    volume reaches BOT_VOLUME_TARGET_USD (default $500k), the time budget
    (BOT_VOLUME_MAX_MINUTES, default 240) runs out, or USDT falls below
    BOT_VOLUME_MIN_BALANCE_PCT (default 50%) of the starting balance.

Safety:
  * Testnet environment is hard-coded; there is no mainnet switch.
  * Every order carries a deterministic client_order_id for the UTC day, and
    progress is rebuilt from order history, so re-running the same day does
    not double-buy or double-sell.
  * BOT_DRY_RUN=1 prints the plan and places no claim and no orders.
  * Secrets come only from environment variables (GitHub Actions secrets).
"""

from __future__ import annotations

import argparse
import asyncio
import math
import os
import sys
import time
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import ROUND_DOWN, Decimal

from polyester import POLYESTER_TESTNET_ENVIRONMENT, AsyncPolyester, format_ledger_u128
from polyester.models import ClientOrderId

DEFAULT_PAIRS = ("BTC-USDT", "ETH-USDT", "SOL-USDT", "BNB-USDT", "XRP-USDT")
TERMINAL = {"filled", "canceled", "cancelled", "rejected", "expired"}


def env_decimal(name: str, default: str) -> Decimal:
    raw = os.getenv(name, "").strip()
    return Decimal(raw) if raw else Decimal(default)


def env_int(name: str, default: int) -> int:
    raw = os.getenv(name, "").strip()
    return int(raw) if raw else default


@dataclass(frozen=True)
class Config:
    pairs: tuple[str, ...]
    buy_usd: Decimal
    target_usd: Decimal
    interval_sec: int
    max_rounds: int
    dry_run: bool
    volume_target_usd: Decimal = Decimal("500000")
    volume_max_minutes: int = 240
    volume_min_balance_pct: Decimal = Decimal("50")
    volume_pairs: tuple[str, ...] = DEFAULT_PAIRS

    @classmethod
    def from_env(cls) -> "Config":
        pairs_raw = os.getenv("BOT_PAIRS", "").strip()
        pairs = (
            tuple(p.strip().upper() for p in pairs_raw.split(",") if p.strip())
            if pairs_raw
            else DEFAULT_PAIRS
        )
        volume_pairs_raw = os.getenv("BOT_VOLUME_PAIRS", "").strip()
        volume_pairs = (
            tuple(p.strip().upper() for p in volume_pairs_raw.split(",") if p.strip())
            if volume_pairs_raw
            else pairs
        )
        cfg = cls(
            pairs=pairs,
            buy_usd=env_decimal("BOT_BUY_USD", "50"),
            target_usd=env_decimal("BOT_TARGET_USD", "500"),
            interval_sec=env_int("BOT_INTERVAL_SEC", 300),
            max_rounds=env_int("BOT_MAX_ROUNDS", 20),
            dry_run=os.getenv("BOT_DRY_RUN", "").strip().lower() in {"1", "true", "yes"},
            volume_target_usd=env_decimal("BOT_VOLUME_TARGET_USD", "500000"),
            volume_max_minutes=env_int("BOT_VOLUME_MAX_MINUTES", 240),
            volume_min_balance_pct=env_decimal("BOT_VOLUME_MIN_BALANCE_PCT", "50"),
            volume_pairs=volume_pairs,
        )
        if len(cfg.pairs) != 5:
            raise SystemExit(f"BOT_PAIRS must list exactly 5 pairs, got {cfg.pairs}")
        if cfg.buy_usd < Decimal("50"):
            raise SystemExit("BOT_BUY_USD must be at least 50 (minimum buy per instruction)")
        if cfg.target_usd < cfg.buy_usd:
            raise SystemExit("BOT_TARGET_USD must be >= BOT_BUY_USD")
        if cfg.volume_target_usd <= 0:
            raise SystemExit("BOT_VOLUME_TARGET_USD must be > 0")
        if not 1 <= cfg.volume_max_minutes <= 330:
            raise SystemExit("BOT_VOLUME_MAX_MINUTES must be 1..330 (under the 6h Actions limit)")
        if not Decimal("0") <= cfg.volume_min_balance_pct <= Decimal("100"):
            raise SystemExit("BOT_VOLUME_MIN_BALANCE_PCT must be 0..100")
        if not cfg.volume_pairs or len(set(cfg.volume_pairs)) != len(cfg.volume_pairs):
            raise SystemExit(f"BOT_VOLUME_PAIRS must list unique pairs, got {cfg.volume_pairs}")
        return cfg


def day_tag(now: datetime | None = None) -> str:
    """UTC date tag; the daily claim also resets at 00:00 UTC."""
    return (now or datetime.now(UTC)).strftime("%Y%m%d")


def client_order_id(tag: str, symbol: str, side: str, seq: int) -> str:
    base = symbol.split("-", 1)[0].lower()
    return f"p{tag}-{base}-{side[0]}{seq:02d}"


def parallel_width(usdt_available: Decimal, target_usd: Decimal, pair_count: int) -> int:
    """How many pairs can accumulate to target at once with this balance."""
    if target_usd <= 0:
        return pair_count
    width = int(usdt_available // target_usd)
    return max(1, min(pair_count, width))


def volume_client_order_id(run_tag: str, cycle: int, symbol: str, side: str) -> str:
    """Unique per volume run/cycle/side/pair; `v` prefix cannot collide with
    the daily mode's `p<tag>-...` ids or convert's `p<tag>-<asset>-x...`."""
    base = symbol.split("-", 1)[0].lower()
    return f"v{run_tag}-{cycle:04d}-{base}-{side[0]}"


def volume_cycle_plan(
    usdt_available: Decimal, pair_count: int, buffer_pct: Decimal = Decimal("1")
) -> tuple[Decimal, Decimal]:
    """Per-pair buy size and total deployed for one volume cycle.

    Deploys (100 - buffer_pct)% of USDT split evenly, per-pair size floored
    to whole cents so the parallel buys cannot overdraw the balance.
    """
    if pair_count <= 0 or usdt_available <= 0:
        return Decimal("0"), Decimal("0")
    deployable = usdt_available * (Decimal("100") - buffer_pct) / Decimal("100")
    per_pair = align_down(deployable / pair_count, Decimal("0.01"))
    return per_pair, per_pair * pair_count


# Volume-mode sell settlement polling. A filled buy's base credit can lag
# the terminal order status by seconds (live run 51236741567: sells ~1.5s
# after buys saw available=0 for 3 of 5 pairs), so _volume_sell polls the
# available balance before selling instead of reading it exactly once.
VOLUME_SELL_POLL_TIMEOUT_SEC = 60.0
VOLUME_SELL_POLL_INTERVAL_SEC = 2.5
VOLUME_SELL_ATTEMPTS = 3
VOLUME_SELL_RETRY_DELAY_SEC = 5.0
# Held (unsold) base is valued at its buy cost with this haircut when the
# volume floor is checked, so a temporarily uncredited/unsold position does
# not trip the floor while its value is still there, but fees/slippage and
# a price dip are not ignored either.
VOLUME_HELD_VALUE_HAIRCUT_PCT = Decimal("5")


def held_value_usd(pending: dict[str, tuple[Decimal, Decimal]]) -> Decimal:
    """Estimated USD value of unsold base: {symbol: (qty, buy_cost_usd)}."""
    keep = (Decimal("100") - VOLUME_HELD_VALUE_HAIRCUT_PCT) / Decimal("100")
    return sum((cost for _qty, cost in pending.values()), Decimal("0")) * keep


def floor_breached(usdt: Decimal, pending: dict[str, tuple[Decimal, Decimal]], floor: Decimal) -> bool:
    """True only when USDT + haircut held-base value is below the floor.

    USDT alone dips far below the floor mid-cycle (it is deployed into
    base), so checking USDT only stops the run on a settlement lag rather
    than on a real loss.
    """
    return usdt + held_value_usd(pending) < floor


def estimate_cycles_remaining(remaining_usd: Decimal, cycle_volume_usd: Decimal) -> int | None:
    """Cycles still needed at the given per-cycle volume (None if unknown)."""
    if remaining_usd <= 0:
        return 0
    if cycle_volume_usd <= 0:
        return None
    return math.ceil(remaining_usd / cycle_volume_usd)


def align_down(value: Decimal, step: Decimal) -> Decimal:
    if step <= 0:
        return value
    return (value / step).to_integral_value(rounding=ROUND_DOWN) * step


def fmt(value: Decimal) -> str:
    text = format(value.normalize(), "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


@dataclass
class PairState:
    symbol: str
    filled_quote: Decimal = Decimal("0")
    net_base: Decimal = Decimal("0")
    buys_done: int = 0
    sells_done: int = 0
    sold: bool = False
    seen_ids: set[str] = field(default_factory=set)


def log(message: str) -> None:
    stamp = datetime.now(UTC).strftime("%H:%M:%S UTC")
    print(f"[{stamp}] {message}", flush=True)


class Bot:
    def __init__(self, client: AsyncPolyester, cfg: Config, tag: str) -> None:
        self.client = client
        self.cfg = cfg
        self.tag = tag
        self.pairs_info: dict[str, dict] = {}
        self.asset_ids: dict[str, int] = {}

    async def load_catalog(self) -> None:
        await self.client.wait_for_catalogs()
        spot = await self.client.market_data.get_spot_config()
        for pair in spot.raw.get("pairs") or []:
            if pair.get("symbol"):
                self.pairs_info[str(pair["symbol"])] = pair
        for asset in spot.raw.get("assets") or []:
            ledger_id = asset.get("ledgerId", asset.get("ledger_id"))
            if asset.get("asset") and ledger_id is not None:
                self.asset_ids[str(asset["asset"])] = int(ledger_id)
        missing = [s for s in self.cfg.pairs if s not in self.pairs_info]
        if missing:
            raise SystemExit(f"Pairs not listed on Polyester testnet: {missing}")
        # REST spells it "ENABLED"; the SDK's ConnectRPC raw dict carries the
        # proto enum ("PAIR_STATUS_ENABLED" or 1).
        enabled_values = {"ENABLED", "PAIR_STATUS_ENABLED", "1"}
        disabled = [
            s
            for s in self.cfg.pairs
            if str(self.pairs_info[s].get("status", "")).upper() not in enabled_values
        ]
        if disabled:
            raise SystemExit(f"Pairs not ENABLED right now: {disabled}")

    async def available(self, asset: str) -> Decimal:
        asset_id = self.asset_ids.get(asset)
        if asset_id is None:
            return Decimal("0")
        balances = await self.client.balances.list()
        for row in balances.balances:
            if int(row.asset_id) == asset_id:
                return Decimal(format_ledger_u128(row.available))
        return Decimal("0")

    async def claim_daily(self) -> None:
        status = await self.client.daily_claims.get_status()
        def reward_text(r) -> str:
            try:
                amount = fmt(r.amount.as_decimal()) if r.amount else "?"
            except Exception:
                amount = "?"
            return f"{amount} {r.asset_code}"

        rewards = ", ".join(reward_text(r) for r in status.rewards)
        log(f"Daily claim state={status.state} rewards=[{rewards}] reset_at={status.reset_at}")
        if status.state == "available":
            if self.cfg.dry_run:
                log("DRY RUN: would claim daily reward now")
                return
            claim = await self.client.daily_claims.claim()
            log(f"Daily claim submitted: state={claim.state} claim_id={claim.claim_id}")
            # Give the payout a moment to land before reading balances.
            for _ in range(12):
                await asyncio.sleep(5)
                status = await self.client.daily_claims.get_status()
                if status.state in {"claimed", "payout_delayed"}:
                    break
            log(f"Daily claim after wait: state={status.state}")
        elif status.state in {"claimed", "processing", "payout_delayed"}:
            log("Daily reward already claimed today; continuing to trading")
        else:
            log("No daily reward available today; continuing with existing balance")

    async def rebuild_state(self) -> dict[str, PairState]:
        """Rebuild today's progress from order history (idempotent re-runs)."""
        states = {s: PairState(symbol=s) for s in self.cfg.pairs}
        prefix = f"p{self.tag}-"
        day_start = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        history = await self.client.orders.list_history(
            symbols=list(self.cfg.pairs),
            limit=100,
            start_ts_ns=int(day_start.timestamp() * 1_000_000_000),
        )
        # Buys first: a sell's final/recycle meaning depends on filled buys.
        for order in sorted(history.orders, key=lambda o: 0 if o.side == "buy" else 1):
            cid = order.client_order_id or ""
            if not cid.startswith(prefix):
                continue
            parts = cid.split("-")
            symbol = next(
                (s for s in self.cfg.pairs if len(parts) >= 3 and parts[1] == s.split("-", 1)[0].lower()),
                None,
            )
            if symbol is None:
                continue
            state = states[symbol]
            state.seen_ids.add(cid)
            if order.side == "buy":
                state.buys_done += 1
                state.filled_quote += order.cum_quote()
                if order.cum_qty is not None:
                    state.net_base += order.cum_qty.as_decimal()
                if order.fee_asset == "base" and order.fee_total is not None:
                    fee = order.fee_total.amount
                    state.net_base += fee if order.fee_total.is_rebate else -fee
            elif order.side == "sell" and order.status == "filled":
                state.sells_done += 1
                if order.cum_qty is not None:
                    state.net_base -= order.cum_qty.as_decimal()
                # An intermediate capital-recycling sell does not finish the
                # pair; only a sell after the buy target is reached does.
                if state.filled_quote >= self.cfg.target_usd:
                    state.sold = True
        for state in states.values():
            if state.seen_ids:
                log(
                    f"{state.symbol}: recovered buys={state.buys_done} "
                    f"filled=${fmt(state.filled_quote)} net_base={fmt(state.net_base)} "
                    f"sold={state.sold}"
                )
        return states

    async def wait_terminal(self, cid: str, timeout: float = 60.0):
        deadline = asyncio.get_running_loop().time() + timeout
        last = None
        while asyncio.get_running_loop().time() < deadline:
            result = await self.client.orders.get(key=ClientOrderId(cid))
            last = result.order
            if last is not None and last.status in TERMINAL:
                return last
            await asyncio.sleep(2)
        return last

    async def market_buy(self, state: PairState) -> None:
        seq = state.buys_done + 1
        cid = client_order_id(self.tag, state.symbol, "buy", seq)
        if cid in state.seen_ids:
            log(f"{state.symbol}: buy #{seq} already exists ({cid}), skipping")
            state.buys_done = seq
            return
        amount = fmt(self.cfg.buy_usd)
        if self.cfg.dry_run:
            log(f"DRY RUN: would market-buy ${amount} {state.symbol} ({cid})")
            state.buys_done = seq
            state.filled_quote += self.cfg.buy_usd
            return
        created = await self.client.orders.create(
            symbol=state.symbol,
            side="buy",
            order_type="market",
            tif="ioc",
            max_quote_debit=amount,
            client_order_id=cid,
        )
        state.seen_ids.add(cid)
        state.buys_done = seq
        order = await self.wait_terminal(cid)
        if order is None:
            log(f"{state.symbol}: buy #{seq} accepted ({created.status}) but not readable yet")
            return
        filled = order.cum_quote()
        state.filled_quote += filled
        if order.cum_qty is not None:
            state.net_base += order.cum_qty.as_decimal()
        if order.fee_asset == "base" and order.fee_total is not None:
            fee = order.fee_total.amount
            state.net_base += fee if order.fee_total.is_rebate else -fee
        log(
            f"{state.symbol}: buy #{seq} status={order.status} filled=${fmt(filled)} "
            f"total=${fmt(state.filled_quote)}/${fmt(self.cfg.target_usd)}"
        )
        if filled <= 0:
            raise RuntimeError(f"{state.symbol} buy #{seq} filled $0 (status={order.status})")

    async def market_sell_all(self, state: PairState, *, final: bool = True) -> None:
        if final and state.sold:
            log(f"{state.symbol}: already sold today, skipping")
            return
        cid = client_order_id(self.tag, state.symbol, "sell", state.sells_done + 1)
        pair = self.pairs_info[state.symbol]
        step = Decimal(str(pair.get("stepSize") or pair.get("step_size") or "0.00000001"))
        base_asset = state.symbol.split("-", 1)[0]
        available_base = await self.available(base_asset)
        qty = align_down(min(state.net_base, available_base), step)
        if self.cfg.dry_run:
            log(f"DRY RUN: would market-sell all accumulated {base_asset} ({cid})")
            state.sells_done += 1
            state.net_base = Decimal("0")
            if final:
                state.sold = True
            return
        if qty <= 0:
            raise RuntimeError(
                f"{state.symbol}: nothing to sell (net_base={fmt(state.net_base)}, "
                f"available={fmt(available_base)})"
            )
        await self.client.orders.create(
            symbol=state.symbol,
            side="sell",
            order_type="market",
            tif="ioc",
            qty=fmt(qty),
            client_order_id=cid,
        )
        order = await self.wait_terminal(cid)
        if order is None or order.status != "filled":
            status = order.status if order else "unknown"
            raise RuntimeError(f"{state.symbol} sell did not fill (status={status})")
        state.sells_done += 1
        state.net_base = max(Decimal("0"), state.net_base - qty)
        if final:
            state.sold = True
        kind = "SOLD" if final else "RECYCLE-SELL (capital too small to hold to target)"
        log(
            f"{state.symbol}: {kind} {fmt(qty)} {base_asset} for ~${fmt(order.cum_quote())} "
            f"(buys filled ${fmt(state.filled_quote)}/${fmt(self.cfg.target_usd)})"
        )

    async def convert_all_to_usdt(self) -> None:
        """Market-sell every non-USDT balance into USDT (swap all rewards)."""
        enabled_values = {"ENABLED", "PAIR_STATUS_ENABLED", "1"}
        balances = await self.client.balances.list()
        by_id = {int(row.asset_id): row for row in balances.balances}
        for asset, asset_id in sorted(self.asset_ids.items()):
            if asset == "USDT":
                continue
            row = by_id.get(asset_id)
            if row is None:
                continue
            qty_available = Decimal(format_ledger_u128(row.available))
            if qty_available <= 0:
                continue
            symbol = f"{asset}-USDT"
            pair = self.pairs_info.get(symbol)
            if pair is None or str(pair.get("status", "")).upper() not in enabled_values:
                log(f"Convert: skip {asset} (no enabled {symbol} pair), balance {fmt(qty_available)}")
                continue
            step = Decimal(str(pair.get("stepSize") or pair.get("step_size") or "0.00000001"))
            qty = align_down(qty_available, step)
            if qty <= 0:
                log(f"Convert: skip {asset} dust {fmt(qty_available)}")
                continue
            if self.cfg.dry_run:
                log(f"DRY RUN: would market-sell {fmt(qty)} {asset} -> USDT via {symbol}")
                continue
            cid = f"p{self.tag}-{asset.lower()}-x{datetime.now(UTC).strftime('%H%M%S')}"
            try:
                await self.client.orders.create(
                    symbol=symbol,
                    side="sell",
                    order_type="market",
                    tif="ioc",
                    qty=fmt(qty),
                    client_order_id=cid,
                )
                order = await self.wait_terminal(cid)
                if order is not None and order.status == "filled":
                    log(f"Convert: SOLD {fmt(qty)} {asset} for ~${fmt(order.cum_quote())} USDT")
                else:
                    status = order.status if order else "unknown"
                    log(f"Convert: {asset} sell did not fill (status={status}); continuing")
            except Exception as exc:  # keep converting the rest
                log(f"Convert: {asset} sell failed ({exc}); continuing")
        log(f"Convert done. USDT available=${fmt(await self.available('USDT'))}")

    @staticmethod
    def _net_base_received(order) -> Decimal:
        net = order.cum_qty.as_decimal() if order.cum_qty is not None else Decimal("0")
        if order.fee_asset == "base" and order.fee_total is not None:
            fee = order.fee_total.amount
            net += fee if order.fee_total.is_rebate else -fee
        return net

    async def _volume_buy(self, symbol: str, amount: Decimal, cid: str) -> tuple[Decimal, Decimal]:
        """Market-buy; returns (filled_quote, net_base_received)."""
        await self.client.orders.create(
            symbol=symbol,
            side="buy",
            order_type="market",
            tif="ioc",
            max_quote_debit=fmt(amount),
            client_order_id=cid,
        )
        order = await self.wait_terminal(cid)
        if order is None:
            raise RuntimeError(f"{symbol} buy {cid} accepted but not readable yet")
        filled = order.cum_quote()
        if filled <= 0:
            raise RuntimeError(f"{symbol} buy {cid} filled $0 (status={order.status})")
        return filled, self._net_base_received(order)

    async def wait_available(
        self,
        asset: str,
        expected: Decimal,
        *,
        timeout: float = VOLUME_SELL_POLL_TIMEOUT_SEC,
        interval: float = VOLUME_SELL_POLL_INTERVAL_SEC,
    ) -> Decimal:
        """Poll available balance until the buy's base credit lands.

        Returns as soon as available covers `expected` (within 0.1%, for
        fee/rounding dust); if only part has landed by the timeout, returns
        whatever is there so the caller can sell that part. The daily mode
        never needed this: its sells happen minutes after its buys.
        """
        deadline = time.monotonic() + timeout
        available_base = await self.available(asset)
        while available_base < expected * Decimal("0.999"):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            await asyncio.sleep(min(interval, remaining))
            available_base = await self.available(asset)
        return available_base

    async def _volume_sell(
        self,
        symbol: str,
        net_base: Decimal,
        cid: str,
        *,
        poll_timeout: float = VOLUME_SELL_POLL_TIMEOUT_SEC,
        poll_interval: float = VOLUME_SELL_POLL_INTERVAL_SEC,
        attempts: int = VOLUME_SELL_ATTEMPTS,
        retry_delay: float = VOLUME_SELL_RETRY_DELAY_SEC,
    ) -> tuple[Decimal, Decimal]:
        """Market-sell the base received this cycle.

        Returns (filled_quote, sold_qty). Waits for the base credit to
        settle before selling, sells min(available, net_base), and retries
        a few times (fresh client_order_id per attempt) when the balance
        is still 0, the create call fails, or the sell ends terminal
        without filling. An order whose outcome is unknown is NOT retried
        (it might still fill; a retry could double-sell).
        """
        pair = self.pairs_info[symbol]
        step = Decimal(str(pair.get("stepSize") or pair.get("step_size") or "0.00000001"))
        base_asset = symbol.split("-", 1)[0]
        last_error: Exception | None = None
        for attempt in range(1, attempts + 1):
            # First attempt gets the full settlement window; retries are
            # shorter because the credit has already had time to land.
            timeout = poll_timeout if attempt == 1 else min(poll_timeout, 20.0)
            available_base = await self.wait_available(
                base_asset, net_base, timeout=timeout, interval=poll_interval
            )
            qty = align_down(min(net_base, available_base), step)
            if qty <= 0:
                last_error = RuntimeError(
                    f"{symbol} sell {cid}: nothing to sell "
                    f"(net_base={fmt(net_base)}, available={fmt(available_base)})"
                )
                log(f"{last_error} (attempt {attempt}/{attempts})")
            else:
                attempt_cid = cid if attempt == 1 else f"{cid}-{attempt}"
                try:
                    await self.client.orders.create(
                        symbol=symbol,
                        side="sell",
                        order_type="market",
                        tif="ioc",
                        qty=fmt(qty),
                        client_order_id=attempt_cid,
                    )
                except Exception as exc:  # e.g. balance not yet spendable
                    last_error = exc
                    log(f"{symbol} sell {attempt_cid} create failed: {exc} (attempt {attempt}/{attempts})")
                else:
                    order = await self.wait_terminal(attempt_cid)
                    if order is not None and order.cum_quote() > 0:
                        return order.cum_quote(), qty
                    status = order.status if order else "unknown"
                    last_error = RuntimeError(
                        f"{symbol} sell {attempt_cid} did not fill (status={status})"
                    )
                    if order is None or status not in TERMINAL:
                        raise last_error  # outcome unknown; never double-sell
                    log(f"{last_error} (attempt {attempt}/{attempts})")
            if attempt < attempts:
                await asyncio.sleep(retry_delay)
        raise RuntimeError(f"{symbol} sell {cid} failed after {attempts} attempt(s): {last_error}")

    def volume_dry_run_plan(self) -> None:
        """Print the volume plan with an assumed balance; places no orders."""
        usdt = env_decimal("BOT_DRY_RUN_USDT", "1000")
        pairs = self.cfg.volume_pairs
        per_pair, deployed = volume_cycle_plan(usdt, len(pairs))
        # Idealised cycle volume: buy fills ~deployed, sell fills ~deployed
        # again (fees/slippage ignored, so this is an upper bound).
        cycle_volume = deployed * 2
        cycles = estimate_cycles_remaining(self.cfg.volume_target_usd, cycle_volume)
        log(
            f"DRY RUN volume plan: USDT assumed=${fmt(usdt)} pairs={list(pairs)} "
            f"per-pair buy=${fmt(per_pair)} deployed/cycle=${fmt(deployed)} "
            f"ideal volume/cycle=${fmt(cycle_volume)} target=${fmt(self.cfg.volume_target_usd)}"
        )
        if cycles is None:
            log("DRY RUN: balance too small to deploy anything; no cycles possible.")
            return
        log(
            f"DRY RUN: ~{cycles} cycle(s) needed; at 20-40s/cycle that is "
            f"~{cycles * 20 // 60}-{cycles * 40 // 60} min "
            f"(budget {self.cfg.volume_max_minutes} min). "
            f"Stop floor: equity (USDT + held base) < {fmt(self.cfg.volume_min_balance_pct)}% of "
            f"${fmt(usdt)} = ${fmt(usdt * self.cfg.volume_min_balance_pct / 100)}."
        )
        cumulative = Decimal("0")
        for cycle in range(1, min(cycles, 3) + 1):
            cumulative += cycle_volume
            log(
                f"DRY RUN cycle {cycle}: buy {len(pairs)}x${fmt(per_pair)} parallel, "
                f"sell all received, volume=${fmt(cycle_volume)} "
                f"cumulative=${fmt(cumulative)}/${fmt(self.cfg.volume_target_usd)}"
            )
        if cycles > 3:
            log(f"DRY RUN: ... cycles 4-{cycles} identical until target/time/floor stop.")

    async def _sell_held(
        self,
        held: list[tuple[str, Decimal, Decimal]],
        cid_for,
        label: str,
    ) -> tuple[Decimal, dict[str, tuple[Decimal, Decimal]]]:
        """Sell held base in parallel.

        `held` is [(symbol, qty, buy_cost_usd)]; returns (filled_quote,
        still_pending) where still_pending maps symbol -> (qty, cost) for
        whatever could not be sold (full qty on failure, remainder on a
        partial-credit sell), cost scaled to the unsold fraction.
        """
        if not held:
            return Decimal("0"), {}
        sells = await asyncio.gather(
            *(self._volume_sell(symbol, qty, cid_for(symbol)) for symbol, qty, _cost in held),
            return_exceptions=True,
        )
        filled_total = Decimal("0")
        pending: dict[str, tuple[Decimal, Decimal]] = {}
        for (symbol, qty, cost), result in zip(held, sells):
            if isinstance(result, BaseException):
                log(f"{label} {symbol} sell failed: {result} (base stays held)")
                pending[symbol] = (qty, cost)
            else:
                filled, sold_qty = result
                filled_total += filled
                remainder = qty - sold_qty
                if remainder > 0:
                    pending[symbol] = (remainder, cost * remainder / qty)
                    log(f"{label} {symbol} sold part; {fmt(remainder)} base still held")
        return filled_total, pending

    async def volume_loop(self) -> None:
        pairs = list(self.cfg.volume_pairs)
        enabled_values = {"ENABLED", "PAIR_STATUS_ENABLED", "1"}
        bad = [
            s
            for s in pairs
            if s not in self.pairs_info
            or str(self.pairs_info[s].get("status", "")).upper() not in enabled_values
        ]
        if bad:
            raise SystemExit(f"Volume pairs not listed/ENABLED on Polyester testnet: {bad}")
        start_usdt = await self.available("USDT")
        floor = start_usdt * self.cfg.volume_min_balance_pct / Decimal("100")
        run_tag = datetime.now(UTC).strftime("%y%m%d%H%M%S")
        deadline = time.monotonic() + self.cfg.volume_max_minutes * 60
        log(
            f"Volume mode: target=${fmt(self.cfg.volume_target_usd)} pairs={pairs} "
            f"start USDT=${fmt(start_usdt)} floor=${fmt(floor)} "
            f"({fmt(self.cfg.volume_min_balance_pct)}% of start, checked on "
            f"USDT + held-base value) max={self.cfg.volume_max_minutes}min "
            f"run_tag=v{run_tag}"
        )
        if start_usdt <= 0:
            raise RuntimeError("Volume mode: USDT balance is $0 after claim+convert; nothing to cycle.")
        cumulative = Decimal("0")
        zero_streak = 0
        cycle = 0
        # Base bought but not yet sold (settlement lag / failed sell):
        # symbol -> (qty, buy_cost_usd). Retried at the next cycle start,
        # and counted (haircut) toward the floor so a lag does not stop
        # the run while the value is still held in base.
        pending: dict[str, tuple[Decimal, Decimal]] = {}
        stop_reason = "target reached"
        while cumulative < self.cfg.volume_target_usd:
            if time.monotonic() >= deadline:
                stop_reason = f"time budget {self.cfg.volume_max_minutes}min exhausted"
                break
            if pending:
                recovered, pending = await self._sell_held(
                    [(s, qty, cost) for s, (qty, cost) in pending.items()],
                    lambda s: volume_client_order_id(run_tag, cycle + 1, s, "sell") + "-r",
                    f"Cycle {cycle + 1} recovery",
                )
                cumulative += recovered
                if recovered > 0:
                    log(f"Recovery sell before cycle {cycle + 1}: volume=${fmt(recovered)}")
                if cumulative >= self.cfg.volume_target_usd:
                    break
            usdt = await self.available("USDT")
            if floor_breached(usdt, pending, floor):
                stop_reason = (
                    f"equity ${fmt(usdt + held_value_usd(pending))} "
                    f"(USDT ${fmt(usdt)} + held ${fmt(held_value_usd(pending))}) "
                    f"below floor ${fmt(floor)}"
                )
                break
            per_pair, deployed = volume_cycle_plan(usdt, len(pairs))
            if per_pair < Decimal("1"):
                stop_reason = f"USDT ${fmt(usdt)} too small to split across {len(pairs)} pairs"
                break
            cycle += 1
            started = time.monotonic()
            buys = await asyncio.gather(
                *(
                    self._volume_buy(
                        symbol,
                        per_pair,
                        volume_client_order_id(run_tag, cycle, symbol, "buy"),
                    )
                    for symbol in pairs
                ),
                return_exceptions=True,
            )
            cycle_volume = Decimal("0")
            held: list[tuple[str, Decimal, Decimal]] = []
            for symbol, result in zip(pairs, buys):
                if isinstance(result, BaseException):
                    log(f"Cycle {cycle} {symbol} buy failed: {result}")
                else:
                    filled, net_base = result
                    cycle_volume += filled
                    if net_base > 0:
                        held.append((symbol, net_base, filled))
            sell_volume, new_pending = await self._sell_held(
                held,
                lambda s: volume_client_order_id(run_tag, cycle, s, "sell"),
                f"Cycle {cycle}",
            )
            cycle_volume += sell_volume
            # Merge unsold remainder into pending (same symbol may already
            # have an older unsold lot from a previous cycle).
            for symbol, (qty, cost) in new_pending.items():
                old_qty, old_cost = pending.get(symbol, (Decimal("0"), Decimal("0")))
                pending[symbol] = (old_qty + qty, old_cost + cost)
            cumulative += cycle_volume
            duration = time.monotonic() - started
            usdt_after = await self.available("USDT")
            remaining = self.cfg.volume_target_usd - cumulative
            est = estimate_cycles_remaining(remaining, cycle_volume)
            log(
                f"Cycle {cycle}: volume=${fmt(cycle_volume)} "
                f"cumulative=${fmt(cumulative)}/${fmt(self.cfg.volume_target_usd)} "
                f"USDT=${fmt(usdt_after)} held=${fmt(held_value_usd(pending))} "
                f"duration={duration:.1f}s "
                f"est. cycles left={est if est is not None else '?'}"
            )
            if cycle_volume <= 0:
                zero_streak += 1
                if zero_streak >= 3:
                    stop_reason = "3 consecutive cycles with zero volume"
                    break
            else:
                zero_streak = 0
            if cumulative < self.cfg.volume_target_usd:
                await asyncio.sleep(2)  # gentle pacing against rate limits
        if pending:
            # One last recovery attempt so the run does not end holding
            # base that merely settled late; convert next run is the
            # fallback if this still fails.
            recovered, pending = await self._sell_held(
                [(s, qty, cost) for s, (qty, cost) in pending.items()],
                lambda s: volume_client_order_id(run_tag, cycle + 1, s, "sell") + "-f",
                "Final recovery",
            )
            cumulative += recovered
            if pending:
                log(
                    f"Still holding {[s for s in pending]} "
                    f"(~${fmt(held_value_usd(pending))}); convert at next run start."
                )
        log(
            f"Volume done: {stop_reason}. cycles={cycle} "
            f"cumulative=${fmt(cumulative)}/${fmt(self.cfg.volume_target_usd)} "
            f"USDT start=${fmt(start_usdt)} end=${fmt(await self.available('USDT'))} "
            f"held=${fmt(held_value_usd(pending))}"
        )

    # --- Maker post-only drag test -------------------------------------
    async def _best_bid_ask(self, symbol: str) -> tuple[Decimal, Decimal] | None:
        book = await self.client.orderbook.get(symbol=symbol, depth=5)
        if not book.available or not book.bids or not book.asks:
            return None
        bid = book.bids[0].price
        ask = book.asks[0].price
        if bid is None or ask is None:
            return None
        return Decimal(bid.format()), Decimal(ask.format())

    def _tick(self, symbol: str) -> Decimal:
        pair = self.pairs_info[symbol]
        return Decimal(str(pair.get("tickSize") or pair.get("tick_size") or "0.01"))

    def _step(self, symbol: str) -> Decimal:
        pair = self.pairs_info[symbol]
        return Decimal(str(pair.get("stepSize") or pair.get("step_size") or "0.00000001"))

    async def _maker_order(self, symbol: str, side: str, qty: Decimal,
                           price: Decimal, cid: str, wait_sec: float = 45.0):
        """Post-only limit order; cancel whatever is unfilled after wait_sec."""
        await self.client.orders.create(
            symbol=symbol, side=side, order_type="limit", tif="gtc",
            qty=fmt(qty), price=fmt(price), post_only=True,
            client_order_id=cid,
        )
        deadline = time.monotonic() + wait_sec
        order = None
        while time.monotonic() < deadline:
            result = await self.client.orders.get(key=ClientOrderId(cid))
            order = result.order
            if order is not None and order.status in TERMINAL:
                return order
            await asyncio.sleep(1.5)
        try:
            await self.client.orders.cancel(key=ClientOrderId(cid))
        except Exception as exc:
            log(f"Maker {symbol} {side} cancel {cid}: {exc}")
        return await self.wait_terminal(cid, timeout=30.0)

    async def maker_test(self) -> None:
        """Measure maker post-only drag on a small volume target.

        Cycles: post-only buy improving best bid by one tick (when the
        spread allows), wait, cancel unfilled; post-only sell improving
        best ask by one tick, wait, cancel unfilled; market-sell any
        remainder so the test ends flat. Only maker fills count toward
        the target; taker cleanup volume is reported separately.
        No claim/convert: this measures drag on the current USDT balance.
        """
        pairs = list(self.cfg.volume_pairs)
        target = self.cfg.volume_target_usd
        start_usdt = await self.available("USDT")
        run_tag = datetime.now(UTC).strftime("%y%m%d%H%M%S")
        budget_min = min(330, max(35, int(target / Decimal("20000")) * 6))
        deadline = time.monotonic() + budget_min * 60
        max_loss = max(Decimal("25"), start_usdt * Decimal("0.01"))
        try:
            rates = await self.client.fees.get_spot_fee_rates()
            for rate in rates.fee_rates:
                if rate.symbol in pairs:
                    log(f"Fee {rate.symbol}: maker={rate.maker_fee_rate_percent}% "
                        f"taker={rate.taker_fee_rate_percent}% vip={rate.vip_tier}")
        except Exception as exc:
            log(f"Fee rates unavailable: {exc}")
        log(f"Maker test: target maker volume=${fmt(target)} pairs={pairs} "
            f"start USDT=${fmt(start_usdt)} max_loss=${fmt(max_loss)} run_tag=m{run_tag}")
        if start_usdt <= 0:
            raise RuntimeError("Maker test: USDT balance is $0.")
        maker_volume = Decimal("0")
        taker_volume = Decimal("0")
        placed_quote = Decimal("0")
        cycle = 0
        stop_reason = "target reached"
        while maker_volume < target:
            if time.monotonic() >= deadline:
                stop_reason = f"{budget_min}min budget exhausted"
                break
            if cycle >= 2000:
                stop_reason = "2000 cycle cap reached"
                break
            usdt = await self.available("USDT")
            if start_usdt - usdt > max_loss:
                stop_reason = f"loss stop: USDT ${fmt(usdt)} vs start ${fmt(start_usdt)}"
                break
            per_pair, _deployed = volume_cycle_plan(usdt, len(pairs))
            if per_pair < Decimal("10"):
                stop_reason = f"USDT ${fmt(usdt)} too small"
                break
            cycle += 1
            # Maker buys in parallel.
            async def maker_buy(symbol: str):
                ba = await self._best_bid_ask(symbol)
                if ba is None:
                    raise RuntimeError(f"{symbol}: orderbook unavailable")
                bid, ask = ba
                tick = self._tick(symbol)
                price = bid + tick if ask - bid > tick else bid
                qty = align_down(per_pair / price, self._step(symbol))
                if qty <= 0:
                    raise RuntimeError(f"{symbol}: qty rounds to 0")
                cid = f"m{run_tag}-{cycle:02d}-{symbol.split('-')[0].lower()}-b"
                order = await self._maker_order(symbol, "buy", qty, price, cid)
                return symbol, price, qty, order
            buys = await asyncio.gather(*(maker_buy(s) for s in pairs),
                                        return_exceptions=True)
            held: list[tuple[str, Decimal, Decimal]] = []
            cycle_maker = Decimal("0")
            for symbol, result in zip(pairs, buys):
                if isinstance(result, BaseException):
                    log(f"Maker cycle {cycle} {symbol} buy failed: {result}")
                    continue
                _sym, price, qty, order = result
                placed_quote += qty * price
                filled = order.cum_quote() if order else Decimal("0")
                net_base = self._net_base_received(order) if order else Decimal("0")
                cycle_maker += filled
                log(f"Maker cycle {cycle} {symbol} buy @{fmt(price)} "
                    f"filled=${fmt(filled)}/${fmt(qty * price)} "
                    f"status={order.status if order else 'unknown'}")
                if net_base > 0:
                    held.append((symbol, net_base, filled))
            # Maker sells in parallel; taker cleanup for remainders.
            async def maker_sell(symbol: str, net_base: Decimal, cost: Decimal):
                base_asset = symbol.split("-", 1)[0]
                available_base = await self.wait_available(base_asset, net_base,
                                                           timeout=30.0, interval=1.0)
                qty = align_down(min(net_base, available_base), self._step(symbol))
                if qty <= 0:
                    return symbol, Decimal("0"), Decimal("0"), net_base, cost
                ba = await self._best_bid_ask(symbol)
                if ba is None:
                    raise RuntimeError(f"{symbol}: orderbook unavailable")
                bid, ask = ba
                tick = self._tick(symbol)
                price = ask - tick if ask - bid > tick else ask
                cid = f"m{run_tag}-{cycle:02d}-{symbol.split('-')[0].lower()}-s"
                order = await self._maker_order(symbol, "sell", qty, price, cid)
                filled = order.cum_quote() if order else Decimal("0")
                sold_qty = (order.cum_qty.as_decimal()
                            if order is not None and order.cum_qty is not None
                            else Decimal("0"))
                log(f"Maker cycle {cycle} {symbol} sell @{fmt(price)} "
                    f"filled=${fmt(filled)} status={order.status if order else 'unknown'}")
                remainder = qty - sold_qty
                taker_filled = Decimal("0")
                if remainder > 0:
                    taker_filled, _sold = await self._volume_sell(
                        symbol, remainder, cid + "-t")
                    log(f"Maker cycle {cycle} {symbol} taker cleanup "
                        f"sold remainder for ${fmt(taker_filled)}")
                    remainder = Decimal("0")
                return symbol, filled, taker_filled, remainder, cost
            sells = await asyncio.gather(
                *(maker_sell(s, q, c) for s, q, c in held),
                return_exceptions=True)
            for result in sells:
                if isinstance(result, BaseException):
                    log(f"Maker cycle {cycle} sell failed: {result} (base may stay held)")
                    continue
                _sym, filled, taker_filled, _rem, _cost = result
                cycle_maker += filled
                taker_volume += taker_filled
            maker_volume += cycle_maker
            usdt_after = await self.available("USDT")
            log(f"Maker cycle {cycle}: maker volume=${fmt(cycle_maker)} "
                f"cumulative=${fmt(maker_volume)}/${fmt(target)} "
                f"USDT=${fmt(usdt_after)} (start ${fmt(start_usdt)})")
            if cycle_maker <= 0:
                stop_reason = "zero maker fills in a full cycle; book flow too thin"
                break
        end_usdt = await self.available("USDT")
        drag = start_usdt - end_usdt
        drag_pct = (drag / maker_volume * 100) if maker_volume > 0 else Decimal("0")
        fill_rate = (maker_volume / (placed_quote * 2) * 100) if placed_quote > 0 else Decimal("0")
        log(f"Maker test done: {stop_reason}. cycles={cycle} "
            f"maker_volume=${fmt(maker_volume)} taker_cleanup=${fmt(taker_volume)} "
            f"USDT start=${fmt(start_usdt)} end=${fmt(end_usdt)} "
            f"drag=${fmt(drag)} drag_pct={fmt(drag_pct)}% of maker volume "
            f"approx_fill_rate={fmt(fill_rate)}%")

    async def trade_batch(self, states: list[PairState]) -> None:
        pending = [s for s in states if not s.sold]
        for round_no in range(1, self.cfg.max_rounds + 1):
            active = [s for s in pending if s.filled_quote < self.cfg.target_usd]
            if not active:
                break
            usdt = await self.available("USDT")
            needed = self.cfg.buy_usd * len(active)
            log(
                f"Round {round_no}: buying {len(active)} pair(s) x ${fmt(self.cfg.buy_usd)} "
                f"(USDT available ${fmt(usdt)}, needed this round ${fmt(needed)})"
            )
            if not self.cfg.dry_run and usdt < needed:
                held = [s for s in active if s.net_base > 0]
                if held:
                    # Capital cannot hold every pair to target: sell what is
                    # held, recycle the USDT, and keep buying the same pairs
                    # until cumulative fills reach the target.
                    log(
                        f"USDT ${fmt(usdt)} < ${fmt(needed)} needed; recycling capital "
                        f"by selling held {[s.symbol for s in held]} first"
                    )
                    for state in held:
                        await self.market_sell_all(state, final=False)
                    usdt = await self.available("USDT")
                    log(f"After recycle-sell: USDT available ${fmt(usdt)}")
                if usdt < needed:
                    raise RuntimeError(
                        f"Insufficient USDT: available ${fmt(usdt)}, need ${fmt(needed)} this round. "
                        "Claim more daily rewards or top up testnet USDT, then re-run "
                        "(today's progress is recovered from order history)."
                    )
            for state in active:
                await self.market_buy(state)
            still = [s for s in pending if s.filled_quote < self.cfg.target_usd]
            if still and round_no < self.cfg.max_rounds:
                log(f"Waiting {self.cfg.interval_sec}s before next buy round...")
                await asyncio.sleep(self.cfg.interval_sec)
        unfinished = [s.symbol for s in pending if s.filled_quote < self.cfg.target_usd]
        if unfinished:
            raise RuntimeError(f"Pairs did not reach target after {self.cfg.max_rounds} rounds: {unfinished}")
        for state in pending:
            await self.market_sell_all(state)

    async def run(self, mode: str) -> None:
        if mode == "volume" and self.cfg.dry_run:
            # No API access needed: plan from BOT_DRY_RUN_USDT assumption.
            self.volume_dry_run_plan()
            return
        await self.load_catalog()
        log(
            f"Pairs={list(self.cfg.pairs)} buy=${fmt(self.cfg.buy_usd)} "
            f"target=${fmt(self.cfg.target_usd)}/pair interval={self.cfg.interval_sec}s "
            f"dry_run={self.cfg.dry_run} mode={mode}"
        )
        if mode == "check":
            status = await self.client.daily_claims.get_status()
            log(f"Daily claim state={status.state} reset_at={status.reset_at}")
            log(f"USDT available=${fmt(await self.available('USDT'))}")
            await self.rebuild_state()
            log("Check OK: API key, pairs and balances are readable. No orders placed.")
            return
        if mode == "convert":
            await self.convert_all_to_usdt()
            return
        if mode == "maker-test":
            if self.cfg.dry_run:
                log("DRY RUN maker-test: would post-only buy/sell cycles "
                    f"to maker volume ${fmt(self.cfg.volume_target_usd)}; no orders.")
                return
            await self.maker_test()
            return
        await self.claim_daily()
        if mode == "claim":
            return
        # Swap every reward/other asset into USDT so trading capital is max.
        await self.convert_all_to_usdt()
        if mode == "volume":
            await self.volume_loop()
            return
        states = await self.rebuild_state()
        remaining = [states[s] for s in self.cfg.pairs if not states[s].sold]
        if not remaining:
            log("All 5 pairs already completed today. Nothing to do.")
            return
        usdt = await self.available("USDT")
        width = parallel_width(usdt, self.cfg.target_usd, len(remaining))
        log(
            f"USDT available=${fmt(usdt)} -> running {width} pair(s) in parallel "
            f"({len(remaining)} pair(s) remaining)"
        )
        for start in range(0, len(remaining), width):
            batch = remaining[start : start + width]
            log(f"Batch: {[s.symbol for s in batch]}")
            await self.trade_batch(batch)
            if start + width < len(remaining):
                usdt = await self.available("USDT")
                log(f"Batch done. USDT available now ${fmt(usdt)} (sell proceeds recycled)")
        log("Done: daily claim + 5 pairs bought to target and sold.")


def make_client() -> AsyncPolyester:
    key_id = os.getenv("POLYESTER_API_KEY_ID", "").strip()
    private_key = os.getenv("POLYESTER_API_PRIVATE_KEY", "").strip()
    account_id = os.getenv("POLYESTER_ACCOUNT_ID", "").strip()
    if not key_id or not private_key:
        raise SystemExit(
            "Missing POLYESTER_API_KEY_ID / POLYESTER_API_PRIVATE_KEY. "
            "Create a Main Account API key at testnet.polyester.com and store both "
            "as GitHub Actions secrets (never commit them)."
        )
    kwargs: dict = {
        "environment": POLYESTER_TESTNET_ENVIRONMENT,
        "api_key_id": key_id,
        "api_private_key": private_key,
        "timeout": 30.0,
    }
    if account_id:
        kwargs["default_account_id"] = account_id
    return AsyncPolyester(**kwargs)


async def amain() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--mode",
        choices=["run", "check", "claim", "convert", "volume", "maker-test"],
        default="run",
        help="run=claim+convert+trade (default), check=read-only, claim=claim only, "
        "convert=sell all to USDT, volume=claim+convert+round-trip cycles to volume target, "
        "maker-test=post-only maker drag test to volume target",
    )
    args = parser.parse_args()
    cfg = Config.from_env()
    if args.mode == "volume" and cfg.dry_run:
        # Plan only; no credentials or API access required.
        bot = Bot(None, cfg, day_tag())  # type: ignore[arg-type]
        await bot.run(args.mode)
        return 0
    async with make_client() as client:
        bot = Bot(client, cfg, day_tag())
        await bot.run(args.mode)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(amain()))
    except KeyboardInterrupt:
        sys.exit(130)
