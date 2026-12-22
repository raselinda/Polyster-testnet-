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
import os
import sys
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

    @classmethod
    def from_env(cls) -> "Config":
        pairs_raw = os.getenv("BOT_PAIRS", "").strip()
        pairs = (
            tuple(p.strip().upper() for p in pairs_raw.split(",") if p.strip())
            if pairs_raw
            else DEFAULT_PAIRS
        )
        cfg = cls(
            pairs=pairs,
            buy_usd=env_decimal("BOT_BUY_USD", "50"),
            target_usd=env_decimal("BOT_TARGET_USD", "500"),
            interval_sec=env_int("BOT_INTERVAL_SEC", 300),
            max_rounds=env_int("BOT_MAX_ROUNDS", 20),
            dry_run=os.getenv("BOT_DRY_RUN", "").strip().lower() in {"1", "true", "yes"},
        )
        if len(cfg.pairs) != 5:
            raise SystemExit(f"BOT_PAIRS must list exactly 5 pairs, got {cfg.pairs}")
        if cfg.buy_usd < Decimal("50"):
            raise SystemExit("BOT_BUY_USD must be at least 50 (minimum buy per instruction)")
        if cfg.target_usd < cfg.buy_usd:
            raise SystemExit("BOT_TARGET_USD must be >= BOT_BUY_USD")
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
        await self.claim_daily()
        if mode == "claim":
            return
        # Swap every reward/other asset into USDT so trading capital is max.
        await self.convert_all_to_usdt()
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
        choices=["run", "check", "claim", "convert"],
        default="run",
        help="run=claim+convert+trade (default), check=read-only, claim=claim only, convert=sell all to USDT",
    )
    args = parser.parse_args()
    cfg = Config.from_env()
    async with make_client() as client:
        bot = Bot(client, cfg, day_tag())
        await bot.run(args.mode)
    return 0


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(amain()))
    except KeyboardInterrupt:
        sys.exit(130)
