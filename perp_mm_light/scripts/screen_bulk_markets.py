#!/usr/bin/env python3
"""
Read-only BULK market screener.
Prints all TRADING markets sorted by 24h quote volume with tick size, 1-tick bps,
live spread bps, top-1 depth, and minNotional. Also prints ready-to-paste YAML symbol_map.
"""
from __future__ import annotations

import asyncio
from typing import Any
import aiohttp

BASE = "https://mainnet-api1.bulk.trade/api/v1"


def _px_sz(item: Any) -> tuple[float, float]:
    if isinstance(item, dict):
        return float(item.get("px", item.get("price"))), float(item.get("sz", item.get("size")))
    return float(item[0]), float(item[1])


async def main() -> None:
    timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=timeout) as s:
        async with s.get(f"{BASE}/exchangeInfo") as r:
            if r.status != 200:
                raise RuntimeError(f"/exchangeInfo HTTP {r.status}: {await r.text()}")
            markets = await r.json()

        rows = []
        for m in markets:
            sym = m.get("symbol")
            if not sym or str(m.get("status", "")).upper() != "TRADING":
                continue

            tick = m.get("tickSize")
            min_not = m.get("minNotional")
            category = m.get("category") or m.get("marketType") or m.get("assetClass") or "-"

            vol24h = 0.0
            try:
                async with s.get(f"{BASE}/ticker/{sym}") as r:
                    if r.status == 200:
                        tk = await r.json()
                        for k in ("quoteVolume", "quoteVolume24h", "volume24h", "volume"):
                            if tk.get(k) is not None:
                                vol24h = float(tk[k])
                                break
            except Exception:
                pass
            await asyncio.sleep(0.25)

            spread_bps, tick_bps, top1_usd = None, None, None
            try:
                async with s.get(f"{BASE}/l2book", params={"type": "l2book", "coin": sym, "nlevels": 5}) as r:
                    if r.status == 200:
                        ob = await r.json()
                        levels = ob.get("levels", [[], []])
                        if len(levels) == 2 and levels[0] and levels[1]:
                            bb_px, bb_sz = max((_px_sz(x) for x in levels[0]), key=lambda t: t[0])
                            ba_px, ba_sz = min((_px_sz(x) for x in levels[1]), key=lambda t: t[0])
                            if bb_px > 0 and ba_px >= bb_px:
                                mid = 0.5 * (bb_px + ba_px)
                                spread_bps = (ba_px - bb_px) / mid * 1e4
                                tick_bps = (float(tick) / mid * 1e4) if tick else None
                                top1_usd = bb_px * bb_sz + ba_px * ba_sz
            except Exception:
                pass
            await asyncio.sleep(0.25)

            rows.append((sym, str(category), vol24h, tick, tick_bps, spread_bps, top1_usd, min_not))

        rows.sort(key=lambda x: x[2], reverse=True)
        print(f"{'SYMBOL':<14} {'CAT':<10} {'VOL24H($)':>13} {'TICK':>8} {'1TK(bps)':>9} {'SPD(bps)':>9} {'TOP1($)':>11} {'MIN($)':>7}")
        print("-" * 88)
        for sym, cat, vol, tk, tb, sp, d1, mn in rows:
            tb_s = f"{tb:.3f}" if tb is not None else "N/A"
            sp_s = f"{sp:.3f}" if sp is not None else "N/A"
            d1_s = f"{d1:,.0f}" if d1 is not None else "N/A"
            print(f"{sym:<14} {cat:<10} {vol:>13,.0f} {str(tk):>8} {tb_s:>9} {sp_s:>9} {d1_s:>11} {str(mn):>7}")

        print("\n# Candidate symbol_map entries (copy desired TradFi lines into configs/bulk_tradfi.yaml):")
        for sym, *_ in rows:
            internal = f"{sym}-PERP" if not sym.endswith("-PERP") else sym
            print(f'      {internal}: "{sym}"')


if __name__ == "__main__":
    asyncio.run(main())
