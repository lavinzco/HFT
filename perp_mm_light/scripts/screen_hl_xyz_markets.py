#!/usr/bin/env python3
"""Read-only screener for Hyperliquid HIP-3 `xyz` DEX markets."""
from __future__ import annotations

import asyncio
import aiohttp

INFO_URL = "https://api.hyperliquid.xyz/info"
FOCUS_PREFIXES = ("MU", "SNDK", "TSLA", "AAPL", "SP500", "US500", "XYZ100", "NVDA", "QQQ")


async def main() -> None:
    payload = {"type": "metaAndAssetCtxs", "dex": "xyz"}
    timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.post(INFO_URL, json=payload) as resp:
            if resp.status != 200:
                raise RuntimeError(f"HTTP {resp.status}: {await resp.text()}")
            data = await resp.json()

    meta, ctxs = data[0], data[1]
    universe = meta.get("universe", [])
    rows = []
    for asset, ctx in zip(universe, ctxs):
        name = str(asset.get("name", ""))
        vol = float(ctx.get("dayNtlVlm") or 0.0)
        mark = float(ctx.get("markPx") or 0.0)
        oracle = float(ctx.get("oraclePx") or 0.0)
        oi_coin = float(ctx.get("openInterest") or 0.0)
        oi_usd = oi_coin * mark
        fr = float(ctx.get("funding") or 0.0)
        rows.append((name, vol, oi_usd, mark, oracle, fr, asset.get("maxLeverage")))

    rows.sort(key=lambda x: x[1], reverse=True)
    print(f"{'COIN':<16} {'VOL24H($)':>14} {'OI($)':>13} {'MARK':>10} {'ORACLE':>10} {'FUNDING/h':>11} {'MAXLEV':>6}")
    print("-" * 86)
    for name, vol, oi_usd, mark, oracle, fr, lev in rows[:30]:
        print(f"{name:<16} {vol:>14,.0f} {oi_usd:>13,.0f} {mark:>10.3f} {oracle:>10.3f} {fr:>11.6f} {str(lev):>6}")

    print("\n# Focus targets matched in xyz:")
    for name, vol, oi_usd, mark, *_ in rows:
        base = name.split(":", 1)[-1].upper()
        if base in FOCUS_PREFIXES or "500" in base or "100" in base:
            print(f"  {name:<16} vol24h=${vol:>13,.0f}  oi=${oi_usd:>12,.0f}  mark={mark:.3f}")


if __name__ == "__main__":
    asyncio.run(main())
