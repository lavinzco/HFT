from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Optional

import websockets

from marketdata.recorder import VenueStats
from marketdata.schema import PriceLevel, UnifiedTickEvent
from venues.base import EventCallback, VenueAdapter
from venues.hyperliquid import normalize_hl_aggressor

DEFAULT_HL_MAINNET_WS = "wss://api.hyperliquid.xyz/ws"


def _parse_hl_level(item: Any) -> Optional[PriceLevel]:
    if not isinstance(item, dict):
        return None
    px = item.get("px")
    sz = item.get("sz")
    if px is None or sz is None:
        return None
    n_ord = item.get("n")
    return PriceLevel(
        px=float(px),
        sz=float(sz),
        n_orders=int(n_ord) if n_ord is not None else None,
    )


def _ms_to_ns(raw_ms: Any) -> Optional[int]:
    if raw_ms is None:
        return None
    try:
        v = int(raw_ms)
    except (TypeError, ValueError):
        return None
    if v <= 0:
        return None
    if 10**11 < v < 10**15:
        return v * 1_000_000
    if v > 10**16:
        return v
    return None


class HyperliquidHip3Adapter(VenueAdapter):
    """
    Hyperliquid HIP-3 Builder DEX（如 xyz）公开行情适配器：
    - 仅订阅公开频道：bbo（逐块低延迟一档）、trades、activeAssetCtx，可选 l2Book（>=0.5s 快照）
    - 不保存 raw_json（避免落盘 trades.users 地址并降低磁盘占用）
    - activeAssetCtx 无交易所时间戳，按契约严格写 exchange_ts_ns=None
    """

    def __init__(
        self,
        symbol_map: dict[str, str],
        stats: VenueStats,
        dex: str = "xyz",
        venue_name: Optional[str] = None,
        ws_base: str = DEFAULT_HL_MAINNET_WS,
        subscribe_l2_book: bool = False,
        max_l2_levels: int = 10,
        heartbeat_sec: float = 25.0,
    ) -> None:
        resolved_venue = venue_name or f"hyperliquid_hip3_{dex}"
        super().__init__(resolved_venue, symbol_map, stats)
        self.dex = dex
        self.ws_base = ws_base
        self.subscribe_l2_book = subscribe_l2_book
        self.max_l2_levels = max_l2_levels
        self.heartbeat_sec = heartbeat_sec

        prefix = f"{dex}:"
        for internal_sym, coin in symbol_map.items():
            if not coin.startswith(prefix):
                raise ValueError(
                    f"HIP-3 symbol for dex='{dex}' must start with '{prefix}', got {internal_sym}->{coin}"
                )

        self.stats.add_note_once(
            f"hip3_dex={dex}; streams=bbo,trades,activeAssetCtx"
            + (",l2Book" if subscribe_l2_book else "")
        )

    def parse_message(self, raw_text: str, local_recv_ts_ns: int) -> list[UnifiedTickEvent]:
        if not raw_text or not raw_text.startswith("{"):
            return []
        msg = json.loads(raw_text)
        channel = str(msg.get("channel") or "")
        data = msg.get("data")

        if channel in ("subscriptionResponse", "pong"):
            return []
        if channel == "error":
            self.stats.record_failure(f"ws_error:{str(data)[:120]}")
            return []

        if channel == "bbo" and isinstance(data, dict):
            coin = str(data.get("coin") or "")
            internal_sym = self.reverse_symbol_map.get(coin)
            if not internal_sym:
                return []
            bbo = data.get("bbo")
            if not isinstance(bbo, list) or len(bbo) != 2:
                return []
            bid_lv = _parse_hl_level(bbo[0])
            ask_lv = _parse_hl_level(bbo[1])
            bids = [bid_lv] if bid_lv is not None else []
            asks = [ask_lv] if ask_lv is not None else []
            return [
                UnifiedTickEvent(
                    event_type="book_snapshot",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=_ms_to_ns(data.get("time")),
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel="ws:bbo",
                    bids=bids,
                    asks=asks,
                    depth=max(len(bids), len(asks)),
                    is_snapshot=True,
                    raw_json=None,
                )
            ]

        if channel == "l2Book" and isinstance(data, dict):
            coin = str(data.get("coin") or "")
            internal_sym = self.reverse_symbol_map.get(coin)
            if not internal_sym:
                return []
            levels = data.get("levels")
            if not isinstance(levels, list) or len(levels) != 2:
                return []
            bids = [lv for x in (levels[0] or [])[: self.max_l2_levels] if (lv := _parse_hl_level(x)) is not None]
            asks = [lv for x in (levels[1] or [])[: self.max_l2_levels] if (lv := _parse_hl_level(x)) is not None]
            return [
                UnifiedTickEvent(
                    event_type="book_snapshot",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=_ms_to_ns(data.get("time")),
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel="ws:l2Book",
                    bids=bids,
                    asks=asks,
                    depth=max(len(bids), len(asks)),
                    is_snapshot=True,
                    raw_json=None,
                )
            ]

        if channel == "trades" and isinstance(data, list):
            events: list[UnifiedTickEvent] = []
            for t in data:
                if not isinstance(t, dict):
                    continue
                coin = str(t.get("coin") or "")
                internal_sym = self.reverse_symbol_map.get(coin)
                if not internal_sym:
                    continue
                px = t.get("px")
                sz = t.get("sz")
                if px is None or sz is None:
                    continue
                ex_ns = _ms_to_ns(t.get("time"))
                side_raw = str(t.get("side") or "")
                aggressor = normalize_hl_aggressor(side_raw) if side_raw in ("B", "A") else None
                events.append(
                    UnifiedTickEvent(
                        event_type="trade",
                        venue=self.venue_name,
                        symbol=internal_sym,
                        exchange_ts_ns=ex_ns,
                        local_recv_ts_ns=local_recv_ts_ns,
                        raw_channel="ws:trades",
                        px=float(px),
                        sz=float(sz),
                        aggressor_side=aggressor,
                        trade_id=str(t["tid"]) if t.get("tid") is not None else None,
                        is_aggregate=False,
                        trade_ts_ns=ex_ns,
                        raw_json=None,
                    )
                )
            return events

        if channel == "activeAssetCtx" and isinstance(data, dict):
            coin = str(data.get("coin") or "")
            internal_sym = self.reverse_symbol_map.get(coin)
            ctx = data.get("ctx")
            if not internal_sym or not isinstance(ctx, dict):
                return []
            mp = ctx.get("markPx")
            mid = ctx.get("midPx")
            fr = ctx.get("funding")
            oi = ctx.get("openInterest")
            return [
                UnifiedTickEvent(
                    event_type="mark_ctx",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=None,  # activeAssetCtx 无交易所时间字段，严禁填 0
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel="ws:activeAssetCtx",
                    mark_px=float(mp) if mp is not None else None,
                    mid_px=float(mid) if mid is not None else None,
                    funding_rate=float(fr) if fr is not None else None,
                    open_interest=float(oi) if oi is not None else None,
                    raw_json=None,
                )
            ]

        return []

    async def _heartbeat_loop(self, ws: Any, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=self.heartbeat_sec)
            except asyncio.TimeoutError:
                await ws.send(json.dumps({"method": "ping"}))

    async def run(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        last_disconnect_ns: Optional[int] = None
        while not stop_event.is_set():
            hb_task: Optional[asyncio.Task[None]] = None
            try:
                async with websockets.connect(self.ws_base, ping_interval=20, ping_timeout=10) as ws:
                    if last_disconnect_ns is not None:
                        gap_ms = (time.time_ns() - last_disconnect_ns) / 1_000_000.0
                        self.stats.gap_estimates_ms.append(round(gap_ms, 2))
                        last_disconnect_ns = None

                    for coin in self.symbol_map.values():
                        subs = [
                            {"type": "bbo", "coin": coin},
                            {"type": "trades", "coin": coin},
                            {"type": "activeAssetCtx", "coin": coin},
                        ]
                        if self.subscribe_l2_book:
                            subs.append({"type": "l2Book", "coin": coin})
                        for sub in subs:
                            await ws.send(json.dumps({"method": "subscribe", "subscription": sub}))

                    hb_task = asyncio.create_task(self._heartbeat_loop(ws, stop_event))
                    async for raw in ws:
                        recv_ns = time.time_ns()
                        if stop_event.is_set():
                            break
                        for ev in self.parse_message(raw, recv_ns):
                            await on_event(ev)
            except Exception as exc:
                if stop_event.is_set():
                    break
                self.stats.disconnect_count += 1
                last_disconnect_ns = time.time_ns()
                self.stats.record_failure(f"WS reconnect: {type(exc).__name__}")
                await asyncio.sleep(2.0)
            finally:
                if hb_task is not None:
                    hb_task.cancel()
                    await asyncio.gather(hb_task, return_exceptions=True)
