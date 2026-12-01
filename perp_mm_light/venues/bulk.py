from __future__ import annotations

import asyncio
import json
import time
import aiohttp
import websockets

from marketdata.recorder import VenueStats
from marketdata.schema import PriceLevel, UnifiedTickEvent
from venues.base import EventCallback, VenueAdapter


class BulkPublicAdapter(VenueAdapter):
    """
    BULK 公开行情适配器（附录 A.2 / A.5 / A.8）：
    - 仅走公开 REST + WS，严禁签名与私有订阅
    - REST 时间戳按字段区分：l2/ticker 为纳秒，stats 为毫秒
    - WS 时间戳单位未核实，原始值记入 raw_json 并在报告标明
    - 成交主动方向未核实前 aggressor_side 严格设为 None
    """

    def __init__(
        self,
        symbol_map: dict[str, str],
        stats: VenueStats,
        rest_base: str = "https://mainnet-api1.bulk.trade/api/v1",
        ws_base: str = "wss://mainnet-ws1.bulk.trade",
        rest_poll_interval_sec: float = 2.0,
    ) -> None:
        super().__init__("bulk", symbol_map, stats)
        self.rest_base = rest_base.rstrip("/")
        self.ws_base = ws_base.rstrip("/")
        self.rest_poll_interval_sec = rest_poll_interval_sec
        self.stats.notes.append(
            "audit_status=INCONCLUSIVE; REST l2/ticker=ns, stats=ms; WS ts unit & trade side unverified"
        )

    def parse_rest_l2(self, internal_sym: str, payload: dict, local_recv_ts_ns: int) -> UnifiedTickEvent:
        # 已核事实：REST l2 时间戳为纳秒
        raw_ts = payload.get("timestamp") or payload.get("ts")
        exchange_ts_ns = int(raw_ts) if raw_ts is not None else None
        bids = [PriceLevel(float(x[0]), float(x[1])) for x in payload.get("bids", [])[:10]]
        asks = [PriceLevel(float(x[0]), float(x[1])) for x in payload.get("asks", [])[:10]]
        return UnifiedTickEvent(
            event_type="book_snapshot",
            venue=self.venue_name,
            symbol=internal_sym,
            exchange_ts_ns=exchange_ts_ns,
            local_recv_ts_ns=local_recv_ts_ns,
            raw_channel="rest:/l2book",
            bids=bids,
            asks=asks,
            depth=max(len(bids), len(asks)),
            is_snapshot=True,
            raw_json=json.dumps(payload),
        )

    def parse_rest_stats(self, internal_sym: str, payload: dict, local_recv_ts_ns: int) -> UnifiedTickEvent:
        # 已核事实：REST stats 时间戳为毫秒 -> 乘 1_000_000 转为纳秒
        raw_ts_ms = payload.get("timestamp") or payload.get("ts")
        exchange_ts_ns = int(raw_ts_ms) * 1_000_000 if raw_ts_ms is not None else None
        fr = payload.get("fundingRate")
        mp = payload.get("markPrice")
        return UnifiedTickEvent(
            event_type="mark_ctx",
            venue=self.venue_name,
            symbol=internal_sym,
            exchange_ts_ns=exchange_ts_ns,
            local_recv_ts_ns=local_recv_ts_ns,
            raw_channel="rest:/stats",
            mark_px=float(mp) if mp is not None else None,
            funding_rate=float(fr) if fr is not None else None,
            raw_json=json.dumps(payload),
        )

    async def _poll_rest(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        timeout = aiohttp.ClientTimeout(total=8)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            while not stop_event.is_set():
                for internal_sym, venue_sym in self.symbol_map.items():
                    try:
                        async with session.get(f"{self.rest_base}/l2book", params={"symbol": venue_sym}) as r:
                            recv_ns = time.time_ns()
                            if r.status == 200:
                                data = await r.json()
                                await on_event(self.parse_rest_l2(internal_sym, data, recv_ns))
                            else:
                                self.stats.probe_failures.append(f"REST /l2book HTTP {r.status}")
                    except Exception as exc:
                        self.stats.probe_failures.append(f"REST /l2book err: {type(exc).__name__}")
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=self.rest_poll_interval_sec)
                except asyncio.TimeoutError:
                    pass

    async def _consume_ws(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                async with websockets.connect(self.ws_base, ping_interval=20, ping_timeout=10) as ws:
                    for venue_sym in self.symbol_map.values():
                        await ws.send(json.dumps({"op": "subscribe", "channel": "l2", "symbol": venue_sym}))
                        await ws.send(json.dumps({"op": "subscribe", "channel": "trades", "symbol": venue_sym}))
                    async for raw in ws:
                        recv_ns = time.time_ns()
                        if stop_event.is_set():
                            break
                        msg = json.loads(raw)
                        venue_sym = msg.get("symbol") or ""
                        internal_sym = self.reverse_symbol_map.get(venue_sym)
                        if not internal_sym:
                            continue
                        ch = msg.get("channel", "")
                        if ch == "trades":
                            for t in msg.get("data", []):
                                await on_event(
                                    UnifiedTickEvent(
                                        event_type="trade",
                                        venue=self.venue_name,
                                        symbol=internal_sym,
                                        exchange_ts_ns=None,  # WS 时间戳单位未核实前不强转
                                        local_recv_ts_ns=recv_ns,
                                        raw_channel="ws:trades",
                                        px=float(t["price"]),
                                        sz=float(t["size"]),
                                        aggressor_side=None,  # 未核实前禁止猜测
                                        raw_json=json.dumps(t),
                                    )
                                )
            except Exception as exc:
                if stop_event.is_set():
                    break
                self.stats.disconnect_count += 1
                self.stats.notes.append(f"BULK WS reconnect: {type(exc).__name__}")
                await asyncio.sleep(2.0)

    async def run(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        await asyncio.gather(
            self._poll_rest(on_event, stop_event),
            self._consume_ws(on_event, stop_event),
        )