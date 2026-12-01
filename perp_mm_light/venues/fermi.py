from __future__ import annotations

import asyncio
import json
import time
import aiohttp

from marketdata.recorder import VenueStats
from marketdata.schema import PriceLevel, UnifiedTickEvent
from venues.base import EventCallback, VenueAdapter


class FermiPublicAdapter(VenueAdapter):
    """
    Fermi 公开行情适配器（附录 A.2 / A.8）：
    - 仅走 HTTP + SSE，严禁臆造 WebSocket 客户端
    - FillLogV3 主动方向未核实前 aggressor_side 严格设为 None
    - 缺失时间戳设为 None，严禁填 0；TLS/500 失败记录进 stats.probe_failures
    """

    def __init__(
        self,
        symbol_map: dict[str, str],
        stats: VenueStats,
        http_base: str = "https://harness.fermi.exchange",
    ) -> None:
        super().__init__("fermi", symbol_map, stats)
        self.http_base = http_base.rstrip("/")
        self.stats.notes.append("audit_status=INCONCLUSIVE; FillLogV3 aggressor_side unverified -> null")

    def parse_sse_payload(self, event_name: str, raw_data: str, local_recv_ts_ns: int) -> list[UnifiedTickEvent]:
        data = json.loads(raw_data)
        raw_sym = data.get("market") or data.get("symbol") or ""
        internal_sym = self.reverse_symbol_map.get(raw_sym)
        if not internal_sym:
            return []

        raw_ts = data.get("timestamp_ns") or data.get("ts_ns")
        exchange_ts_ns = int(raw_ts) if raw_ts is not None else None

        if event_name in ("Snapshot", "BookSideUpdate"):
            bids = [PriceLevel(float(x[0]), float(x[1])) for x in data.get("bids", [])]
            asks = [PriceLevel(float(x[0]), float(x[1])) for x in data.get("asks", [])]
            return [
                UnifiedTickEvent(
                    event_type="book_snapshot" if event_name == "Snapshot" else "book_delta",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=exchange_ts_ns,
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel=f"sse:{event_name}",
                    bids=bids,
                    asks=asks,
                    depth=max(len(bids), len(asks)),
                    is_snapshot=(event_name == "Snapshot"),
                    raw_json=raw_data,
                )
            ]

        if event_name == "FillLogV3":
            return [
                UnifiedTickEvent(
                    event_type="trade",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=exchange_ts_ns,
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel="sse:FillLogV3",
                    px=float(data["price"]) if data.get("price") is not None else None,
                    sz=float(data["size"]) if data.get("size") is not None else None,
                    aggressor_side=None,  # 未核实前禁止猜测
                    trade_id=str(data["fill_id"]) if data.get("fill_id") is not None else None,
                    is_aggregate=False,
                    raw_json=raw_data,
                )
            ]
        return []

    async def run(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        sse_url = f"{self.http_base}/streams"
        timeout = aiohttp.ClientTimeout(total=None, connect=10, sock_read=30)
        while not stop_event.is_set():
            try:
                async with aiohttp.ClientSession(timeout=timeout) as session:
                    async with session.get(sse_url, headers={"Accept": "text/event-stream"}) as resp:
                        if resp.status != 200:
                            msg = f"HTTP {resp.status} on {sse_url}"
                            self.stats.probe_failures.append(msg)
                            self.stats.disconnect_count += 1
                            await asyncio.sleep(5.0)
                            continue

                        current_event = "message"
                        while not stop_event.is_set():
                            line_bytes = await resp.content.readline()
                            if not line_bytes:
                                break
                            line = line_bytes.decode("utf-8", errors="replace").strip()
                            if line.startswith("event:"):
                                current_event = line[6:].strip()
                            elif line.startswith("data:"):
                                recv_ns = time.time_ns()
                                for ev in self.parse_sse_payload(current_event, line[5:].strip(), recv_ns):
                                    await on_event(ev)
            except Exception as exc:
                if stop_event.is_set():
                    break
                self.stats.disconnect_count += 1
                self.stats.probe_failures.append(f"SSE error: {type(exc).__name__}: {exc}")
                await asyncio.sleep(5.0)