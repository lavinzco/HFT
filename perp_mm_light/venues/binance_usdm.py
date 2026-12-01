from __future__ import annotations

import asyncio
import json
import time
from urllib.parse import urlparse

import websockets

from marketdata.recorder import VenueStats
from marketdata.schema import AggressorSide, PriceLevel, UnifiedTickEvent
from venues.base import EventCallback, VenueAdapter


def normalize_binance_aggressor(is_buyer_maker: bool) -> AggressorSide:
    """Binance aggTrade.m: m=True 表示买方为 Maker -> 主动方为 sell。"""
    return "sell" if is_buyer_maker else "buy"


def validate_binance_endpoint(url: str) -> None:
    """A6 静态检查：拒绝已停用的旧 /ws 或 /stream 路径及私有路径，强制使用 /public 或 /market。"""
    parsed = urlparse(url)
    if parsed.scheme != "wss" or parsed.netloc != "fstream.binance.com":
        raise ValueError(f"Unexpected Binance host: {url}")
    if not (parsed.path.startswith("/public") or parsed.path.startswith("/market")):
        raise ValueError(f"Legacy or unauthorized Binance endpoint rejected: {url}")


class BinanceUsdmAdapter(VenueAdapter):
    """Binance USDT-M 公开行情适配器（双连接：/public 深度 + /market 成交与标记价）。"""

    def __init__(
        self,
        symbol_map: dict[str, str],
        stats: VenueStats,
        ws_public_base: str = "wss://fstream.binance.com/public",
        ws_market_base: str = "wss://fstream.binance.com/market",
    ) -> None:
        super().__init__("binance_usdm", symbol_map, stats)
        validate_binance_endpoint(ws_public_base)
        validate_binance_endpoint(ws_market_base)
        self.ws_public_base = ws_public_base.rstrip("/")
        self.ws_market_base = ws_market_base.rstrip("/")

    def parse_message(self, raw_text: str, local_recv_ts_ns: int) -> list[UnifiedTickEvent]:
        payload = json.loads(raw_text)
        stream = payload.get("stream", "")
        data = payload.get("data", payload)
        etype = data.get("e")
        raw_sym = (data.get("s") or "").lower()
        internal_sym = self.reverse_symbol_map.get(raw_sym)
        if not internal_sym:
            return []

        ex_ms = data.get("E")
        exchange_ts_ns = int(ex_ms) * 1_000_000 if ex_ms is not None else None

        if etype == "depthUpdate":
            bids = [PriceLevel(float(p), float(q)) for p, q in data.get("b", [])]
            asks = [PriceLevel(float(p), float(q)) for p, q in data.get("a", [])]
            return [
                UnifiedTickEvent(
                    event_type="book_snapshot",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=exchange_ts_ns,
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel=stream,
                    bids=bids,
                    asks=asks,
                    depth=max(len(bids), len(asks)),
                    is_snapshot=True,
                )
            ]

        if etype == "aggTrade":
            t_ms = data.get("T")
            trade_ts_ns = int(t_ms) * 1_000_000 if t_ms is not None else None
            return [
                UnifiedTickEvent(
                    event_type="trade",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=exchange_ts_ns,
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel=stream,
                    px=float(data["p"]),
                    sz=float(data["q"]),
                    aggressor_side=normalize_binance_aggressor(bool(data["m"])),
                    trade_id=str(data["a"]) if data.get("a") is not None else None,
                    is_aggregate=True,
                    trade_ts_ns=trade_ts_ns,
                )
            ]

        if etype == "markPriceUpdate":
            return [
                UnifiedTickEvent(
                    event_type="mark_ctx",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=exchange_ts_ns,
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel=stream,
                    mark_px=float(data["p"]),
                    funding_rate=float(data["r"]) if data.get("r") is not None else None,
                )
            ]
        return []

    async def _consume_ws(self, url: str, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        validate_binance_endpoint(url)
        last_disconnect_ns: int | None = None
        while not stop_event.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, ping_timeout=10) as ws:
                    if last_disconnect_ns is not None:
                        gap_ms = (time.time_ns() - last_disconnect_ns) / 1_000_000.0
                        self.stats.gap_estimates_ms.append(round(gap_ms, 2))
                        last_disconnect_ns = None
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
                self.stats.record_failure(f"WS reconnect ({url.split('?')[0]}): {type(exc).__name__}")
                await asyncio.sleep(1.0)

    async def run(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        syms = [s.lower() for s in self.symbol_map.values()]
        pub_streams = "/".join(f"{s}@depth10@100ms" for s in syms)
        mkt_streams = "/".join(f"{s}@aggTrade/{s}@markPrice@1s" for s in syms)

        pub_url = f"{self.ws_public_base}/stream?streams={pub_streams}"
        mkt_url = f"{self.ws_market_base}/stream?streams={mkt_streams}"

        await asyncio.gather(
            self._consume_ws(pub_url, on_event, stop_event),
            self._consume_ws(mkt_url, on_event, stop_event),
        )
