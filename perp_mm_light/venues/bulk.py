from __future__ import annotations

import asyncio
import json
import time
from typing import Any, Optional

import aiohttp
import websockets

from marketdata.recorder import VenueStats
from marketdata.schema import PriceLevel, UnifiedTickEvent
from venues.base import EventCallback, VenueAdapter


def _parse_level(item: Any) -> Optional[PriceLevel]:
    """兼容 BULK 盘口档位的两种常见序列化形态：对象 {px, sz, n} 或数组 [px, sz]。"""
    if isinstance(item, dict):
        px = item.get("px", item.get("price"))
        sz = item.get("sz", item.get("size"))
        if px is None or sz is None:
            return None
        n_ord = item.get("n", item.get("n_orders", item.get("count")))
        return PriceLevel(float(px), float(sz), int(n_ord) if n_ord is not None else None)
    if isinstance(item, (list, tuple)) and len(item) >= 2:
        return PriceLevel(float(item[0]), float(item[1]))
    return None


def _extract_levels(payload: dict[str, Any], max_levels: int = 10) -> tuple[list[PriceLevel], list[PriceLevel]]:
    """从 BookUpdate.levels ([bids, asks]) 或兜底 bids/asks 字段解析盘口。"""
    raw_levels = payload.get("levels")
    if isinstance(raw_levels, list) and len(raw_levels) == 2:
        raw_bids, raw_asks = raw_levels[0] or [], raw_levels[1] or []
    else:
        raw_bids = payload.get("bids") or []
        raw_asks = payload.get("asks") or []

    bids = [lv for x in raw_bids[:max_levels] if (lv := _parse_level(x)) is not None]
    asks = [lv for x in raw_asks[:max_levels] if (lv := _parse_level(x)) is not None]
    return bids, asks


class BulkPublicAdapter(VenueAdapter):
    """
    BULK 公开行情适配器（REST + WebSocket）：
    - 仅订阅公开行情，严禁签名、下单或私有账户频道
    - REST 时间戳按字段区分：l2 / ticker 为纳秒，stats 为毫秒
    - WS 时间戳单位与成交主动方向未核实前：exchange_ts_ns=None、aggressor_side=None，原始值保留于 raw_json 并在 notes 报告样本位数
    """

    def __init__(
        self,
        symbol_map: dict[str, str],
        stats: VenueStats,
        rest_base: str = "https://mainnet-api1.bulk.trade/api/v1",
        ws_base: str = "wss://mainnet-ws1.bulk.trade",
        l2_poll_interval_sec: float = 3.0,
        stats_poll_interval_sec: float = 10.0,
        nlevels: int = 10,
    ) -> None:
        super().__init__("bulk", symbol_map, stats)
        self.rest_base = rest_base.rstrip("/")
        self.ws_base = ws_base.rstrip("/")
        self.l2_poll_interval_sec = l2_poll_interval_sec
        self.stats_poll_interval_sec = stats_poll_interval_sec
        self.nlevels = nlevels
        self.stats.add_note_once(
            "audit_status=INCONCLUSIVE; REST l2/ticker=ns, stats=ms; WS ts unit & trade aggressor_side unverified -> null"
        )

    def _resolve_internal_symbol(self, msg: dict[str, Any], data: Any) -> Optional[str]:
        candidates: list[str] = []
        if isinstance(data, dict):
            for k in ("symbol", "coin", "s", "c"):
                if data.get(k):
                    candidates.append(str(data[k]))
        for k in ("symbol", "coin"):
            if msg.get(k):
                candidates.append(str(msg[k]))
        topic = msg.get("topic")
        if isinstance(topic, str) and "." in topic:
            candidates.append(topic.split(".", 1)[1])

        for cand in candidates:
            if cand in self.reverse_symbol_map:
                return self.reverse_symbol_map[cand]
        return None

    def parse_rest_l2(self, internal_sym: str, payload: dict[str, Any], local_recv_ts_ns: int) -> UnifiedTickEvent:
        raw_ts = payload.get("timestamp") if payload.get("timestamp") is not None else payload.get("ts")
        exchange_ts_ns: Optional[int] = None
        if raw_ts is not None:
            ts_int = int(raw_ts)
            self.stats.add_note_once(f"rest_l2_ts_sample={ts_int} (digits={len(str(abs(ts_int)))})")
            if ts_int > 10**16:
                exchange_ts_ns = ts_int
            else:
                self.stats.add_note_once(f"rest_l2_ts_unexpected_unit: {ts_int}")

        bids, asks = _extract_levels(payload, self.nlevels)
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

    def parse_rest_ticker(self, internal_sym: str, payload: dict[str, Any], local_recv_ts_ns: int) -> UnifiedTickEvent:
        raw_ts = payload.get("timestamp") if payload.get("timestamp") is not None else payload.get("ts")
        exchange_ts_ns: Optional[int] = None
        if raw_ts is not None:
            ts_int = int(raw_ts)
            self.stats.add_note_once(f"rest_ticker_ts_sample={ts_int} (digits={len(str(abs(ts_int)))})")
            if ts_int > 10**16:
                exchange_ts_ns = ts_int
            else:
                self.stats.add_note_once(f"rest_ticker_ts_unexpected_unit: {ts_int}")

        mp = payload.get("markPrice", payload.get("markPx"))
        fr = payload.get("fundingRate", payload.get("funding"))
        oi = payload.get("openInterest")
        bid_p = payload.get("bestBid", payload.get("bidPrice"))
        ask_p = payload.get("bestAsk", payload.get("askPrice"))
        mid_px = (float(bid_p) + float(ask_p)) / 2.0 if bid_p is not None and ask_p is not None else None

        return UnifiedTickEvent(
            event_type="mark_ctx",
            venue=self.venue_name,
            symbol=internal_sym,
            exchange_ts_ns=exchange_ts_ns,
            local_recv_ts_ns=local_recv_ts_ns,
            raw_channel="rest:/ticker",
            mark_px=float(mp) if mp is not None else None,
            mid_px=mid_px,
            funding_rate=float(fr) if fr is not None else None,
            open_interest=float(oi) if oi is not None else None,
            raw_json=json.dumps(payload),
        )

    def parse_rest_stats(self, internal_sym: str, payload: dict[str, Any], local_recv_ts_ns: int) -> UnifiedTickEvent:
        raw_ts = payload.get("timestamp") if payload.get("timestamp") is not None else payload.get("ts")
        exchange_ts_ns: Optional[int] = None
        if raw_ts is not None:
            ts_int = int(raw_ts)
            self.stats.add_note_once(f"rest_stats_ts_sample={ts_int} (digits={len(str(abs(ts_int)))})")
            if 10**11 < ts_int < 10**15:
                exchange_ts_ns = ts_int * 1_000_000
            else:
                self.stats.add_note_once(f"rest_stats_ts_unexpected_unit: {ts_int}")

        mp = payload.get("markPrice", payload.get("markPx"))
        fr = payload.get("fundingRate", payload.get("funding"))
        oi = payload.get("openInterest")
        return UnifiedTickEvent(
            event_type="mark_ctx",
            venue=self.venue_name,
            symbol=internal_sym,
            exchange_ts_ns=exchange_ts_ns,
            local_recv_ts_ns=local_recv_ts_ns,
            raw_channel="rest:/stats",
            mark_px=float(mp) if mp is not None else None,
            funding_rate=float(fr) if fr is not None else None,
            open_interest=float(oi) if oi is not None else None,
            raw_json=json.dumps(payload),
        )

    def parse_ws_message(self, raw_text: str, local_recv_ts_ns: int) -> list[UnifiedTickEvent]:
        msg = json.loads(raw_text)
        msg_type = str(msg.get("type") or msg.get("channel") or "")
        topic = str(msg.get("topic") or "")
        data = msg.get("data", msg)

        if msg_type in ("subscriptionResponse", "subscribed", "pong", "heartbeat"):
            self.stats.add_note_once(f"ws_ctrl:{raw_text[:180]}")
            return []
        if msg_type == "error" or "error" in msg:
            self.stats.record_failure(f"ws_error:{str(msg.get('error', msg))[:120]}")
            return []

        internal_sym = self._resolve_internal_symbol(msg, data)
        if not internal_sym:
            self.stats.add_note_once(f"ws_unmatched:{raw_text[:180]}")
            return []

        if isinstance(data, dict):
            ws_ts = data.get("timestamp", data.get("ts", data.get("time")))
            if ws_ts is not None:
                self.stats.add_note_once(
                    f"ws_{msg_type}_ts_sample={ws_ts} (digits={len(str(abs(int(ws_ts))))})"
                )

        if msg_type in ("l2Snapshot", "l2Delta") or topic.startswith(("l2Snapshot.", "l2Delta.")):
            is_snap = (msg_type == "l2Snapshot") or (isinstance(data, dict) and data.get("updateType") == "snapshot")
            bids, asks = _extract_levels(data if isinstance(data, dict) else {}, self.nlevels)
            return [
                UnifiedTickEvent(
                    event_type="book_snapshot" if is_snap else "book_delta",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=None,
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel=f"ws:{topic or msg_type}",
                    bids=bids,
                    asks=asks,
                    depth=max(len(bids), len(asks)),
                    is_snapshot=is_snap,
                    raw_json=raw_text,
                )
            ]

        if msg_type == "trades" or topic.startswith("trades."):
            if isinstance(data, list):
                rows = data
            elif isinstance(data, dict) and isinstance(data.get("trades"), list):
                rows = data["trades"]
            elif isinstance(data, dict):
                rows = [data]
            else:
                rows = []

            events: list[UnifiedTickEvent] = []
            for t in rows:
                if not isinstance(t, dict):
                    continue
                ws_ts = t.get("timestamp", t.get("ts", t.get("time")))
                if ws_ts is not None:
                    self.stats.add_note_once(f"ws_trades_ts_sample={ws_ts} (digits={len(str(abs(int(ws_ts))))})")
                px = t.get("px", t.get("price"))
                sz = t.get("sz", t.get("size", t.get("amount")))
                if px is None or sz is None:
                    continue
                events.append(
                    UnifiedTickEvent(
                        event_type="trade",
                        venue=self.venue_name,
                        symbol=internal_sym,
                        exchange_ts_ns=None,
                        local_recv_ts_ns=local_recv_ts_ns,
                        raw_channel=f"ws:{topic or 'trades'}",
                        px=float(px),
                        sz=float(sz),
                        aggressor_side=None,
                        trade_id=str(t["tradeId"]) if t.get("tradeId") is not None else None,
                        is_aggregate=False,
                        raw_json=json.dumps(t),
                    )
                )
            return events

        if msg_type == "ticker" or topic.startswith("ticker."):
            if not isinstance(data, dict):
                return []
            mp = data.get("markPrice", data.get("markPx", data.get("fairPrice")))
            fr = data.get("fundingRate", data.get("funding"))
            oi = data.get("openInterest")
            return [
                UnifiedTickEvent(
                    event_type="mark_ctx",
                    venue=self.venue_name,
                    symbol=internal_sym,
                    exchange_ts_ns=None,
                    local_recv_ts_ns=local_recv_ts_ns,
                    raw_channel=f"ws:{topic or 'ticker'}",
                    mark_px=float(mp) if mp is not None else None,
                    funding_rate=float(fr) if fr is not None else None,
                    open_interest=float(oi) if oi is not None else None,
                    raw_json=raw_text,
                )
            ]

        self.stats.add_note_once(f"ws_unknown_type:{msg_type}:{raw_text[:150]}")
        return []

    async def _poll_rest_l2_and_ticker(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        timeout = aiohttp.ClientTimeout(total=8)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            while not stop_event.is_set():
                for internal_sym, venue_sym in self.symbol_map.items():
                    if stop_event.is_set():
                        break
                    try:
                        params = {"type": "l2book", "coin": venue_sym, "nlevels": self.nlevels}
                        async with session.get(f"{self.rest_base}/l2book", params=params) as r:
                            recv_ns = time.time_ns()
                            if r.status == 200:
                                await on_event(self.parse_rest_l2(internal_sym, await r.json(), recv_ns))
                            else:
                                body = (await r.text())[:120]
                                self.stats.record_failure(f"REST /l2book HTTP {r.status}: {body}")
                    except Exception as exc:
                        self.stats.record_failure(f"REST /l2book err: {type(exc).__name__}")

                    try:
                        async with session.get(f"{self.rest_base}/ticker/{venue_sym}") as r:
                            recv_ns = time.time_ns()
                            if r.status == 200:
                                await on_event(self.parse_rest_ticker(internal_sym, await r.json(), recv_ns))
                            else:
                                body = (await r.text())[:120]
                                self.stats.record_failure(f"REST /ticker HTTP {r.status}: {body}")
                    except Exception as exc:
                        self.stats.record_failure(f"REST /ticker err: {type(exc).__name__}")

                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=self.l2_poll_interval_sec)
                except asyncio.TimeoutError:
                    pass

    async def _poll_rest_stats(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        timeout = aiohttp.ClientTimeout(total=8)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            while not stop_event.is_set():
                for internal_sym, venue_sym in self.symbol_map.items():
                    if stop_event.is_set():
                        break
                    try:
                        async with session.get(f"{self.rest_base}/stats", params={"symbol": venue_sym}) as r:
                            recv_ns = time.time_ns()
                            if r.status == 200:
                                data = await r.json()
                                if isinstance(data, dict):
                                    await on_event(self.parse_rest_stats(internal_sym, data, recv_ns))
                            else:
                                body = (await r.text())[:120]
                                self.stats.record_failure(f"REST /stats HTTP {r.status}: {body}")
                    except Exception as exc:
                        self.stats.record_failure(f"REST /stats err: {type(exc).__name__}")

                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=self.stats_poll_interval_sec)
                except asyncio.TimeoutError:
                    pass

    async def _consume_ws(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        last_disconnect_ns: Optional[int] = None
        while not stop_event.is_set():
            try:
                async with websockets.connect(self.ws_base, ping_interval=20, ping_timeout=10) as ws:
                    if last_disconnect_ns is not None:
                        gap_ms = (time.time_ns() - last_disconnect_ns) / 1_000_000.0
                        self.stats.gap_estimates_ms.append(round(gap_ms, 2))
                        last_disconnect_ns = None

                    sub_items = []
                    for venue_sym in self.symbol_map.values():
                        sub_items.extend([
                            {"type": "l2Snapshot", "symbol": venue_sym},
                            {"type": "l2Delta", "symbol": venue_sym},
                            {"type": "trades", "symbol": venue_sym},
                            {"type": "ticker", "symbol": venue_sym},
                        ])
                    await ws.send(json.dumps({"method": "subscribe", "subscription": sub_items}))

                    async for raw in ws:
                        recv_ns = time.time_ns()
                        if stop_event.is_set():
                            break
                        for ev in self.parse_ws_message(raw, recv_ns):
                            await on_event(ev)
            except Exception as exc:
                if stop_event.is_set():
                    break
                self.stats.disconnect_count += 1
                last_disconnect_ns = time.time_ns()
                self.stats.record_failure(f"WS reconnect: {type(exc).__name__}")
                await asyncio.sleep(2.0)

    async def run(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        await asyncio.gather(
            self._poll_rest_l2_and_ticker(on_event, stop_event),
            self._poll_rest_stats(on_event, stop_event),
            self._consume_ws(on_event, stop_event),
        )
