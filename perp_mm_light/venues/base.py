from __future__ import annotations

from abc import ABC, abstractmethod
import asyncio
from typing import Awaitable, Callable

from marketdata.recorder import VenueStats
from marketdata.schema import UnifiedTickEvent

EventCallback = Callable[[UnifiedTickEvent], Awaitable[None]]


class VenueAdapter(ABC):
    """
    场所适配器抽象接口：
    职责严格限定为订阅公开行情、断线重连并将原生消息译成 UnifiedTickEvent。
    严禁包含策略决策、仓位状态或发单逻辑。
    """

    def __init__(self, venue_name: str, symbol_map: dict[str, str], stats: VenueStats) -> None:
        self.venue_name = venue_name
        self.symbol_map = symbol_map
        self.reverse_symbol_map = {v: k for k, v in symbol_map.items()}
        self.stats = stats

    @abstractmethod
    async def run(self, on_event: EventCallback, stop_event: asyncio.Event) -> None:
        """启动连接循环直至 stop_event 触发，期间自动重连并统计缺口。"""
