from __future__ import annotations

from typing import Awaitable, Callable

from marketdata.schema import UnifiedTickEvent

Subscriber = Callable[[UnifiedTickEvent], Awaitable[None]]


class TickBus:
    """轻量内存异步事件总线：将场所适配器与录制器及后续特征模块彻底解耦。"""

    def __init__(self) -> None:
        self._subscribers: list[Subscriber] = []

    def subscribe(self, fn: Subscriber) -> None:
        self._subscribers.append(fn)

    async def publish(self, event: UnifiedTickEvent) -> None:
        for fn in self._subscribers:
            await fn(event)
