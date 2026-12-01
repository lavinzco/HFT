from __future__ import annotations

from typing import Optional, Protocol

from marketdata.schema import UnifiedTickEvent
from strategy.interface import FairState


class FeatureEngine(Protocol):
    """特征与公允价接口（后续实现）：仅消费统一事件流，禁止读取交易所私有状态。"""

    def on_event(self, event: UnifiedTickEvent) -> None: ...
    def current_fair_state(self, symbol: str, now_ts_ns: int) -> Optional[FairState]: ...
