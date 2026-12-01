from __future__ import annotations

from dataclasses import dataclass
from typing import Protocol, Sequence


@dataclass(frozen=True)
class PnLBreakdown:
    spread_capture_usd: float
    rebate_and_points_usd: float      # 返佣/积分须独立核算，不得并入交易 Alpha 主指标
    inventory_and_adverse_usd: float
    funding_usd: float
    markout_1s_bps: float
    markout_5s_bps: float
    markout_30s_bps: float


class EventDrivenBacktester(Protocol):
    """事件驱动回测与纸面撮合协议（后续实现）：强制延迟注入与同价队尾保守成交。"""

    def run(
        self,
        data_dir: str,
        latency_samples_ms: Sequence[float],
    ) -> PnLBreakdown: ...
