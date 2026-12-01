from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional, Protocol

from strategy.interface import FairState, InventoryState, QuoteDecision

RiskAction = Literal["allow", "reduce_only", "cancel_all_halt"]


@dataclass(frozen=True)
class RiskVerdict:
    action: RiskAction
    reason: Optional[str] = None


class RiskGuard(Protocol):
    """独立风控层（后续实现）：拥有一票否决报价意图与触发全撤停机的权限。"""

    def evaluate(
        self,
        now_ts_ns: int,
        leader_last_ts_ns: int,
        fair_state: FairState,
        inventory: InventoryState,
        hourly_pnl_usd: float,
        daily_pnl_usd: float,
        manual_kill: bool,
        proposed_quote: QuoteDecision,
    ) -> RiskVerdict: ...
