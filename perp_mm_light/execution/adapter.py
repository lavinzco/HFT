from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional, Protocol


@dataclass(frozen=True)
class OrderIntent:
    action: Literal["place", "replace", "cancel"]
    client_order_id: str
    symbol: str
    side: Optional[Literal["buy", "sell"]] = None
    px: Optional[float] = None
    sz: Optional[float] = None
    post_only: bool = True
    reduce_only: bool = False


class ExecutionAdapter(Protocol):
    async def submit_intents(self, intents: list[OrderIntent]) -> None: ...
    async def cancel_all(self, symbol: Optional[str] = None) -> None: ...


class UnauthorizedExecutionStub:
    """终态占位实现：本期未授权实盘交易，所有入口永久阻断。"""

    async def submit_intents(self, intents: list[OrderIntent]) -> None:
        raise NotImplementedError("live trading not authorized")

    async def cancel_all(self, symbol: Optional[str] = None) -> None:
        raise NotImplementedError("live trading not authorized")