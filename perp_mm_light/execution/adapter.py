from __future__ import annotations

from typing import Optional, Protocol

from intent.types import OrderIntent


class ExecutionAdapter(Protocol):
    async def submit_intents(self, intents: list[OrderIntent]) -> None: ...
    async def cancel_all(self, symbol: Optional[str] = None) -> None: ...


class UnauthorizedExecutionStub:
    """终态占位实现：本期未授权实盘交易，所有入口永久阻断。"""

    async def submit_intents(self, intents: list[OrderIntent]) -> None:
        raise NotImplementedError("live trading not authorized")

    async def cancel_all(self, symbol: Optional[str] = None) -> None:
        raise NotImplementedError("live trading not authorized")
