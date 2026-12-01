from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional


@dataclass(frozen=True)
class OrderIntent:
    """只表达挂/改/撤意图，不含交易所签名或私有鉴权信息。"""

    action: Literal["place", "replace", "cancel"]
    client_order_id: str
    symbol: str
    side: Optional[Literal["buy", "sell"]] = None
    px: Optional[float] = None
    sz: Optional[float] = None
    post_only: bool = True
    reduce_only: bool = False
