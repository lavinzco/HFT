from __future__ import annotations

from dataclasses import asdict, dataclass, field
import json
from typing import Any, Literal, Optional

EventType = Literal["book_snapshot", "book_delta", "trade", "mark_ctx", "funding"]
AggressorSide = Optional[Literal["buy", "sell"]]


@dataclass(frozen=True)
class PriceLevel:
    px: float
    sz: float
    n_orders: Optional[int] = None


@dataclass(frozen=True)
class UnifiedTickEvent:
    """
    统一总线事件契约（v0.2 第 5 节）：
    - exchange_ts_ns: 交易所事件时间（纳秒），缺失必须为 None，严禁填 0
    - local_recv_ts_ns: 本地接收时间（纳秒，time.time_ns()）
    """

    event_type: EventType
    venue: str
    symbol: str
    exchange_ts_ns: Optional[int]
    local_recv_ts_ns: int
    raw_channel: Optional[str] = None

    # book_snapshot / book_delta 字段
    bids: list[PriceLevel] = field(default_factory=list)
    asks: list[PriceLevel] = field(default_factory=list)
    depth: Optional[int] = None
    is_snapshot: Optional[bool] = None

    # trade 字段
    px: Optional[float] = None
    sz: Optional[float] = None
    aggressor_side: AggressorSide = None
    trade_id: Optional[str] = None
    is_aggregate: Optional[bool] = None
    trade_ts_ns: Optional[int] = None  # Binance aggTrade.T 另存字段

    # mark_ctx / funding 字段
    mark_px: Optional[float] = None
    mid_px: Optional[float] = None
    funding_rate: Optional[float] = None
    open_interest: Optional[float] = None

    # 原始报文留存（便于争议排查与时间戳口径核对）
    raw_json: Optional[str] = None

    def __post_init__(self) -> None:
        if self.exchange_ts_ns == 0:
            raise ValueError("exchange_ts_ns must be None when missing, never 0")
        if self.local_recv_ts_ns <= 0:
            raise ValueError("local_recv_ts_ns must be positive nanoseconds")
        if self.aggressor_side not in (None, "buy", "sell"):
            raise ValueError(f"Invalid aggressor_side: {self.aggressor_side}")

    def to_flat_record(self) -> dict[str, Any]:
        """转为适合 Parquet 列式存储的扁平字典。"""
        return {
            "event_type": self.event_type,
            "venue": self.venue,
            "symbol": self.symbol,
            "exchange_ts_ns": self.exchange_ts_ns,
            "local_recv_ts_ns": self.local_recv_ts_ns,
            "raw_channel": self.raw_channel,
            "bids_json": json.dumps([asdict(x) for x in self.bids]) if self.bids else None,
            "asks_json": json.dumps([asdict(x) for x in self.asks]) if self.asks else None,
            "depth": self.depth,
            "is_snapshot": self.is_snapshot,
            "px": self.px,
            "sz": self.sz,
            "aggressor_side": self.aggressor_side,
            "trade_id": self.trade_id,
            "is_aggregate": self.is_aggregate,
            "trade_ts_ns": self.trade_ts_ns,
            "mark_px": self.mark_px,
            "mid_px": self.mid_px,
            "funding_rate": self.funding_rate,
            "open_interest": self.open_interest,
            "raw_json": self.raw_json,
        }
