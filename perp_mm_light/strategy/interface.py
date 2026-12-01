from __future__ import annotations

from dataclasses import dataclass
from typing import Literal, Optional, Protocol


@dataclass(frozen=True)
class FairState:
    ts_ns: int
    leader_microprice: float
    obi_k: float
    tfi: float
    lead_signal: float
    ema_log_basis: float
    sigma_per_sqrt_sec: float
    fair_px: float


@dataclass(frozen=True)
class InventoryState:
    position_qty: float
    notional_usd: float
    normalized_q: float


@dataclass(frozen=True)
class MarketRules:
    tick_size: float
    lot_size: float
    min_notional: float


@dataclass(frozen=True)
class QuoteConfig:
    """
    禁止事项（v0.2 第 6.2 & 9 节）：
    1. 所有默认参数均未标定（UNCALIBRATED=True），不得用于实盘或宣称可交易。
    2. 目标支持买卖 2–3 档报价，不得退化为仅 L1 单档。
    """

    UNCALIBRATED: bool = True
    maker_fee_rate: float = 0.0
    gamma: float = 0.25
    kappa: float = 1.5
    tau_eff_sec: float = 30.0
    tau_lag_sec: float = 0.15
    levels_per_side: int = 2


@dataclass(frozen=True)
class HysteresisState:
    """死区状态必须显式传入与返回，严禁写入模块全局变量或可变 self 状态。"""

    live_bid_prices: tuple[float, ...] = ()
    live_ask_prices: tuple[float, ...] = ()


@dataclass(frozen=True)
class QuoteLevel:
    side: Literal["bid", "ask"]
    px: float
    sz: float
    level_idx: int


@dataclass(frozen=True)
class QuoteDecision:
    should_quote_bid: bool
    should_quote_ask: bool
    levels: tuple[QuoteLevel, ...]
    halt_reason: Optional[str] = None

    def __post_init__(self) -> None:
        bids = [x.px for x in self.levels if x.side == "bid"]
        asks = [x.px for x in self.levels if x.side == "ask"]
        if bids and asks and max(bids) >= min(asks):
            raise ValueError(
                f"Crossed quotes prohibited: best_bid={max(bids)} >= best_ask={min(asks)}"
            )


class PureQuoteEngine(Protocol):
    """纯函数报价协议：确定性、无 I/O、无隐藏可变状态；接口需支持单边暂停报价与 Markout 反馈扩展。"""

    def compute_quotes(
        self,
        fair_state: FairState,
        inventory_state: InventoryState,
        market_rules: MarketRules,
        quote_config: QuoteConfig,
        hysteresis_state: HysteresisState,
    ) -> tuple[QuoteDecision, HysteresisState]: ...
