from __future__ import annotations

from marketdata.schema import AggressorSide

OFFICIAL_HL_MAINNET_WS = "wss://api.hyperliquid.xyz/ws"


def normalize_hl_aggressor(side: str) -> AggressorSide:
    """
    Hyperliquid trades.side（官方 Notation 文档）：
    'B' = 主动买入 (buy), 'A' = 主动卖出 (sell)。
    禁止再套一层 is_buyer_maker 反转。
    """
    if side == "B":
        return "buy"
    if side == "A":
        return "sell"
    return None
