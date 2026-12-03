import json
import pytest

from marketdata.recorder import AtomicParquetRecorder
from venues.hyperliquid_hip3 import HyperliquidHip3Adapter


def test_hl_hip3_enforces_dex_prefix() -> None:
    rec = AtomicParquetRecorder("./tmp_test")
    with pytest.raises(ValueError):
        HyperliquidHip3Adapter({"MU-USD-PERP": "MU"}, rec.stats_for("hyperliquid_hip3_xyz"), dex="xyz")


def test_hl_hip3_bbo_l2_trades_ctx_parsing() -> None:
    rec = AtomicParquetRecorder("./tmp_test")
    ad = HyperliquidHip3Adapter(
        {"MU-USD-PERP": "xyz:MU", "SNDK-USD-PERP": "xyz:SNDK"},
        rec.stats_for("hyperliquid_hip3_xyz"),
        dex="xyz",
    )

    bbo_evs = ad.parse_message(
        json.dumps({
            "channel": "bbo",
            "data": {
                "coin": "xyz:MU",
                "time": 1796310000100,
                "bbo": [{"px": "771.90", "sz": "12.5", "n": 2}, {"px": "772.05", "sz": "8.0", "n": 1}],
            },
        }),
        local_recv_ts_ns=1796310000250000000,
    )
    assert len(bbo_evs) == 1
    assert bbo_evs[0].venue == "hyperliquid_hip3_xyz"
    assert bbo_evs[0].symbol == "MU-USD-PERP"
    assert bbo_evs[0].exchange_ts_ns == 1796310000100000000
    assert bbo_evs[0].bids[0].px == 771.90 and bbo_evs[0].asks[0].px == 772.05
    assert bbo_evs[0].raw_json is None

    l2_evs = ad.parse_message(
        json.dumps({
            "channel": "l2Book",
            "data": {
                "coin": "xyz:MU",
                "time": 1796310000150,
                "levels": [
                    [{"px": "771.90", "sz": "10", "n": 1}],
                    [{"px": "772.05", "sz": "9", "n": 1}],
                ],
            },
        }),
        local_recv_ts_ns=1796310000280000000,
    )
    assert len(l2_evs) == 1
    assert l2_evs[0].raw_channel == "ws:l2Book"
    assert l2_evs[0].depth == 1

    tr_evs = ad.parse_message(
        json.dumps({
            "channel": "trades",
            "data": [
                {
                    "coin": "xyz:SNDK",
                    "side": "B",
                    "px": "100.91",
                    "sz": "3.2",
                    "time": 1796310000200,
                    "tid": 123456789,
                    "users": ["0xabc", "0xdef"],
                }
            ],
        }),
        local_recv_ts_ns=1796310000350000000,
    )
    assert len(tr_evs) == 1
    assert tr_evs[0].aggressor_side == "buy"
    assert tr_evs[0].exchange_ts_ns == 1796310000200000000
    assert tr_evs[0].raw_json is None

    ctx_evs = ad.parse_message(
        json.dumps({
            "channel": "activeAssetCtx",
            "data": {
                "coin": "xyz:MU",
                "ctx": {"markPx": "771.94", "midPx": "771.975", "funding": "0.000006", "openInterest": "5000"},
            },
        }),
        local_recv_ts_ns=1796310000400000000,
    )
    assert len(ctx_evs) == 1
    assert ctx_evs[0].exchange_ts_ns is None
    assert ctx_evs[0].mark_px == 771.94
