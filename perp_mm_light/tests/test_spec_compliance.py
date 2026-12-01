import asyncio
import pytest

from execution.adapter import OrderIntent, UnauthorizedExecutionStub
from marketdata.recorder import AtomicParquetRecorder
from marketdata.replayer import replay_parquet_stream
from marketdata.schema import UnifiedTickEvent
from strategy.interface import QuoteDecision, QuoteLevel
from venues.binance_usdm import (
    BinanceUsdmAdapter,
    normalize_binance_aggressor,
    validate_binance_endpoint,
)
from venues.bulk import BulkPublicAdapter
from venues.fermi import FermiPublicAdapter
from venues.hyperliquid import normalize_hl_aggressor


def test_a6_binance_rejects_legacy_ws_endpoints() -> None:
    validate_binance_endpoint("wss://fstream.binance.com/public/stream?streams=btcusdt@depth")
    validate_binance_endpoint("wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade")
    with pytest.raises(ValueError):
        validate_binance_endpoint("wss://fstream.binance.com/ws/btcusdt@depth")
    with pytest.raises(ValueError):
        validate_binance_endpoint("wss://fstream.binance.com/stream?streams=btcusdt@aggTrade")
    with pytest.raises(ValueError):
        validate_binance_endpoint("wss://fstream.binance.com/private/ws")


def test_a8_aggressor_side_normalization() -> None:
    # Binance: m=True -> buyer is maker -> aggressor is sell
    assert normalize_binance_aggressor(True) == "sell"
    assert normalize_binance_aggressor(False) == "buy"
    # Hyperliquid: 'B' -> buy, 'A' -> sell
    assert normalize_hl_aggressor("B") == "buy"
    assert normalize_hl_aggressor("A") == "sell"


def test_a3_schema_forbids_zero_exchange_ts() -> None:
    with pytest.raises(ValueError):
        UnifiedTickEvent(
            event_type="trade",
            venue="binance_usdm",
            symbol="SOL-USD-PERP",
            exchange_ts_ns=0,
            local_recv_ts_ns=1_700_000_000_000_000_000,
        )


def test_appendix_a_bulk_timestamp_units_and_null_aggressor() -> None:
    rec = AtomicParquetRecorder("./tmp_test")
    adapter = BulkPublicAdapter({"SOL-USD-PERP": "SOL-USD"}, rec.stats_for("bulk"))
    l2_ev = adapter.parse_rest_l2(
        "SOL-USD-PERP",
        {"timestamp": 1732981500000000000, "bids": [["70.691", "10"]], "asks": [["70.692", "12"]]},
        local_recv_ts_ns=1732981500050000000,
    )
    stats_ev = adapter.parse_rest_stats(
        "SOL-USD-PERP",
        {"timestamp": 1732981500000, "markPrice": "70.6915", "fundingRate": "0.0000125"},
        local_recv_ts_ns=1732981500050000000,
    )
    assert l2_ev.exchange_ts_ns == 1732981500000000000
    assert stats_ev.exchange_ts_ns == 1732981500000000000

    fermi_adapter = FermiPublicAdapter({"SOL-USD-PERP": "SOL-PERP"}, rec.stats_for("fermi"))
    fill_evs = fermi_adapter.parse_sse_payload(
        "FillLogV3",
        '{"market": "SOL-PERP", "price": "70.70", "size": "1.5"}',
        local_recv_ts_ns=1732981500050000000,
    )
    assert fill_evs[0].exchange_ts_ns is None
    assert fill_evs[0].aggressor_side is None


def test_a10_a11_execution_blocked_and_quotes_cannot_cross() -> None:
    stub = UnauthorizedExecutionStub()
    with pytest.raises(NotImplementedError):
        asyncio.run(stub.submit_intents([OrderIntent("place", "cid-1", "SOL-USD-PERP")]))

    with pytest.raises(ValueError):
        QuoteDecision(
            should_quote_bid=True,
            should_quote_ask=True,
            levels=(
                QuoteLevel("bid", 100.05, 1.0, 0),
                QuoteLevel("ask", 100.05, 1.0, 0),
            ),
        )


def test_a4_replay_strictly_ordered_by_local_recv_ts(tmp_path) -> None:
    async def _run() -> None:
        rec = AtomicParquetRecorder(tmp_path, flush_interval_sec=60)
        await rec.ingest(UnifiedTickEvent("trade", "binance_usdm", "SOL-USD-PERP", 100, 300, px=1.0, sz=1.0, aggressor_side="buy"))
        await rec.ingest(UnifiedTickEvent("trade", "bulk", "SOL-USD-PERP", 200, 200, px=1.0, sz=1.0, aggressor_side=None))
        await rec.flush_all()

    asyncio.run(_run())
    out = list(replay_parquet_stream(tmp_path, extra_delay_ns=50))
    assert [x["local_recv_ts_ns"] for x in out] == [200, 300]
    assert [x["visible_ts_ns"] for x in out] == [250, 350]