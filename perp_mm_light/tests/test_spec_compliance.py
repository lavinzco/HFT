import asyncio
import json
from pathlib import Path
import pytest

from execution.adapter import UnauthorizedExecutionStub
from intent.types import OrderIntent
from marketdata.bus import TickBus
from marketdata.recorder import AtomicParquetRecorder
from marketdata.replayer import replay_parquet_stream
from marketdata.schema import UnifiedTickEvent
from strategy.interface import QuoteDecision, QuoteLevel
from venues.binance_usdm import (
    normalize_binance_aggressor,
    validate_binance_endpoint,
)
from venues.bulk import BulkPublicAdapter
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
    assert normalize_binance_aggressor(True) == "sell"
    assert normalize_binance_aggressor(False) == "buy"
    assert normalize_hl_aggressor("B") == "buy"
    assert normalize_hl_aggressor("A") == "sell"


def test_a3_schema_forbids_zero_exchange_ts_and_fixture_exists() -> None:
    with pytest.raises(ValueError):
        UnifiedTickEvent(
            event_type="trade",
            venue="binance_usdm",
            symbol="SOL-USD-PERP",
            exchange_ts_ns=0,
            local_recv_ts_ns=1_700_000_000_000_000_000,
        )
    fixture = Path("marketdata/fixtures/sample_events.json")
    assert fixture.exists()
    data = json.loads(fixture.read_text(encoding="utf-8"))
    assert len(data) >= 2


def test_appendix_a_bulk_rest_and_nested_ws_parsing() -> None:
    rec = AtomicParquetRecorder("./tmp_test")
    adapter = BulkPublicAdapter(
        {"AAPL-USD-PERP": "AAPL-USD", "SOL-USD-PERP": "SOL-USD"},
        rec.stats_for("bulk"),
        store_ws_book_raw_json=False,
    )

    l2_ev = adapter.parse_rest_l2(
        "SOL-USD-PERP",
        {
            "updateType": "snapshot",
            "symbol": "SOL-USD",
            "levels": [[{"px": 70.691, "sz": 10.0, "n": 2}], [{"px": 70.692, "sz": 12.0, "n": 1}]],
            "timestamp": 1732981500000000000,
        },
        local_recv_ts_ns=1732981500050000000,
    )
    assert l2_ev.exchange_ts_ns == 1732981500000000000
    assert l2_ev.bids[0].px == 70.691 and l2_ev.asks[0].px == 70.692

    stats_ev = adapter.parse_rest_stats(
        "SOL-USD-PERP",
        {"timestamp": 1732981500000, "markPrice": "70.6915", "fundingRate": "0.0000125"},
        local_recv_ts_ns=1732981500050000000,
    )
    assert stats_ev.exchange_ts_ns == 1732981500000000000

    ws_book_evs = adapter.parse_ws_message(
        json.dumps({
            "type": "l2Delta",
            "topic": "l2delta.AAPL-USD",
            "data": {
                "book": {
                    "updateType": "delta",
                    "symbol": "AAPL-USD",
                    "levels": [[{"px": 225.10, "sz": 5.0}], [{"px": 225.20, "sz": 8.0}]],
                    "timestamp": 1796124273600466669,
                }
            },
        }),
        local_recv_ts_ns=1796124273650000000,
    )
    assert len(ws_book_evs) == 1
    assert ws_book_evs[0].event_type == "book_delta"
    assert ws_book_evs[0].symbol == "AAPL-USD-PERP"
    assert ws_book_evs[0].exchange_ts_ns == 1796124273600466669
    assert ws_book_evs[0].depth == 1
    assert ws_book_evs[0].bids[0].px == 225.10
    assert ws_book_evs[0].raw_json is None

    ws_tk_evs = adapter.parse_ws_message(
        json.dumps({
            "type": "ticker",
            "topic": "ticker.AAPL-USD",
            "data": {
                "ticker": {
                    "symbol": "AAPL-USD",
                    "markPrice": "225.15",
                    "fundingRate": "0.0000125",
                    "openInterest": "12345.6",
                    "timestamp": 1796124273600466669,
                }
            },
        }),
        local_recv_ts_ns=1796124273650000000,
    )
    assert len(ws_tk_evs) == 1
    assert ws_tk_evs[0].mark_px == 225.15
    assert ws_tk_evs[0].funding_rate == 0.0000125
    assert ws_tk_evs[0].exchange_ts_ns == 1796124273600466669

    ws_trade_evs = adapter.parse_ws_message(
        '{"type":"trades","topic":"trades.AAPL-USD","data":[{"px":225.18,"sz":1.5,"time":1796124273672,"side":true}]}',
        local_recv_ts_ns=1796124273700000000,
    )
    assert len(ws_trade_evs) == 1
    assert ws_trade_evs[0].exchange_ts_ns == 1796124273672000000
    assert ws_trade_evs[0].aggressor_side is None
    assert ws_trade_evs[0].raw_json is not None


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


def test_a4_bus_recorder_and_replay_strictly_ordered(tmp_path) -> None:
    async def _run() -> None:
        rec = AtomicParquetRecorder(tmp_path, flush_interval_sec=60)
        bus = TickBus()
        bus.subscribe(rec.ingest)
        await bus.publish(
            UnifiedTickEvent(
                "trade", "binance_usdm", "SOL-USD-PERP", 100, 300, px=1.0, sz=1.0, aggressor_side="buy"
            )
        )
        await bus.publish(
            UnifiedTickEvent(
                "trade", "bulk", "SOL-USD-PERP", 200, 200, px=1.0, sz=1.0, aggressor_side=None
            )
        )
        await rec.flush_all()

    asyncio.run(_run())
    out = list(replay_parquet_stream(tmp_path, extra_delay_ns=50))
    assert [x["local_recv_ts_ns"] for x in out] == [200, 300]
    assert [x["visible_ts_ns"] for x in out] == [250, 350]
