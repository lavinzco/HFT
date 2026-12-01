from __future__ import annotations

import asyncio
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from typing import Any, Optional

import pyarrow as pa
import pyarrow.parquet as pq

from marketdata.schema import UnifiedTickEvent

PARQUET_SCHEMA = pa.schema([
    ("event_type", pa.string()),
    ("venue", pa.string()),
    ("symbol", pa.string()),
    ("exchange_ts_ns", pa.int64()),
    ("local_recv_ts_ns", pa.int64()),
    ("raw_channel", pa.string()),
    ("bids_json", pa.string()),
    ("asks_json", pa.string()),
    ("depth", pa.int32()),
    ("is_snapshot", pa.bool_()),
    ("px", pa.float64()),
    ("sz", pa.float64()),
    ("aggressor_side", pa.string()),
    ("trade_id", pa.string()),
    ("is_aggregate", pa.bool_()),
    ("trade_ts_ns", pa.int64()),
    ("mark_px", pa.float64()),
    ("mid_px", pa.float64()),
    ("funding_rate", pa.float64()),
    ("open_interest", pa.float64()),
    ("raw_json", pa.string()),
])


@dataclass
class VenueStats:
    total_events: int = 0
    by_event_type: Counter[str] = field(default_factory=Counter)
    disconnect_count: int = 0
    probe_failures: Counter[str] = field(default_factory=Counter)
    gap_estimates_ms: list[float] = field(default_factory=list)
    latencies_ms: list[float] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    _seen_notes: set[str] = field(default_factory=set, repr=False)

    def add_note_once(self, note: str, max_notes: int = 30) -> None:
        if note not in self._seen_notes and len(self.notes) < max_notes:
            self._seen_notes.add(note)
            self.notes.append(note)

    def record_failure(self, key: str) -> None:
        self.probe_failures[key] += 1

    def latency_quantiles_ms(self) -> dict[str, Optional[float]]:
        if not self.latencies_ms:
            return {"p50": None, "p95": None, "p99": None, "count": 0}
        s = sorted(self.latencies_ms)
        n = len(s)
        return {
            "p50": round(s[int(0.50 * (n - 1))], 3),
            "p95": round(s[int(0.95 * (n - 1))], 3),
            "p99": round(s[int(0.99 * (n - 1))], 3),
            "count": n,
        }


class AtomicParquetRecorder:
    """Tick 录制与运行报告生成器：零策略依赖，采用临时文件 + os.replace 原子刷盘。"""

    def __init__(self, output_dir: str | Path, flush_interval_sec: float = 10.0) -> None:
        self.output_dir = Path(output_dir)
        self.flush_interval_sec = flush_interval_sec
        self._buffers: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
        self._stats: dict[str, VenueStats] = defaultdict(VenueStats)
        self._start_ts_ns: int = time.time_ns()
        self._lock = asyncio.Lock()

    def stats_for(self, venue: str) -> VenueStats:
        return self._stats[venue]

    async def ingest(self, event: UnifiedTickEvent) -> None:
        st = self._stats[event.venue]
        st.total_events += 1
        st.by_event_type[event.event_type] += 1

        if event.exchange_ts_ns is not None:
            lat_ms = (event.local_recv_ts_ns - event.exchange_ts_ns) / 1_000_000.0
            st.latencies_ms.append(lat_ms)

        day_str = datetime.fromtimestamp(
            event.local_recv_ts_ns / 1e9, tz=timezone.utc
        ).strftime("%Y%m%d")
        bucket = (
            "book"
            if event.event_type.startswith("book")
            else ("trade" if event.event_type == "trade" else "mark")
        )
        async with self._lock:
            self._buffers[(event.venue, f"{day_str}/{bucket}")].append(event.to_flat_record())

    async def flush_all(self) -> None:
        async with self._lock:
            snapshot = {k: v[:] for k, v in self._buffers.items() if v}
            for k in snapshot:
                self._buffers[k].clear()

        ts_suffix = time.time_ns()
        for (venue, prefix), rows in snapshot.items():
            day_part, bucket = prefix.split("/", 1)
            target_dir = self.output_dir / venue / day_part
            target_dir.mkdir(parents=True, exist_ok=True)
            final_path = target_dir / f"{bucket}_{ts_suffix}.parquet"
            tmp_path = target_dir / f".tmp_{bucket}_{ts_suffix}.parquet"

            table = pa.Table.from_pylist(rows, schema=PARQUET_SCHEMA)
            pq.write_table(table, tmp_path, compression="snappy")
            os.replace(tmp_path, final_path)

    async def run_periodic_flush(self, stop_event: asyncio.Event) -> None:
        try:
            while not stop_event.is_set():
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=self.flush_interval_sec)
                except asyncio.TimeoutError:
                    await self.flush_all()
        finally:
            await self.flush_all()

    def build_report(self) -> dict[str, Any]:
        duration_sec = (time.time_ns() - self._start_ts_ns) / 1e9
        venues_report = {}
        for venue, st in self._stats.items():
            venues_report[venue] = {
                "total_events": st.total_events,
                "by_event_type": dict(st.by_event_type),
                "disconnect_count": st.disconnect_count,
                "gap_estimates_ms": st.gap_estimates_ms,
                "latency_ms": st.latency_quantiles_ms(),
                "probe_failures": dict(st.probe_failures),
                "notes": st.notes,
            }
        return {
            "duration_sec": round(duration_sec, 2),
            "venues": venues_report,
        }

    def save_report(self, path: str | Path) -> dict[str, Any]:
        report = self.build_report()
        p = Path(path)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
        return report
