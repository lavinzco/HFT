from __future__ import annotations

from pathlib import Path
from typing import Iterator

import pyarrow.parquet as pq


def replay_parquet_stream(
    data_dir: str | Path,
    extra_delay_ns: int = 0,
) -> Iterator[dict]:
    """
    无未来函数重放器（v0.2 第 5.5 节）：
    - 严格按 local_recv_ts_ns 升序产出记录
    - 支持注入额外延迟 extra_delay_ns，决策时刻 t 仅可见 local_recv_ts_ns + extra_delay_ns <= t 的事件
    """
    root = Path(data_dir)
    files = sorted(root.rglob("*.parquet"))
    records: list[dict] = []
    for f in files:
        if f.name.startswith(".tmp_"):
            continue
        table = pq.read_table(f)
        records.extend(table.to_pylist())

    records.sort(key=lambda r: (r["local_recv_ts_ns"], r.get("exchange_ts_ns") or 0))
    for rec in records:
        rec["visible_ts_ns"] = rec["local_recv_ts_ns"] + extra_delay_ns
        yield rec
