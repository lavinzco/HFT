#!/usr/bin/env python3
"""
Fast (~15s) read-only check of BULK boolean `side` direction semantics and
1s/5s/30s Binance mid drift after BULK trades (strictly skips the 9 WS gap windows).
"""
from __future__ import annotations

import bisect
import json
from pathlib import Path
import pyarrow.parquet as pq

DATA = Path("/home/ec2-user/HFT/perp_mm_light/data")
GAPS = [
    (1796178175885492204, 1796178178625366598),
    (1796180078698393528, 1796180081162165880),
    (1796183189031895205, 1796183190048043937),
    (1796183741357204603, 1796183743829039870),
    (1796186543950022864, 1796186546541253104),
    (1796186968283738980, 1796186969543566289),
    (1796187572347489996, 1796187575703690441),
    (1796194656012289681, 1796194658485749683),
    (1796197939485575917, 1796197942082829725),
]


def cross_gap(t0: int, t1: int) -> bool:
    return any(t0 <= ge and t1 >= gs for gs, ge in GAPS)


def qt(xs: list[float]) -> dict[str, float | int]:
    if not xs:
        return {"n": 0}
    s = sorted(xs)
    n = len(s)
    return {"n": n, "mean": round(sum(s) / n, 3), "p50": round(s[n // 2], 3)}


def main() -> None:
    for sym in ("BTC-USD-PERP", "SOL-USD-PERP"):
        pts: list[tuple[int, float]] = []
        for p in sorted((DATA / "binance_usdm").rglob("book_*.parquet")):
            t = pq.read_table(p, columns=["symbol", "local_recv_ts_ns", "bids_json", "asks_json"])
            for s, r, b, a in zip(*(t.column(c).to_pylist() for c in t.column_names)):
                if s == sym:
                    pts.append((int(r), 0.5 * (float(json.loads(b)[0]["px"]) + float(json.loads(a)[0]["px"]))))
        pts.sort()
        bn_ts, bn_mid = [x[0] for x in pts], [x[1] for x in pts]

        def get_bn(t_ns: int) -> float | None:
            i = bisect.bisect_right(bn_ts, t_ns) - 1
            return bn_mid[i] if i >= 0 and t_ns - bn_ts[i] <= 2_000_000_000 else None

        ret_by_side: dict[bool, dict[int, list[float]]] = {
            True: {1: [], 5: [], 30: []},
            False: {1: [], 5: [], 30: []},
        }
        for p in sorted((DATA / "bulk").rglob("trade_*.parquet")):
            t = pq.read_table(p, columns=["symbol", "local_recv_ts_ns", "raw_json"])
            for s, r, raw in zip(*(t.column(c).to_pylist() for c in t.column_names)):
                if s != sym or not raw:
                    continue
                obj = json.loads(raw)
                side = obj.get("side")
                if not isinstance(side, bool):
                    continue
                r_ns = int(r)
                m0 = get_bn(r_ns)
                if not m0:
                    continue
                for h in (1, 5, 30):
                    fut = r_ns + h * 1_000_000_000
                    if cross_gap(r_ns, fut):
                        continue
                    m1 = get_bn(fut)
                    if m1:
                        ret_by_side[side][h].append((m1 - m0) / m0 * 1e4)

        print(f"=== {sym} (BN mid drift bps after BULK trade) ===")
        for sd in (True, False):
            print(f"  side={sd}: 1s={qt(ret_by_side[sd][1])} | 5s={qt(ret_by_side[sd][5])} | 30s={qt(ret_by_side[sd][30])}")


if __name__ == "__main__":
    main()
