from __future__ import annotations

import asyncio
from pathlib import Path
import signal
import yaml

from marketdata.recorder import AtomicParquetRecorder
from venues.binance_usdm import BinanceUsdmAdapter
from venues.bulk import BulkPublicAdapter
from venues.fermi import FermiPublicAdapter


async def main() -> None:
    cfg = yaml.safe_load(Path("configs/default.yaml").read_text(encoding="utf-8"))
    rec_cfg = cfg["recording"]
    recorder = AtomicParquetRecorder(
        output_dir=rec_cfg["output_dir"],
        flush_interval_sec=rec_cfg["flush_interval_sec"],
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass  # Windows 兼容，使用 KeyboardInterrupt 捕获

    v_cfg = cfg["venues"]
    tasks = [asyncio.create_task(recorder.run_periodic_flush(stop_event))]

    if v_cfg["binance_usdm"]["enabled"]:
        bn = BinanceUsdmAdapter(
            symbol_map=v_cfg["binance_usdm"]["symbol_map"],
            stats=recorder.stats_for("binance_usdm"),
            ws_public_base=v_cfg["binance_usdm"]["ws_public_base"],
            ws_market_base=v_cfg["binance_usdm"]["ws_market_base"],
        )
        tasks.append(asyncio.create_task(bn.run(recorder.ingest, stop_event)))

    if v_cfg["fermi"]["enabled"]:
        fm = FermiPublicAdapter(
            symbol_map=v_cfg["fermi"]["symbol_map"],
            stats=recorder.stats_for("fermi"),
            http_base=v_cfg["fermi"]["http_base"],
        )
        tasks.append(asyncio.create_task(fm.run(recorder.ingest, stop_event)))

    if v_cfg["bulk"]["enabled"]:
        bk = BulkPublicAdapter(
            symbol_map=v_cfg["bulk"]["symbol_map"],
            stats=recorder.stats_for("bulk"),
            rest_base=v_cfg["bulk"]["rest_base"],
            ws_base=v_cfg["bulk"]["ws_base"],
            rest_poll_interval_sec=v_cfg["bulk"]["rest_poll_interval_sec"],
        )
        tasks.append(asyncio.create_task(bk.run(recorder.ingest, stop_event)))

    try:
        await stop_event.wait()
    except KeyboardInterrupt:
        stop_event.set()
    finally:
        stop_event.set()
        await asyncio.gather(*tasks, return_exceptions=True)
        report = recorder.save_report(Path(rec_cfg["output_dir"]) / "recording_report.json")
        print(report)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass