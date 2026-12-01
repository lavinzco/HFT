from __future__ import annotations

import asyncio
from pathlib import Path
import signal
import yaml

from marketdata.bus import TickBus
from marketdata.recorder import AtomicParquetRecorder
from venues.binance_usdm import BinanceUsdmAdapter
from venues.bulk import BulkPublicAdapter


async def main() -> None:
    cfg = yaml.safe_load(Path("configs/default.yaml").read_text(encoding="utf-8"))
    rec_cfg = cfg["recording"]
    recorder = AtomicParquetRecorder(
        output_dir=rec_cfg["output_dir"],
        flush_interval_sec=rec_cfg["flush_interval_sec"],
    )

    bus = TickBus()
    bus.subscribe(recorder.ingest)

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass  # Windows 兼容，使用 KeyboardInterrupt 捕获

    v_cfg = cfg["venues"]
    tasks = [asyncio.create_task(recorder.run_periodic_flush(stop_event))]

    if v_cfg.get("binance_usdm", {}).get("enabled"):
        bn = BinanceUsdmAdapter(
            symbol_map=v_cfg["binance_usdm"]["symbol_map"],
            stats=recorder.stats_for("binance_usdm"),
            ws_public_base=v_cfg["binance_usdm"]["ws_public_base"],
            ws_market_base=v_cfg["binance_usdm"]["ws_market_base"],
        )
        tasks.append(asyncio.create_task(bn.run(bus.publish, stop_event)))

    if v_cfg.get("bulk", {}).get("enabled"):
        b_cfg = v_cfg["bulk"]
        bk = BulkPublicAdapter(
            symbol_map=b_cfg["symbol_map"],
            stats=recorder.stats_for("bulk"),
            rest_base=b_cfg["rest_base"],
            ws_base=b_cfg["ws_base"],
            l2_poll_interval_sec=b_cfg.get("l2_poll_interval_sec", 3.0),
            stats_poll_interval_sec=b_cfg.get("stats_poll_interval_sec", 10.0),
            nlevels=b_cfg.get("nlevels", 10),
        )
        tasks.append(asyncio.create_task(bk.run(bus.publish, stop_event)))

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
