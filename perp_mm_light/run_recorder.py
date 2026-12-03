from __future__ import annotations

import asyncio
from pathlib import Path
import signal
import sys
import yaml

from marketdata.bus import TickBus
from marketdata.recorder import AtomicParquetRecorder
from venues.binance_usdm import BinanceUsdmAdapter
from venues.bulk import BulkPublicAdapter
from venues.hyperliquid_hip3 import HyperliquidHip3Adapter


async def main() -> None:
    cfg_path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("configs/default.yaml")
    cfg = yaml.safe_load(cfg_path.read_text(encoding="utf-8"))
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
        bn_cfg = v_cfg["binance_usdm"]
        bn = BinanceUsdmAdapter(
            symbol_map=bn_cfg["symbol_map"],
            stats=recorder.stats_for("binance_usdm"),
            ws_public_base=bn_cfg["ws_public_base"],
            ws_market_base=bn_cfg["ws_market_base"],
        )
        tasks.append(asyncio.create_task(bn.run(bus.publish, stop_event)))

    if v_cfg.get("bulk", {}).get("enabled"):
        b_cfg = v_cfg["bulk"]
        bk = BulkPublicAdapter(
            symbol_map=b_cfg["symbol_map"],
            stats=recorder.stats_for("bulk"),
            rest_base=b_cfg["rest_base"],
            ws_base=b_cfg["ws_base"],
            l2_poll_interval_sec=b_cfg.get("l2_poll_interval_sec", 5.0),
            nlevels=b_cfg.get("nlevels", 10),
            store_ws_book_raw_json=b_cfg.get("store_ws_book_raw_json", False),
        )
        tasks.append(asyncio.create_task(bk.run(bus.publish, stop_event)))

    if v_cfg.get("hyperliquid_hip3_xyz", {}).get("enabled"):
        hl_cfg = v_cfg["hyperliquid_hip3_xyz"]
        dex = hl_cfg.get("dex", "xyz")
        venue_name = hl_cfg.get("venue_name", f"hyperliquid_hip3_{dex}")
        hl = HyperliquidHip3Adapter(
            symbol_map=hl_cfg["symbol_map"],
            stats=recorder.stats_for(venue_name),
            dex=dex,
            venue_name=venue_name,
            ws_base=hl_cfg.get("ws_base", "wss://api.hyperliquid.xyz/ws"),
            subscribe_l2_book=hl_cfg.get("subscribe_l2_book", False),
            max_l2_levels=hl_cfg.get("max_l2_levels", 10),
            heartbeat_sec=hl_cfg.get("heartbeat_sec", 25.0),
        )
        tasks.append(asyncio.create_task(hl.run(bus.publish, stop_event)))

    if len(tasks) == 1:
        raise RuntimeError(f"No venues enabled in config: {cfg_path}")

    print(f"Started recording with {cfg_path} -> {rec_cfg['output_dir']}", flush=True)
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
