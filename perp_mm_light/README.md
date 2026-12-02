# perp_mm_light

轻量 HFT 做市研究与公开 Tick 录制项目（遵循 `hft-mm-light-spec-v0.2.md`）。

## 非实盘声明
本项目当前仅用于**公开行情录制、数据重放与选所审计**。不包含任何私钥、API Secret、签名器或实盘下单实现；`execution/` 所有接口均被永久阻断，调用即抛出 `NotImplementedError("live trading not authorized")`。

## 模块边界
- `venues/`：公开行情适配器（`binance_usdm` Leader 与 `bulk` 公开候选；不决策、不持仓、不下单；`fermi` 已关闭）。
- `marketdata/`：统一 Tick 契约（`exchange_ts_ns` + `local_recv_ts_ns`）、内存事件总线（`TickBus`）、原子 Parquet 录制器与无未来函数重放器。
- `scripts/`：只读市场筛选脚本（`screen_bulk_markets.py`）与离线成交方向/Markout 诊断脚本（`check_bulk_trade_markout.py`）。
- `features/`、`strategy/`、`risk/`、`backtest/`、`intent/`：后续阶段纯接口协议占位（配置中的策略参数均显式标记 `UNCALIBRATED: true`）。
- `audit/`：Follower 选所经济账审计模板与记录（BULK / Fermi 结论均为 `INCONCLUSIVE`，不得当作已选定 Follower）。

## 时间戳口径
- `local_recv_ts_ns`：使用 Python `time.time_ns()`（UTC 墙钟纳秒），用于按真实接收顺序重放，杜绝未来函数。
- `exchange_ts_ns`：统一转换为纳秒；交易所未提供或单位未核实时严格置为 `null`（`None`），严禁填 `0`。

## 安装、测试与启动录制
```bash
pip install -e ".[dev]"
pytest -q

# 1. 筛选 BULK 全市场（查看 TradFi 准确符号、1-tick bps、点差与 24h 成交额）
python3 scripts/screen_bulk_markets.py

# 2. 启动默认配置录制（Binance + BULK Crypto）
python3 run_recorder.py

# 3. 启动 BULK TradFi 独立配置录制（数据输出至 ./data_tradfi）
python3 run_recorder.py configs/bulk_tradfi.yaml
```

按 `Ctrl+C`（`SIGINT`）优雅退出，程序将自动完成尾部原子刷盘并在目标数据目录下生成 `recording_report.json`（含延迟分位数、断线次数、报错去重计数与事件统计报告）。
