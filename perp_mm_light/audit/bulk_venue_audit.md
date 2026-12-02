# Follower 选所经济账审计：BULK

- 交易所名称：`bulk`
- 审计日期（UTC+8）：`2026-12-02`（基于 2026-11-30 初始审计与 24h 悉尼公开行情实测更新）
- 审计结论：`INCONCLUSIVE`（Crypto 主流币 BTC/SOL 盘口极紧、已确认不具静态宽点差优势；TradFi 美股永续待录制实测，本期仍仅限公开行情录制）

| 审计项 | 核实结果 | 备注 / 缺口 |
| :--- | :--- | :--- |
| Maker 费率 | Growth Mode 下全市场 0 bps；Crypto 份额返佣 -0.2/-1.0/-1.5 bps；TradFi 份额 >=5% 返佣 -0.5 bps | Growth Mode 剩余期限未核实（阶段政策） |
| Taker 费率 | Crypto 入门 3.5 bps（按 14d 量最低 2.2 bps）；TradFi 统一 1.5 bps | TradFi 1.5 bps 降低套利者狙击门槛 |
| 积分 / 流动性挖矿 | BULK Alpha Program 尚未上线（规划占 Taker 费 7.5% 奖励池） | 不计入交易 Alpha |
| Post-Only / ALO | 支持 `tif=ALO`（严格 Post-Only），主网 `exchangeInfo` 已含 `ALO_SLIDE` / `ALO_JOIN` | 已过 Post-Only 硬条件 |
| 批量挂撤 | 同批次优先级：先撤、再 ALO、后普通单 | 单笔 actions 上限未核实 |
| 撤单优先 / 队列规则 | 纯 ALO 立即执行；可吃单交易至少迟 25ms Speed Bump | 90–120 天临时机制，剩余期限未核实 |
| 断连自动撤单 | 无协议级断连撤单 | 后续需自建心跳撤单方案 |
| API 频控 | HTTP 5 req/s（突发 150）；下单 5 actions/s（突发 64）；WS 32/s（突发 96） | 本期仅公开行情，不发单 |
| min_notional / tick / lot | `SOL-USD`：`tickSize=0.001`，`sizeIncrement=1e-8`，`minNotional=50`；TradFi 标的待 `screen_bulk_markets.py` 实测 | Crypto BTC 实测点差 P50 0.0017 bps、SOL 0.1371 bps，tick 过细 |
| 合约规则（资金费/杠杆） | 整点小时结算资金费；24h 实测 BTC/SOL 资金费恒定 `+1.25e-5`/h | 资金费符号约定待回测前人工复核 |
| 网关 RTT（P50/P95/P99） | 私有交易网关 RTT 未核实；悉尼公开 REST `/ticker` P50 155ms、`/l2book` P50 219–251ms | 24h WS 断线 7 次（2.34–3.36s 空窗） |
| 标的候选 | Crypto（BTC/SOL）盘口 1-tick 锁死且一档深度 $7万–$9万，暂弃；转测 TradFi（`AAPL-USD`、`MU-USD` 等） | TradFi 点差、深度与正股时段流动性待录 |
