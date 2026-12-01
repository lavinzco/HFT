# Follower 选所经济账审计：BULK

- 交易所名称：`bulk`
- 审计日期（UTC+8）：`2026-11-30`
- 审计结论：`INCONCLUSIVE`（本期仅允许公开行情录制，不得锁定为 Follower 或开始策略开发）

| 审计项 | 核实结果 | 备注 / 缺口 |
| :--- | :--- | :--- |
| Maker 费率 | Growth Mode 下 0 bps；Maker 份额返佣 -0.2 / -1.0 / -1.5 bps | Growth Mode 剩余期限未核实（阶段政策） |
| Taker 费率 | 加密货币入门 3.5 bps | |
| 积分 / 流动性挖矿 | 未核实 | |
| Post-Only / ALO | 支持 `tif=ALO`（严格 Post-Only），主网 `exchangeInfo` 已含 `ALO_SLIDE` / `ALO_JOIN` | 已过 Post-Only 硬条件 |
| 批量挂撤 | 同批次优先级：先撤、再 ALO、后普通单 | 单笔 actions 上限未核实 |
| 撤单优先 / 队列规则 | 纯 ALO 立即执行；可吃单交易至少迟 25ms Speed Bump | 90–120 天临时机制，剩余期限未核实 |
| 断连自动撤单 | 无协议级断连撤单 | 后续需自建心跳撤单方案 |
| API 频控 | HTTP 5 req/s（突发 150）；下单 5 actions/s（突发 64）；WS 32/s（突发 96） | 本期仅公开行情，不发单 |
| min_notional / tick / lot | `SOL-USD`：`tickSize=0.001`，`sizeIncrement=1e-8`，`minNotional=50`，`maxLeverage=20` | 3000u 满足拆 2–3 档名义门槛 |
| 合约规则（资金费/杠杆） | 整点小时结算资金费；最大杠杆 20x（`SOL-USD`） | 资金费符号约定待回测前人工复核 |
| 网关 RTT（P50/P95/P99） | 未核实（须实测） | |
| 标的候选（1–2 个） | `SOL-USD`、`BTC-USD`（公开行情录制候选） | 典型点差与 Lead-Lag 未测 |
