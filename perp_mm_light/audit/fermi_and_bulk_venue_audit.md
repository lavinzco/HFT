# Follower 选所经济账审计：Fermi & BULK（截至 2026-11-30 UTC+8）

> 状态声明：两家结论均为 `INCONCLUSIVE`。本期仅授权录制公开行情，严禁锁定为 Follower 或开展策略/实盘开发。

| 审计项 | Fermi（状态：INCONCLUSIVE） | BULK（状态：INCONCLUSIVE） |
| :--- | :--- | :--- |
| **Maker 费率** | -3 bps（-0.03%，全市无分档） | Growth Mode 下 0 bps（份额返佣 -0.2/-1.0/-1.5 bps，阶段政策剩余期限未核实） |
| **Taker 费率** | 6 bps（0.06%） | 3.5 bps |
| **积分 / 挖矿** | ALIEN Points（Draft，未写可兑现金，不计入 Alpha） | 未核实 |
| **Post-Only / ALO** | 支持 `PostOnly`（揭示时成交则整单丢弃）及 `PostOnlySlide` | 支持 `tif=ALO`（严格 Post-Only）及 `ALO_SLIDE` / `ALO_JOIN` |
| **批量挂撤** | 无用户级原子多档下单；默认仅 6 个挂单槽 | 同批次优先级：先撤、再 ALO、后普通单；单笔 actions 上限未核实 |
| **撤单优先 / 队列** | POSq 序列 FIFO；撤单为独立 intent 不可在同 FIFO 插队 | Taker 至少 25ms Speed Bump（90-120天临时机制，剩余期限未核实）；纯 ALO 立即执行 |
| **断连自动撤单** | 无协议级断连撤单 | 无协议级断连撤单 |
| **API 频控** | 中继约 50 intent/秒（突发 200） | HTTP 5 req/s（突发 150）；下单 5 actions/s（突发 64）；WS 32/s（突发 96） |
| **min_notional / tick / lot** | `harness.fermi.exchange` TLS/500 探测失败，实时 tick / `min_order_size` / `fee_penalty` **未核实** | `SOL-USD`：`tickSize=0.001`，`sizeIncrement=1e-8`，`minNotional=50`，`maxLeverage=20` |
| **合约规则** | 连续计提资金费，无整点小时结算 | 整点小时结算资金费 |
| **网关 RTT** | **未核实**（文档 FAQ 写健康时端到端约 1-2s，直连另有数十 slot speed-bump） | **未核实**（单次探测 `/l2book` 盘口 70.691/70.692 为 1 tick，不可外推为典型点差） |
| **标的候选** | `SOL-PERP`、`ETH-PERP`、`BTC-PERP`（公开行情待录） | `SOL-USD`（公开行情待录） |