# Follower 选所经济账审计：Fermi

- 交易所名称：`fermi`
- 审计日期（UTC+8）：`2026-11-30`
- 审计结论：`INCONCLUSIVE`（当前配置已暂停录制）

| 审计项 | 核实结果 | 备注 / 缺口 |
| :--- | :--- | :--- |
| Maker 费率 | -3 bps（-0.03%，全市无分档） | |
| Taker 费率 | 6 bps（0.06%） | |
| 积分 / 流动性挖矿 | ALIEN Points（Draft，未写可兑现金） | 不得并入 Alpha |
| Post-Only / ALO | 支持 `PostOnly`（揭示时成交则整单丢弃）及 `PostOnlySlide` | |
| 批量挂撤 | 无用户级原子多档下单；默认仅 6 个挂单槽 | |
| 撤单优先 / 队列规则 | POSq 序列 FIFO；撤单为独立 intent 不可插队 | 文档健康揭示约 1–2s；直连有数十 slot speed-bump |
| 断连自动撤单 | 无协议级断连撤单 | |
| API 频控 | 中继约 50 intent/秒（突发 200） | |
| min_notional / tick / lot | 未核实（`harness.fermi.exchange` TLS/500 及 DNS 解析失败） | 实时 tick / `min_order_size` / `fee_penalty` 均未核实 |
| 合约规则（资金费/杠杆） | 连续计提资金费，无整点小时结算 | |
| 网关 RTT（P50/P95/P99） | 未核实（须实测） | |
| 标的候选（1–2 个） | `SOL-PERP`、`ETH-PERP`、`BTC-PERP` | 暂未启用录制 |
