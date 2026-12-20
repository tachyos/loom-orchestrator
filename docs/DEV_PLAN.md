# Loom 分层准入与双工厂开发计划

> 文内版本 **v0.1**（2026-12-20）。

**数据安全和性能两手都要抓，两手都要硬，数据安全和性能在我们的生态系统中永远都是第一位重要的。**

本计划补充[架构](ARCHITECTURE.md)和[调度控制律](SCHEDULING.md)，承接 [生态备忘录](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/memo/INFERENCE_CORRECTNESS_AND_TENANCY/INFERENCE_CORRECTNESS_AND_TENANCY_MEMO.md)和[联合计划](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/memo/AI_FACTORY_RUNTIME_ORCHESTRATION/JOINT_DEVELOPMENT_PLAN.md) 的 A 线。工作项均待验收。沿用现有开发与端口规范。

| 步骤 | 交付和代码入口 | 验收与拒绝路径 |
|---|---|---|
| L1 · CT0 | 对齐 CT0 规范化意图、授权范围和正确性契约，建立固定时钟及旧格式样例。保留推理双引用 | 缺项目、域或作用域的旧输入只能留在明确受限的原场景。未声明精度、变体或隔离能力不能进入新路径 |
| L2 · CT2 | `crates/loom-core/src/lib.rs` 的 `Cell.submissions` 从全局字符串集合改为租户键至意图、归属和结果的原子登记。所有 Run 查询、日志恢复和迁移同样验权。维护并校验分域活动计数，替换全量遍历 | CT-T04 并发首提、同键改参、跨租户同键、同租户跨项目、降权重试、故障重放。不得重复创建、泄露或多扣。旧键无可信归属时隔离迁移 |
| L3 · CT2 | Factory 发行带期限的资源份额，Cell 本地预留，根预算约束子调用。冻结、缩额、失联和跨 Cell 迁移保留在途账 | CT-T05、08、11。模拟双 Cell 断连、时钟偏差、重复确认、取消与代次切换，逐事件校验所有维度守恒，未经确认释放不得再次分配 |
| L4 · CT2 | `Scheduler::choose` 与 `warp_adapter` 消费 CT1 的真实事实和 Infer 计划，签发有限 RouteScope，接收 Aware 与 Warp 的独立重验结果 | CT-T01–03、05、06、12。空候选、错域、过期、受拒 Prefill 无 Decode。草稿验证前无输出，可选提示丢失仍可走同基线 |
| L5 · CT2–4 | `facts.rs` 中 `UsageRecord` 补全范围和评价关联。分开数据完成、结果提交、工具意图与不确定回执，按版本增量结算并投影 Console | CT-T07、09、10。无回执不自动重投，迟到评价不重算消耗。切换项目后旧结果不可见，停机后可追偿 |
| L6 · CT5 | CT4 十一项验证通过后，对照四种调度输入及 A–F。固定模型、策略、负载与总资源，分租户统计等待、预留、热路径 CPU、有效产出和尾延迟 | 任何受保护租户未证非退化时维持已验证基线。撤销新签发，围栏旧尝试并对账，保留日志与修订 |

每步提交样例输入、策略和计划版本、独立预期、实际事件、拒绝原因及回滚轨迹。先做本机确定性并发与重放，再做回环服务、Mac 与 Spark 分设备验收。两节点证据不代表多 Cell 一致性或大规模公平性。

## 更改记录

- v0.1（2026-12-20）：建立租户提交、分层额度、执行重验、结算和双工厂测试工作项。
