# Local Joint Runner

这是 Loom 与 Warp 的本机联合流程示例目录。它只使用逻辑合同和 Mock Provider，不连接 GPU、网络、Docker、Podman、真实 Tachy 数据面或外部工具。

推荐流程如下。

```text
Loom Submit Run
  → ScheduleDecision
  → ExecutionQuantum
  → Warp NodeAgent
  → StateBinding validation
  → MockInferenceProvider
  → Completion
  → UsageRecord
  → EventJournal replay
```

联合测试必须保持以下顺序。权限、租户、布局、epoch、能力和租约检查先于性能估计。无法验证时进入 Replay 或明确失败。
