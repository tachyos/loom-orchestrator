# Loom Orchestrator 本机开发切片

当前可在本机验证的部分是 `loom-core` Rust 参考实现。它不宣称已经具备分布式共识、真实 Tachy 数据面、GPU 调度、外部副作用权威或跨 Cell 生产恢复。

## 构建和测试

```sh
export PATH="/opt/homebrew/bin:/opt/homebrew/sbin:$HOME/.local/bin:$PATH"
rustfmt --edition 2024 crates/loom-core/src/lib.rs
cargo test
```

## M1 本机流程示例

当前可以在单进程内验证以下流程。

```text
Submit Run
  → RunSubmitted event
  → Queue → Active
  → Reserve Quantum
  → Commit Quantum
  → Release Quantum
  → Replay EventJournal
```

`MockClock` 允许测试租约过期而无需等待真实时间。旧 `run_epoch` 的 Quantum 预留、提交和释放都会被拒绝。

## 当前实现

- Run 和 Cell 的确定性内存状态机
- submission key 幂等检查
- run epoch 迁移和旧 epoch 拒绝
- 根预算、租户并发和事件状态上限
- 先进行硬约束过滤，再按 Warp Factor 排序
- Warp Factor 的环境纪元、策略版本、置信度和过期检查
- `ReplayFullPrefix` 与控制面重新编译动作的可序列化候选
- ScheduleDecision JSON 回环测试
- MockClock、RunEvent、EventJournal 和确定性 replay
- ExecutionQuantum 的 reserve、commit、release、expire 和 epoch 检查
- LocalOrchestrator 将 Run、事件史和 Quantum 组合成可重放单进程流程
- 迁移只能从 `Suspended` 安全点开始，Active 运行必须先暂停并释放当前执行资源
- Completion 必须携带 fencing token，UsageRecord 按 completion_id 幂等派生
- `tools/check_local_joint_runner.py` 在兄弟 Warp 仓库可用时校验三份共享 Schema 的字段一致性

模型建议和 Warp Factor 不能越过权限、布局、租约、环境纪元和预算约束。
