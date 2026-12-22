# Loom Orchestrator

> 文内版本 **v0.10**（2026-12-20）。

Loom Orchestrator 编排跨多次推理和工具调用的任务。它要在阶段边界判断，继续等当前节点、换到空闲节点恢复，还是留出资源给别的任务，哪种安排能让更多工作按时完成。当前参考实现只验证本机决策与记账行为，集群性能待测。

## Tachy 生态核心原则

**数据安全和性能两手都要抓，两手都要硬，数据安全和性能在我们的生态系统中永远都是第一位重要的。**

按生态纪律 D-E38，数据安全与计算正确性是计算的基本前提。Tachy 相对同类系统的竞争优势，只能由同等约束下可复现的端到端性能和计算效率净收益证明。见[架构设计](docs/ARCHITECTURE.md)和[开发计划](docs/DEV_PLAN.md)。

所有设计、实现和性能优化都必须先保持数据身份、权限、完整性、隔离、计算正确性、回退和审计，再在相同安全边界内追求性能。不得以性能收益换取数据泄露、错误计算、权限扩大、不可审计副作用或未经验证的正确性。

**Loom** 的含义是把逻辑运行、资源、状态、数据路径和质量目标织成一条可恢复的执行线。它是 Token 工厂与 Agent 工厂的调度和编排层，管理 Factory、Cell、Run、RuntimeActivation、ExecutionQuantum、Continuation、预算、公平性和故障恢复。它不是通用 Kubernetes 的替代品，也不进入模型逐 Token 热路径。

Tachy 对应中文“跃迁”，表示生态追求高速的数据与计算协同。Warp 对应中文“曲率”，表示执行封体跨越节点和资源域时保持状态、权限和运行纪元一致。Loom 将这种曲率执行空间称为 `Warp Bubble`，并以 `Warp Factor` 表示候选动作相对于基线的质量有效产出收益估计。

Loom 与 [Warp Runtime](https://github.com/tachyos/warp-runtime/blob/main/README.md) 配套使用。Loom 作全局和 Cell 级决策，Warp 作节点执行和隔离。Tachy 数据层负责 DataObjectRef、DataDemand、DataLease、PlanBundle、Completion 与数据正确性。Loom 只提交数据需求和偏好，不复制数据身份或执行计划权威。

## 设计承诺

- 可行性先于优化。租户、能力、布局、权限、预算、资源和环境纪元不满足时，不能靠低成本估计绕过。
- 运行与执行分离。Run 表达长期逻辑工作，Activation 表达一次 Provider 实例，Quantum 表达一次活跃资源租约。
- 一次只有一个业务写权威。`run_epoch` 和 fencing 拒绝旧执行的迟到写入。
- 等待时按需让出资源。保留任务进度，结合等待时长、其他任务的需求和恢复代价决定是否释放，按节点实际清理回执更新可用容量。
- 人工干预默认后置。对可验证的状态转换、重试、回退和资源释放自动决策，对外部不可逆副作用、策略冲突和不确定结果预留人工确认。
- 价值以有效产出衡量。Token 工厂关注合格 Token 和 SLO，Agent 工厂关注成功任务、恢复质量和副作用正确性。
- 计量和控制台旁路化。UsageRecord 异步派生，不能成为执行或安全回退的同步依赖。

## 目录

- `docs/ARCHITECTURE.md` 工厂、Cell、运行对象、控制回路和接口
- `docs/FRONTIER_REVIEW.md` 外部前沿、对照和取舍
- `docs/SCHEDULING.md` 准入、评分、数据需求委托和公平性
- `docs/WEB_CONSOLE.md` Web 控制台、模型控制接口和人工监督
- `docs/WEB_CONSOLE.md` 也定义模型制品获取、部署、测试和文本优先编排入口
- `docs/VALIDATION.md` A0—A4 验证方案与故障矩阵
- `schema/` v0.3 的 Loom 逻辑 Schema，保留 v0.1、v0.2 兼容 Schema
- `examples/` Token 工厂与 Agent 工厂的最小调度输入
- `src/README.md` 当前实现边界
- `docs/LOCAL_DEVELOPMENT.md` 本机 Rust 构建、测试和能力边界

## Warp 对象

| 名称 | 中文称呼 | Loom 中的作用 |
|---|---|---|
| Warp Runtime | 曲率运行时 | 节点执行和 Provider 运行系统 |
| Warp Bubble | 曲率泡 | 一次隔离的执行空间，产品层对应 `ExecutionEnvelope` |
| Warp Profile | 曲率配置 | 不可变的 Provider、制品、能力和安全组合 |
| Warp Capsule | 曲率封装 | 续体和状态引用的迁移材料 |
| Warp Factor | 曲率因子 | Loom 对候选动作的动态收益估计 |

`Warp Factor` 只在硬约束通过后参与排序。它带有环境纪元、校准来源、置信度和有效期，不参与数据正确性判定。

## 关系图

```text
Factory 管理面
  ├── RuntimeProfile / Provider Registry / Artifact Catalog / Policy
  └── UsageRecord / Audit / Capacity
          │
          ▼
Cell 运行控制面
  ├── Run Journal / RunEpoch / Continuation
  ├── Admission / Fairness / Quota / Recovery
  └── ExecutionQuantum / RuntimeActivation
          │
          ▼
Node → Warp Runtime → Provider
          │
          ▼
Tachy Data Layer
DataObjectRef / DataDemand / PlanBundle / Completion
```

## 状态

- 设计基线已建立
- Schema 与示例可离线解析
- `loom-core` 已实现确定性内存 Cell、Run 状态机、提交幂等、epoch fencing、根预算、硬约束调度、Warp Factor 过期检查、事件史 replay 和 Quantum 租约生命周期
- 分布式共识、事件日志、Tachy 数据面、Provider SDK 和真实硬件接入尚未实现
- 远端仓库创建与发布需另行完成，当前已建立本地 Git 仓库并提交

## 离线检查

```sh
python3 tools/check_design.py
export PATH="/opt/homebrew/bin:/opt/homebrew/sbin:$HOME/.local/bin:$PATH"
rustfmt --edition 2024 crates/loom-core/src/lib.rs
cargo test
```

## 开源策略与许可

按 D-E39，Tachy 计划通过开源软件发展新一代智算集群生态。Loom 的开源目标是让开发者能接入已有执行系统，重放调度决定，复核各租户的有效产出，并通过公开接口接入 Tachy Data Layer 的标准系统实现。各项软件的公开范围和许可以实际发布版本为准。

本仓库采用 Apache License 2.0，完整条款见 `LICENSE`。

我们保留调整、修改开源策略和许可条款的权利。调整后的策略和条款适用于其公布后的版本；既有版本仍以发布时附带的许可条款为准。

## 更改记录

- v0.10（2026-12-20）：按 D-E38、D-E39 说明阶段调度的收益目标、等待取舍和开源范围。

- v0.8（2026-12-18）：加入 PlanDraft、DeploymentPlan、模型制品部署阶段 Run、Canary、健康、正确性、性能测试和配置文件权威边界。

- v0.6（2026-12-18）：加入 MockClock、EventJournal、确定性 replay、ExecutionQuantum 和 LocalOrchestrator 单进程流程。
- v0.7（2026-12-18）：加入 Agent 背压、ToolRun 顺序、Completion fencing token、UsageRecord 幂等派生和 Loom/Warp 共享契约字段审计。
- v0.5（2026-12-18）：加入 `loom-core` 本机 Rust 参考实现、v0.3 调度 Schema、硬约束调度测试和本机开发说明。
- v0.4（2026-12-17）：补充 Tachy 生态核心原则的显式约束，并与数据安全、计算正确性和性能验证边界对齐。
- v0.3（2026-12-17）：加入 Web 控制台、模型控制接口、人工审批、模型行为监督、审计链和控制台旁路化边界。
- v0.2（2026-12-16）：统一 Tachy“跃迁”和 Warp“曲率”的命名语义，增加 Warp Bubble、Warp Profile、Warp Capsule 与 Warp Factor 的编排边界，并更新执行容器路径。
- v0.1（2026-12-15）：建立 Factory、Cell、Run、Quantum、Agent 编排和离线检查设计。
