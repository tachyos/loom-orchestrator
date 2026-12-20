# Loom 调度与编排控制律

> 文内版本 **v0.8**（2026-12-20）。以下控制律是设计目标，尚无实测参数。

## 1. 决策周期

## Tachy 生态核心原则

**数据安全和性能两手都要抓，两手都要硬，数据安全和性能在我们的生态系统中永远都是第一位重要的。**

所有设计、实现和性能优化都必须先保持数据身份、权限、完整性、隔离、计算正确性、回退和审计，再在相同安全边界内追求性能。不得以性能收益换取数据泄露、错误计算、权限扩大、不可审计副作用或未经验证的正确性。

Loom 只在提交、阶段边界、等待结束、节点故障、资源租约临近到期和显式迁移请求时作决策。它不在每个 Token 或每个 GPU kernel 上查询全局控制面。

节点执行回路负责 Provider 和引擎。Cell 回路负责 Run、Quantum、挂起、恢复、迁移和程序公平。Factory 回路负责 Profile、容量、版本、质量评价和长期配额。三条回路通过版本化事实和有界租约连接。

## 2. 硬约束过滤

候选动作在排序前必须满足

- 租户、CapabilityGrant 和数据位置权限
- 模型、程序、KV Schema 和布局兼容
- Provider、GPU、NIC、NVMe 和沙箱已验证能力
- CPU、GPU、HBM、DRAM、网络、NVMe 和租户配额
- RunEpoch、StateLease、DataLease 和 Completion 语义
- 质量、截止时间、恢复和外部副作用策略
- 环境纪元和 PlanBundle 仍然有效

任何硬约束失败都不能通过低成本评分绕过。

### 2.1 先确定可行域，再估算收益

- 以已验证的授权快照、计划与端点事实交集为准。有效截止为各项到期的保守最小值，扣除跨时钟不确定性。`now >= expiry` 失效。缺少必要隔离、计算契约、批准、有效配额或新鲜证据时剔除。旧范围仅可做被允许的清理。
- 稳定前缀身份由 Connector 和数据层提供依据。语义分数只提示获准的预取或草稿，不能提升复用权限。按候选分别核算复制、重算、目标验证、排队和干扰的净成本。短请求、精确命中或拥塞直接绕过可选优化。
- 每一窗口型资源满足 `已消费 + 正在预留 + 各 Cell 可用余额 + 未分配余额 ≤ 硬限`，同一单位只在一格。瞬时资源核对占用、预留、可用与物理上限。对父级、子级和池分别验算，保证额度优先，弹性按策略回收，系统恢复准备金单列。
- 上限 100、两处各 40、未分配 20。甲已用 15 后失联，剩余 25 不能发给乙。到期停止新用，未知消耗先保守占账。回收瞬时资源须另等释放或隔离证据。重分配要能证明已收回，不能靠更改策略版本重复发放。
- 每租户独立观测合格产出与尾延迟，按窗口检查等待、饥饿与份额。目的函数只能在满足所有受保护租户约束的候选内优化。跨域总吞吐提高不能抵消其一超限。

## 3. 候选动作

```text
ContinueLocal
RemoteLoadAndResume
PrefetchThenResume
MigrateAndResume
SuspendAndRelease
ForkReadOnly
ReplayFullPrefix
CompileOrRecompileInControlPlane
RejectOrExplicitDegrade
```

`LocalReuse`、`RemoteLoad`、`Prefetch`、`Offload` 和 `Recompute` 是 Tachy 数据层的路径结果。`ReplayFullPrefix` 表达编译计划或状态契约不能安全复用时的正确性回退。`CompileOrRecompileInControlPlane` 表达控制面编译任务，不能同步进入 Token、Decode 或 GPU 热路径。Loom 只表达数据需求和上层保留偏好。

## 4. 成本分解

恢复或继续的预计时延至少分解为

\[
T_a = T_{queue}+T_{lookup}+T_{transfer}+T_{conversion}+T_{execute}+T_{merge}+T_{interference}+E[T_{fallback}]
\]

货币成本、能耗、介质磨损和风险单独记录，不能在未说明权重时直接相加。每个估计携带环境纪元、校准样本和有效期。没有可用估计时使用保守回退。

## 5. 价值与公平

硬约束过滤后使用显式策略选择动作

\[
a^* = \arg\max_a [\Delta U_{goodput}(a)-\lambda_c C_a-\lambda_e E_a-\lambda_w W_a-\lambda_r R_a]
\]

`goodput` 以合格 Token 或成功任务定义。公平性以根 Run 为单位，使用主导资源份额、优先级和等待老化。迁移设置最小驻留期、收益滞回、每 Run 迁移预算和失败冷却时间，避免预测抖动造成来回迁移。

### 5.1 Tachy Data Layer 性能承诺

数据层可选地为 `DataDemand` 返回 `DataPerformanceCommitment`。Loom 只保留引用和有界证据，不复制数据身份。

```text
Estimate     → 软信号，只能使用带 calibration_ref 的 penalty 排序
Reservation  → 条件承诺，可在 deadline/max_queue_wait 门中使用
```

两种类型都必须绑定需求、布局、环境纪元、证据、签名和过期时间。`Reservation` 的
前置条件不满足时，候选必须被拒绝或走已验证回退。没有承诺时，Loom 采用保守估计或
重算路径。原始毫秒、字节和带宽不直接相加，必须经过版本化校准。

承诺只在准入、阶段边界和安全点使用。Loom 不在逐 Token 或 GPU kernel 路径同步请求
数据层。实际完成以数据层 `Completion` 为准，`PartialHit`、完整性未知、消费者不可见、
旧租约或旧 fencing 都不能发布为 `data_ready_sync`。承诺违约记录为性能事实，不能被
改写为计算成功或数据正确性事实。

### 5.2 Warp Factor 评估

Loom 将候选动作的质量有效产出与基线进行比较，形成 `WarpFactor`。它是调度解释和策略校准的派生事实，不能代替硬约束。

```text
WarpFactor {
  factor_id
  scope
  baseline_ref
  candidate_action
  value
  confidence
  environment_epoch
  policy_revision
  calibration_ref
  expires_at
}
```

Token 工厂可以把合格 Token、TTFT、TPOT、数据就绪和恢复流量纳入估计。Agent 工厂可以把成功任务、JCT、工具等待、恢复次数和副作用风险纳入估计。估计失效时使用保守路径，不改变运行正确性。

### 5.3 Loom 动态性能感知与数据层承诺的联合控制

Loom 自己维护运行时动态性能观测，Data Layer 提供可选的前馈承诺。两者的职责不同。

| 层 | 主要问题 | 典型输入 | 典型动作 |
|---|---|---|---|
| Data Layer 承诺 | 数据路径在条件成立时能否达到目标 | `DataDemand`、布局、队列、带宽、数据预算、Reservation | 数据路径准入、预取、远端读取、重算选择 |
| Loom 动态感知 | 当前整个系统是否仍然按预期运行 | TTFT、TPOT、E2E、GPU 空转、Quantum 等待、Provider 状态、Completion、SLO 风险 | 重排候选、迁移、扩缩容、排空、暂停、回退 |

联合控制律如下。

```text
hard_gate = security ∧ correctness ∧ permission ∧ lease ∧ layout ∧ budget
data_gate = optional_estimate_or_required_reservation(DataPerformanceCommitment)
runtime_feedback = observe(Loom, Warp, Provider, Completion, Data Layer)
candidate_score = calibrated_goodput(runtime_feedback)
                  - calibrated_data_cost(data_gate, runtime_feedback)
decision = choose(hard_gate, data_gate, candidate_score, fairness)
```

承诺是前馈信息，动态观测是反馈信息。承诺和实际观测冲突时，当前运行以安全事实和实际 Completion 为准，未来决策降低该承诺的校准置信度。两者不能互相覆盖身份、租约和完成语义。

动态感知只在提交、阶段边界、批次边界、租约临近到期、SLO 风险升高、节点事件和承诺违约时进行全局评估。逐 Token 路径只保留本地轻量计数器，避免性能监控本身成为热路径瓶颈。

### 5.4 TachyAware 语义路由阶段门

Loom 在阶段边界签发 `RouteScope`，其中固定租户、RunEpoch、Quantum、候选端点、预算、回退集合、策略版本、环境纪元和有效期。TachyAware 只在该范围内执行热路径候选选择。Loom 不把队列深度、KV 命中或 Warp Factor 直接视为授权事实，也不允许路由器扩大候选集或修改 RunEpoch。

收到 `RouteDecision`、拒绝或性能证据后，Loom 只在安全点更新阶段计划、排空、迁移或回退。Data Layer 的 `Completion`、DataLease 和 fencing 证据必须可关联到 RouteDecision。路由器失联时，已签发且未过期的范围可以继续由 Warp 本地硬门激活，新范围停止发放。

验证任务包含签名范围、跨租户拒绝、旧纪元拒绝、环境纪元变化、承诺违约、预算耗尽、部分完成、幂等重放、取消和回滚。每个任务都必须同时保留安全判读与 TTFT/TPOT/E2E/JCT/Data-Ready Latency 等性能证据。

## 6. 大模型参与点

大模型可以生成候选动作、估计工具等待区间、摘要异常、预测状态热度和解释人工确认请求。以下决策必须由确定性策略或人工完成

- 授予或扩大能力
- 改变租户配额和网络出口
- 接受未验证的状态命中
- 放行不可逆外部副作用
- 绕过布局、校验、租约、预算或 fencing

模型建议必须带置信度、来源、过期时间和可追踪的 `policy_revision`。预测错误只能造成额外时延或资源成本，不能改变正确性。

## 7. Agent 背压

背压沿 `ToolRun → AgentRun → root_run` 传播。每一层检查以下上限

- 子运行深度
- 并发工具数
- 在飞外部调用数
- 事件字节和状态字节
- 写入量和恢复流量
- 根预算和租户配额

配额耗尽时只允许有界等待、明确降级或失败。取消后仍需等待外部副作用结算或进入不确定结果。

## 8. 参考控制律

```text
on_run_ready(run):
  scope = authenticate_and_scope(run)
  facts = cell.scoped_snapshot(scope)
  require(current(scope, facts) and compatible_plan(run, facts))
  candidates = feasible_actions(run, facts)
  if candidates.empty:
    return explicit_admission_failure_or_verified_fallback(run)

  commitments = data_layer.performance_commitments_snapshot(run.data_demands)
  candidates = apply_reservation_feasibility_gate(candidates, commitments)
  if candidates.empty:
    return explicit_admission_failure_or_verified_fallback(run)
  scored = [score(action, calibrated_model, run.quality, commitments) for action in candidates]
  decision = argmax(scored)
  demand = to_data_demand(run, decision)
  reservation = debit_once_if_current(scope, run, decision)
  try:
    bundle = tachy_data.prepare(demand, decision.data_performance_commitment)
    lease = reserve(decision.resources, run.run_epoch, bounded_ttl)
    quantum = commit_if_current(scope, decision, lease, bundle.ref, reservation)
    return warp.activate_after_recheck(quantum, run.profile)
  on_failure_or_unknown:
    fence_and_reconcile_attempt_before_refund(run, reservation)

on_failure(quantum):
  tachy_data.cancel_or_settle(quantum.bundle_ref)
  fence_or_release(quantum)
  record_data_performance_violation_if_needed(quantum)
  choose_verified_fallback_or_requeue(quantum.run_id)

on_runtime_observation(run, window):
  facts = merge_local_observations(window, completion_facts, commitment_facts)
  if safety_or_correctness_risk(facts):
    return safe_pause_drain_or_fallback(facts)
  candidates = feasible_actions(run, facts)
  return propose_for_next_safe_point(candidates, facts)
```

## 9. 可解释记录

每个决策保存候选动作、硬约束拒绝理由、评分输入、策略版本、环境纪元、模型建议及其是否采纳、数据层 PlanBundle 引用、租约、结果和回退原因。决策日志支持确定性重放，不要求重新执行模型即可得到相同模型正文。

本例省略错误类型。所有重试依运行、尝试、预留及代次对账。异步反馈只能触发安全点重判，不能直接授权新阶段。参见 [生态备忘录](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/memo/INFERENCE_CORRECTNESS_AND_TENANCY/INFERENCE_CORRECTNESS_AND_TENANCY_MEMO.md)和[联合计划](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/memo/AI_FACTORY_RUNTIME_ORCHESTRATION/JOINT_DEVELOPMENT_PLAN.md)。

## 更改记录

- v0.8（2026-12-20）：加入租户份额守恒、重验、预留失败处理和安全点重判，修复二次过滤后空集合。

- v0.7（2026-12-19）：登记 D-E35 TachyAware RouteScope 签发、阶段级反馈和安全/性能双证据门。

- v0.4（2026-12-18）：加入 ReplayFullPrefix 和控制面重新编译候选动作，明确编译不进入推理热路径。
- v0.6（2026-12-19）：补充 Loom 动态性能感知与 Data Layer 承诺的前馈／反馈联合控制、观测窗口、防抖和安全回退。
- v0.3（2026-12-17）：补充 Tachy 生态核心原则的显式约束，并与数据安全、计算正确性和性能验证边界对齐。
- v0.2（2026-12-16）：增加 Warp Factor 结构化评估和记录要求。
