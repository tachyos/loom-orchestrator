# Loom Orchestrator 架构设计

> 文内版本 **v1.10**（2026-12-20）。
> 文档定位：Token 工厂与 Agent 工厂的任务调度和编排器设计基线。本文消费 Tachy 数据层标准和 Warp 执行容器契约，不重新定义数据身份或节点隔离。

## Console CLI 与联合预检

Console 和 `tachyctl` 只能消费 Loom 的版本化控制 API 与只读能力快照，不能把 Loom 的参考服务健康状态误报为生产调度能力。Loom 的能力快照至少区分硬约束过滤、Warp Factor、运行时动态性能窗口、运行纪元、fencing、幂等和 Completion 账本。当前服务入口可以提供这些能力的只读摘要，其中动态性能窗口、分布式共识和真实 Provider 仍然明确标为未接入。

联合预检由 Console 聚合，Loom 只负责提供本组件事实。预检失败或能力事实陈旧时，Console 和 `tachyctl` 必须阻止性能比较，不能通过调整 Warp Factor 绕过安全、权限、租户、版本、纪元、fencing 或 Completion 闸门。

## 0. 命名语义与 Warp 对象

## Tachy 生态核心原则

**数据安全和性能两手都要抓，两手都要硬，数据安全和性能在我们的生态系统中永远都是第一位重要的。**

所有设计、实现和性能优化都必须先保持数据身份、权限、完整性、隔离、计算正确性、回退和审计，再在相同安全边界内追求性能。不得以性能收益换取数据泄露、错误计算、权限扩大、不可审计副作用或未经验证的正确性。

Tachy 对应中文“跃迁”，表达生态对高速数据与计算协同的追求。Warp 对应中文“曲率”，表达执行封体跨越节点、Cell 和资源域时保持状态、权限和运行纪元一致。

- `Warp Runtime` 是节点执行系统和仓库名称，中文称为曲率运行时。
- `Warp Bubble` 是一次隔离的执行空间，中文称为曲率泡，产品层对应 `ExecutionEnvelope`。
- `Warp Profile` 是不可变的运行组合，产品层对应 `RuntimeProfile`。
- `Warp Capsule` 是续体和状态引用的可迁移封装，产品层对应 `Continuation`。
- `Warp Factor` 是 Loom 计算的动态收益估计，不是正确性依据，也不是固定性能宣传数字。

Loom 负责生成和记录 Warp Factor，Warp Runtime 只执行已经通过权限、能力、布局、租约、预算和环境纪元检查的动作。

## 1. 场景定义

跨仓推理与数据契约的统一边界见生态权威文档 `tachy-ecosystem/docs/CONTRACT_REFERENCE_AND_PLAN_BUNDLE_BRIDGE.md`。Loom 的 `inference_plan_ref` 与 `backend_variant_ref` 只引用部署级 `InferPlan` 和 `BackendVariant`，不引用 TachyInfer 的 `IncrementalPlan` 参考执行器切片。数据执行仍沿 `DataDemand → LogicalPlan → PlanBundle → TransferRequest → Completion` 链路进行。

### 1.1 Token 工厂

Token 工厂把模型、引擎、请求和 KV 状态组成长期运行服务。它的调度单位不是一个裸进程，而是带有模型修订、布局指纹、会话状态、TTFT、TPOT、E2E、数据等待和恢复策略的 `InferenceRun`。

Loom 做以下工作

- 选择兼容的 ModelInstance、Cell、节点和资源租约
- 根据模型、KV 状态、布局和数据路径事实安排 Prefill 与 Decode
- 允许阶段边界的迁移、挂起、预取、重算和降级
- 在不进入逐 Token 热路径的前提下维持程序级公平和容量安全
- 记录合格 Token、SLO、数据等待、恢复流量和资源成本

推理引擎继续负责模型计算、采样和连续批处理。Loom 不实现模型算子。

### 1.2 Agent 工厂

Agent 工厂把一个长期任务表示为 `AgentRun`，把模型调用、工具调用、等待、人类确认、子运行、分叉和补偿表示为可重放事件。Loom 负责运行权威、预算、资源、恢复、工具租约和副作用事实。Agent Runtime Provider 负责模型可见的 Session、Turn、Step 和日志偏移。

Agent 工厂必须允许运行在等待工具、计时器或人工确认期间没有活跃 GPU 或 Agent worker。恢复时，Loom 从 Continuation、Run Journal 和 StateRef 重新准备资源和数据，不依赖原始进程、TCP 连接或 GPU 上下文仍然存在。

### 1.3 共同工厂对象

| 对象 | 作用 | 权威 |
|---|---|---|
| Factory | 制品、Profile、Provider、租户、容量、质量和运营治理 | 管理面 |
| CapacityCell | 故障域、调度局部性和资源核算边界 | Cell 控制面 |
| RuntimeProfile | Provider、制品闭包、能力、布局、沙箱和观测组合 | 版本化制品目录 |
| Run | 长期逻辑工作 | Cell Run Journal |
| RuntimeActivation | 一次 Provider 执行实例 | Loom 与 Warp 联合事实 |
| ExecutionQuantum | 一次活跃资源租约 | Cell 控制面 |
| Continuation | 可序列化恢复位置 | Run Journal 与状态引用 |
| ToolRun | 一次受控工具调用及副作用 | ToolRun 事件史 |
| UsageRecord | 资源、质量、有效产出和副作用的异步账 | Factory 旁路 |
| Warp Bubble | 一次隔离的执行空间 | Loom 发放契约，Warp 节点执行 |
| Warp Capsule | 续体和状态引用的可迁移封装 | Loom 生成，Warp 绑定 |
| Warp Factor | 候选动作的质量有效产出收益估计 | Loom 调度派生指标 |

## 2. 控制平面分层

### 2.1 Factory 管理面

Console 管理租户、成员、委托和配额期望。Factory 核实策略来源、范围、修订和有效期，约束制品、RuntimeProfile、Provider、容量池、质量评价器和下级额度，回报生效状态并汇总 UsageRecord。Factory 不接收逐 Token 调度请求，也不在每次数据传输前同步查询。

Factory 失联时，Cell 只能在已验证的 Profile、策略和租约有效期内继续或安全结束，不能无限延长旧租约，也不能借计费或许可证服务失联扩大权限。

### 2.2 Cell 运行控制面

Cell 保存本地运行目录、Run Journal、RunEpoch、Continuation、预算、执行片和恢复仲裁。全局目录只负责找到归属 Cell。跨 Cell 迁移需要由具备一致性仲裁能力的元数据存储分配新纪元，不能依赖单个进程内自增计数。

服务端按认证主体在租户、项目、工厂和隔离域内鉴权，提交去重在租户内原子登记 `(tenant_id, submission_key)` 和不可变意图摘要。摘要绑定项目、主体授权范围、工作负载、输入版本、计算契约与策略。同键同意图还须有当前访问权才返回原 Run。跨租户同键独立，跨项目未授权访问不返回已有 Run 信息。读取、取消、迁移、恢复和重放沿用这一边界。

配额按租户、资源和窗口分配。Cell 维护本地索引和计数，预留、提交、撤销、重放和在途迁移保持守恒。父 Run 与子 Agent 共享一份根预算。策略缩减时先冻结新增，既有占用和未收回的旧额度继续记账，未确认释放不得再分配。控制律见[调度设计](SCHEDULING.md)。

### 2.3 Node 与 Warp

节点执行层接收已准入的 ExecutionQuantum，调用 Warp 验证 Profile、建立 Activation、绑定数据、运行 Provider、提交 Completion 并结算资源。节点代理可以报告本地事实，但不得创建第二套全局 Run 权威。

## 3. 生命周期和权威

### 3.1 Run 状态机

```text
Created → Ready → Active → Waiting
                  │         │
                  │         └→ Ready
                  ├→ Suspended → Ready
                  ├→ Completed
                  ├→ Failed
                  └→ Cancelled
```

`Active` 必须至少绑定一个有效的 authoritative Quantum。`Waiting` 和 `Suspended` 可以没有 Quantum。运行全部执行片失效后必须转入 Ready、Waiting 或 Failed，不能保持无资源的伪活跃状态。

### 3.2 Quantum 状态机

```text
Proposed → Reserved → Binding → Running
                              ├→ Preempting → Released
                              ├→ Completed → Released
                              ├→ Failed → Released
                              └→ Canceling → Released
```

一个 Run 在一个 `run_epoch` 内最多有一个 authoritative Quantum。其他 Quantum 只能是 `read_only` 或 `data_only`。多个业务写者必须拆成子运行或显式归并点。

### 3.3 运行纪元和 fencing

以下事件增加 `run_epoch`

- 跨 Cell 迁移
- 权威 Cell 切换
- 旧节点仍可能存活的恢复
- 发生无法确认旧写者已退出的接管

新纪元生效后，旧纪元的事件、续体、工具结果、状态绑定和资源释放请求全部拒绝。旧实例可以清理，但不能继续发布业务事实。新 Activation 必须同时匹配 `activation_id`、`run_epoch`、`attempt` 和 `fencing_token`。

### 3.4 安全点和提交顺序

```text
确定结果与状态版本
  → 持久化事件或事务外发记录
  → 更新 Continuation
  → 发布已提交结果
  → fencing 旧执行
  → 完成结算并释放资源
```

实现可以合并持久化步骤，但不能先发布无法由事件史解释的结果，也不能在旧执行仍可写时释放目标缓冲或状态租约。

## 4. Token 工厂调度

### 4.1 请求级与模型级分开

ModelInstance 管理权重、引擎、并行布局和 HBM 驻留。InferenceRun 管理一次请求、会话、采样修订、KV 引用和 SLO。模型实例可以长期驻留，运行可以在模型实例之间排队、迁移或恢复。模型、采样、布局或质量契约不兼容时不得静默迁移。

### 4.2 Prefill 与 Decode

Loom 可以将 Prefill 和 Decode 放在不同资源池，也可以在同池中完成。具体选择依据真实负载、网络、模型和硬件验证。每次只生成阶段级或安全点级 ExecutionQuantum。推理引擎在 Quantum 内继续做连续批处理。

Decode 依赖本次 Prefill 的成功回执、同一计划与尝试、正确的 Token 区间及当前状态可见性。无搬运走本地产生证据，跨池还要核对数据 Completion 和绑定。取消、拒绝、过期、旧代成功或仅有位置提示都不得启动 Decode。推理的正确性契约随 InferPlan 解析，保留原两个推理引用。精确路径缺证时只允许获批的参考计算，否则拒绝。

### 4.3 KV 感知路径

Loom 向 Tachy 数据层提交 DataDemand，并携带布局、截止时间、保留意图和恢复预算。数据层在授权的计划内选择本地复用、远端读取、预取或卸载。需重算时返回原因，由 Loom 在已批准路径内调度。Loom 不把缓存命中率当作正确性依据，也不自建 KV 索引权威。

### 4.4 可选的数据层性能承诺

Tachy Data Layer 的 `DataDemand`、`DataBudget`、`DataLease`、`PlanBundle`、`TransferRequest` 和 `Completion` 是数据层标准的权威对象。Loom 只引用这些对象，不复制 `DataObjectRef`、布局身份、缓存索引或 `data_ready_sync` 语义。

数据层可以针对一个 `DataDemand` 返回带签名、摘要、环境纪元和过期时间的 `DataPerformanceCommitment`。该对象明确区分两种语义。

| 类别 | 语义 | Loom 用法 |
|---|---|---|
| `Estimate` | 基于校准样本的非约束估计 | 通过显式校准值影响候选排序，过期或无法验证时忽略 |
| `Reservation` | 在前置条件、租户配额、布局、租约和有效期内可核验的条件承诺 | 可以作为数据可行性门，违约时进入声明的回退或重规划 |

`DataDemand.data_slo` 是请求目标。只有 `Reservation` 才能被 Loom 当作条件承诺，普通 SLO、`hints`、命中率和模型预测不能被升级为保证。数据层没有返回承诺时，Loom 使用保守基线或经过验证的重算路径，不能因为缺少可选承诺而阻塞数据层采用。

建议的承诺引用包含 `commitment_ref`、`demand_ref`、`commitment_digest`、`class`、`environment_epoch`、`layout_fingerprint`、`expected_data_ready_ms`、`max_queue_wait_ms`、`expected_copy_bytes`、`calibrated_penalty`、`calibration_ref`、`evidence_ref`、`signature_ref`、`verification_ref`、`preconditions_digest` 和 `expires_at`。这些字段是 Loom 的有界证据，不改变数据层对象的所有权。

候选选择固定为以下顺序。

```text
验证租户、权限、对象版本、布局、DataLease、fencing、环境纪元、预算与回退政策
  → Reservation 的前置条件和 deadline/max_queue_wait 可满足性门
  → 过滤 Warp Factor、RuntimePerformanceWindow 和承诺的有效期、签名、摘要、校准状态
  → 使用显式校准的运行时反馈、数据就绪等待、复制字节和恢复代价进行排序
  → 绑定 commitment_ref、DataDemand、InferPlan、Warp Profile 和 Quantum
  → 运行后以 Data Layer Completion 作为实际事实
```

性能承诺不能绕过数据就绪证据。`Completion` 仍必须证明完整语义、兼容布局、完整性、消费者可见性和当前租约／fencing。数据层违约产生 `DataPerformanceViolation` 事实，当前运行只执行预先声明的回退，不把估计误差改写成正确性成功。后续评分校准在异步控制面完成。

Loom 不在 Token、Decode 或 GPU 数据路径同步查询数据层。承诺和运行观测都来自带版本、有效期和来源的控制面或本地窗口快照，准入或安全点绑定，完成时验证本地证据。这样既利用数据层提供的性能承诺，又保持数据层可选、编排器可替换和热路径常数开销边界。

### 4.5 Token 工厂质量

必须同时记录 TTFT、TPOT、E2E、合格输出、格式合规、模型修订、KV 命中分类、数据就绪时延、恢复流量、GPU 空转和失败总体。单 Token 的 logprob 或熵只能作为诊断特征，不能独立定义业务质量。

区分数据 Completion、节点执行回执、业务提交和独立 `QualityResult`。UsageRecord 以租户、项目、Run、尝试、完成与评价版本关联。未评估、抽样估计、失败与获准发布且合格的产出分开统计。拒绝、取消、回退和预取同样记录消耗。迟到评价追加更正，不能重发结果。

## 5. Agent 工厂调度

### 5.1 Agent 业务图与数据 DAG 分域

AgentRun 决定下一步业务动作和工具权限。Tachy Exec 只执行由阶段请求形成的有界数据计划。两者通过明确的请求和 Completion 交换，不把 Agent 业务节点下沉为数据 DAG。

```text
AgentRun 需要状态
  → StateProvider 形成 DataDemand
  → Tachy Exec 执行有界数据计划
  → Completion 返回
  → AgentRuntimeProvider 推进业务续体
```

### 5.2 工具等待和资源释放

工具意图先写入事件史，再创建 ToolRun 和 CapabilityGrant。Agent 等待期间，GPU、模型执行槽和非必要沙箱可以释放。工作区和事件史保留持久版本，KV 由数据层根据 DataDemand 选择保留、卸载或重算。

工具接近完成时，Loom 可以预建 Quantum 和资源租约，但提示只是带过期时间的性能信息，不是正确性事实。预测错误不得造成状态丢失或错误命中。

### 5.3 风扇出和背压

创建子运行、并行工具和外部调用前检查根预算、深度、并发、事件字节、状态配额和 CapabilityGrant。超过上限时进入有界等待、显式降级或失败。模型文本中的创建任务请求不是资源授权。子运行资源必须汇总到根 AgentRun 的公平性账。

### 5.4 副作用协议

```text
PersistToolIntent(run_epoch, idempotency_key, input_version)
  → AcquireToolLease(tool_run_epoch, fencing_token)
  → ExecuteTool
  → PersistToolOutcome(result_or_uncertain)
  → PublishOutcome
  → ReleaseToolLease
```

工具意图绑定租户、项目、Run、逻辑调用、参数摘要、目标版本、委托与审批。重试沿用外部幂等键并重验权限。对非幂等调用若回执丢失，先进入 `uncertain` 并查询结果，不能自动重投。补偿是新的受控操作。语义相似的历史动作不能作当前回执。

## 6. 调度决策接口

Loom 的调度决策是逻辑接口，不指定 RPC 编码

```text
SubmitRun(envelope, submission_key)
AdmitRun(run_id, target_cell, profile_revision)
ProposeQuantum(run_id, resource_request, data_intent)
CommitQuantum(quantum_id, state_binding_epoch)
SuspendRun(run_id, reason)
ResumeRun(run_id, target_constraints)
ForkRun(run_id, fork_spec)
MigrateRun(run_id, target_cell)
CancelRun(run_id, reason)
AppendRunEvent(run_id, run_epoch, expected_sequence, event)
CheckpointContinuation(run_id, run_epoch, event_offset)
DeriveUsageRecord(run_id, quality_result_ref)
ExportRunFacts(run_id, format_version)
```

`ScheduleDecision` 的 v0.2 Schema 增加 `warp_factor`，v0.3 Schema 增加 `replay_full_prefix` 和 `compile_or_recompile_in_control_plane` 候选动作。v0.1 与 v0.2 Schema 继续保留用于兼容旧计划。Replay 是正确性回退，控制面编译任务不得进入 Token、Decode 或 GPU 热路径。

接口约束如下

- 除查询外的运行权威操作必须带 `run_id` 和 `run_epoch`
- `SubmitRun` 在租户内以 `submission_key` 幂等
- `ProposeQuantum` 的资源租约有界、可续期、可 fencing
- `CommitQuantum` 必须绑定数据状态版本和环境纪元
- `CancelRun` 区分取消意图、停止和结算
- `DeriveUsageRecord` 与导出失败不能阻塞已提交事件和安全回退
- DataDemand 只表达数据需求和上层偏好，不能携带第二套缓存身份或完成语义
- DataPerformanceCommitment 只表达可验证的性能证据引用，不能替代 DataLease、Completion 或数据就绪发布谓词

## 7. Provider 与人工介入

稳定内核掌握 Run、RunEpoch、CapabilityGrant、根预算、Run Journal、Quantum fencing、ToolOutcome 和资源释放。以下能力通过 Provider 接入

| Provider | 负责 | 不能取得 |
|---|---|---|
| InferenceProvider | 引擎连接、模型实例、推理调用和流式完成 | 全局公平、RunEpoch、根预算 |
| AgentRuntimeProvider | Session、Turn、Step 和运行时日志 | 资源租约、数据身份、根预算 |
| ToolRuntimeProvider | 沙箱、工具执行和外部回执 | 未提交副作用发布权 |
| ArtifactProvider | 制品和签名验证 | 运行权限 |
| StateProvider | DataObjectRef、DataDemand、Completion | 第二套数据权威 |

InferenceProvider 通过 TachyInfer Adapter Registry 接入具体推理框架。vLLM、SGLang、TensorRT-LLM、TGI 和 DeepSpeed-FastGen 都属于 Provider 内部执行能力。它们负责局部模型执行、批处理、采样和 KV 管理，不取得 Loom 的 Run、Quantum、租约、公平和 fencing 权威。TachyInfer 负责将模型图、状态契约、布局和后端证据编译成不可变 `InferPlan`，Warp 负责在节点上验证并执行该计划。

大模型可以参与候选动作生成、等待区间预测、运行价值估计、异常解释和人工确认摘要。它不能单独授予能力、修改配额、改变网络出口、批准不确定副作用或绕过硬约束。模型提出的动作必须经过 Loom 的确定性策略和能力验证。

## 7.1 Web 控制台与模型控制接口

Web 控制台属于控制和监督面，不进入 Token、Decode 或 GPU 数据热路径。人工用户界面、模型控制接口和运维工具共享版本化的 Query API、Command API、策略引擎和追加式审计链。控制台不直接连接 Provider、GPU、StateBinding、Docker socket 或 Podman socket。

模型默认只读或提出建议。提议经过上下文、策略和人工复核后才执行并校验回执。命令绑定 `command_id`、`idempotency_key`、`expected_version`、`expires_at`、`run_id`、`run_epoch`、作用域、策略修订与意图摘要。High、Critical 要求两位独立人类批准，提议者和模型不能自批。执行前重验，模型不能修改纪元、fencing、能力或审计历史。

控制台读取异步投影，不能阻断授权和额度仍有效的 Run。紧急停止需核验主体、范围并审计原因与结果。审批、分发和撤回流程见 [Console 租户治理](https://github.com/tachyos/tachy-console/blob/main/docs/MULTI_TENANCY.md)。

详细的页面、API、模型工具、审批、脱敏、审计、性能和验收设计见 [`docs/WEB_CONSOLE.md`](WEB_CONSOLE.md)。

## 8. 价值函数与公平

在硬约束过滤后，Loom 可以使用带环境纪元和校准来源的估计进行排序

\[
a^* = \arg\max_a [\Delta U_{goodput}(a) - \lambda_c C_a - \lambda_e E_a - \lambda_w W_a - \lambda_r R_a]
\]

其中成本、能耗、磨损和风险保持独立记录。没有数据时使用保守回退。公平性以根 AgentRun 或 InferenceRun 为单位，结合主导资源份额、优先级和等待老化。高优先级不等于无界抢占。抢占必须在安全点发生，并计入恢复成本和失败总体。

数据层提供的 `calibrated_penalty` 只能在硬约束和承诺有效性通过后进入价值函数。原始毫秒、字节、带宽和能耗不允许未经单位校准直接相加。排序必须保留数据等待、复制、回退、风险和实际有效产出等分项，以便复盘数据层贡献，避免把框架或模型收益错误归因给数据层。

## 8.1 Warp Factor

Warp Factor 是一个带上下文的派生估计，用于比较候选动作相对于明确基线的质量有效产出。它可以使用以下形式表达

\[
F_{warp} = \frac{U_{candidate}}{U_{baseline}}
\]

其中的 `U` 需要同时考虑合格 Token 或成功任务、服务等级、数据就绪时延、恢复成本、能耗、介质磨损和副作用风险。Warp Factor 必须记录以下信息

- `baseline_ref` 和候选动作
- `environment_epoch` 和 `policy_revision`
- 校准样本、置信度和过期时间
- 候选动作是否经过 Loom 采纳
- 结果、回退原因和实际有效产出

Warp Factor 只能在硬约束过滤之后参与排序。没有校准数据时使用保守回退。Warp Factor 不能替代布局校验、数据就绪证据、权限检查、资源租约或 fencing。

## 8.2 Loom 动态性能感知

Loom 必须具备独立的动态性能感知能力。它观察的是整个运行系统在当前环境中的实际反馈，范围包括计算、数据、排队、通信、内存、Provider、节点和业务质量。数据层承诺只描述数据层在条件成立时的前馈能力，不能覆盖执行期间出现的 GPU 降频、Provider 排队、连续批处理变化、网络拥塞、租约等待、重算、故障恢复或 Token 质量变化。

Loom 的动态感知至少维护以下四类信号。

| 信号 | 例子 | 来源 | 用途 |
|---|---|---|---|
| 直接观测 | TTFT、TPOT、E2E、JCT、GPU 空转、Quantum 等待、Completion 时延、数据就绪时延 | Loom、Warp、Provider、Data Layer Completion | 当前运行反馈和安全阈值 |
| 窗口统计 | p50/p95/p99、EWMA、滑动窗口吞吐、排队增长、错误率、回退率 | Loom Control Plane | 近期趋势和抖动控制 |
| 预测估计 | 下一安全点的 goodput、恢复成本、迁移收益、数据等待、SLO 违约风险 | Loom 校准模型 | 候选排序和预建 Quantum |
| 事件信号 | 节点降级、GPU reset、环境纪元变化、承诺违约、Provider 版本漂移 | Loom、Warp、Console、Data Layer | 触发重规划、排空或回退 |

动态感知遵循四层控制门。

```text
安全与正确性门
  → 资源和预算可行性门
  → DataPerformanceCommitment 的前馈和 Reservation 门
  → Loom 动态观测、预测和反馈排序
```

Loom 的动态信号可以降低 Warp Factor、触发安全点迁移、调整批次或并发、预建数据需求、延迟低价值工作、排空节点、切换 Profile、进入 Replay 或暂停运行。动态信号不能授予新权限、延长已过期租约、改变 DataObjectRef、绕过布局和完整性检查，不能把不确定 Completion 变成成功。

### 双层性能控制律

建议将一个候选动作的性能输入分为两层。

```text
前馈层 = DataPerformanceCommitment
反馈层 = Loom Runtime Performance Observation

可行性 = 硬约束 ∧ Reservation 前置条件 ∧ 当前资源可用
排序值 = WarpFactor(近期实际观测) - DataPenalty(承诺与实际数据代价)
```

Data Layer 的承诺用于回答“在条件成立时，数据路径预计能提供什么”。Loom 的动态感知用于回答“当前整个系统实际上发生了什么，以及下一步是否还值得继续”。

两者必须保留独立身份和独立证据。承诺违约不得直接覆盖 Loom 的观测，Loom 的观测也不能修改数据层的 `Completion`。系统可以记录 `commitment_prediction_error`，用于后续校准。

### 控制周期和防抖

动态感知不应逐 Token 触发全局重调度。建议采用以下控制周期。

- Token 或 Decode 热路径只产生低开销计数器和本地时间戳。
- Provider 或 Warp 在 Quantum、阶段边界和批次边界汇总观测。
- Loom 在固定窗口、SLO 风险升高、资源租约临近到期、节点事件或承诺违约时评估。
- 迁移和 Profile 切换必须设置最小驻留时间、收益滞回、失败冷却和每 Run 迁移预算。
- p99 尾延迟和安全事件可以触发快速路径，但快速路径仍然只能选择预定义的安全动作。

### 动态感知的保守策略

当观测不完整、延迟过高、样本不足或模型置信度不足时，Loom 采用保守策略。

- 不把缺失指标解释为低负载。
- 不把短期吞吐尖峰解释为稳定收益。
- 不把数据层承诺当成已完成的数据事实。
- 不根据单个异常样本立即迁移或扩缩容。
- 不因 Console、观测或计量系统失联而扩大权限。

Loom 可以使用时间窗口和置信区间做性能决策，但所有估计都必须绑定环境纪元、策略版本、采样窗口、校准引用和有效期。

本仓的 Rust 参考切片以 `RuntimePerformanceWindow` 表示这类反馈。它包含运行纪元、环境纪元、策略版本、窗口范围、样本数、TTFT、TPOT、E2E、GPU 空转、Quantum 等待、数据就绪、Goodput、错误率、置信度、校准引用和有效期。该切片只验证关联和评分边界，不宣称已经连接真实 GPU、Provider 或分布式观测系统。

有效产出可以按以下形式核算

\[
G_Q = \frac{1}{\Delta T} \sum_r V_r Q_r \mathbf{1}[SLO_r]
\]

Token 工厂把价值分解为合格 Token，Agent 工厂以成功任务为主。两种工厂不能直接把 Token 数和任务数相加而不说明价值权重。

## 9. 失败语义

| 故障 | Loom 必须保持的事实 | 允许的退化 |
|---|---|---|
| 节点失效 | 新纪元唯一可写，旧执行 fenced | 重新排队、重算、恢复流量 |
| GPU reset | 未完成硬件队列不迁移 | 重建模型或请求上下文 |
| KV Miss | 显式 Miss 或部分命中 | 增加 TTFT |
| 数据校验失败 | 不发布对象，不伪造成功 | 重算或失败 |
| Cell 失联 | 未获新纪元的写入保持不可用 | 暂停迁移和新写入 |
| Factory 失联 | 使用有效缓存策略和有界租约 | 停止新准入 |
| 工具崩溃 | 结果未知或失败，不假定无副作用 | 查询、补偿或人工处理 |
| 计划漂移 | 拒绝盲目执行，走验证回退 | 阶段边界重编译 |
| 风扇出超限 | 背压、降级或拒绝 | 降低并行度 |
| 旧 Activation 迟到 | 丢弃旧结果和释放请求 | 额外清理时间 |

## 10. 运行输出

Loom 产生可导出的 RunEvent、Continuation、Quantum、Activation 关联、QualityResult、FailureClass 和 UsageRecord。它不把模型正文、所有流式分片或敏感工具结果无条件复制到 Run Journal。大对象使用 TachyFS 等数据服务并以版本化引用关联。

## 10.1 模型部署和文本优先编排

模型下载、部署、运行和测试属于可重放的控制面工作流。Console 接收人工或授权模型提交的 `PlanDraft`，Loom 的确定性 Planner 将其编译为不可变 `DeploymentPlan`。模型文本不能直接成为运行命令，也不能提供任意下载地址、Shell、Docker CLI 或私钥。

一个 `DeploymentPlan` 至少绑定 `source_draft_digest`、`artifact_manifest_digest`、`runtime_profile_revision`、`plan_revision`、`policy_revision` 和 `expected_version`。Planner 在生成执行 Run 前检查租户、来源、签名、摘要、许可证、SBOM、撤回状态、节点 Provider 能力、CPU、统一内存、存储、网络和测试预算。

部署由 Loom 以阶段级 Run 编排

```text
StageArtifact → VerifyArtifact → PrepareCache → WarmModelInstance
  → CanaryActivation → HealthCheck → CorrectnessTest → PerformanceTest
  → Approval → Activate → PublishEvidence
```

每个阶段都有 `run_id`、`run_epoch`、`submission_key`、`idempotency_key`、目标版本、租约和回滚引用。下载完成不等于模型已经激活。Canary、健康检查、正确性测试或摘要校验失败时，计划进入隔离或回滚状态，保留上一可用修订。

Loom 只负责阶段依赖、租约、资源预算、状态转换和结果事实。Artifact Service 负责传输和缓存，Warp 负责制品与 Provider 能力验证以及节点执行。Loom 不保存模型权重，也不复制 Tachy 数据层的身份。

编排配置以版本化文本文件为权威表示。Console 的图形和表单由配置派生，任何调整都转换成可审阅的 JSON Patch。这样人工可以直接编辑和审阅，大模型也可以根据说明手册和数据规范生成候选配置，同时保持同一条确定性校验和审计链。

## 11. 当前实现边界

v0.7 增加了 `loom-core` 本机 Rust 参考实现。它覆盖确定性内存 Cell、Run 状态、submission key 幂等、run epoch fencing、根预算、硬约束调度、EventJournal replay、MockClock、ExecutionQuantum、Agent 背压、ToolRun 顺序、Completion fencing token 和 UsageRecord 幂等派生。现有内存提交键仍是全 Cell 集合，多租户幂等和质量结算见[开发计划](DEV_PLAN.md)。尚未实现分布式 Cell 仲裁、持久事件存储、Provider SDK、真实数据需求、跨节点恢复、Console API 或性能门。任何对外性能声明都必须来自预注册、同轨迹、同质量、同服务等级的对照实验。

## 12. 服务化与集群运维边界

服务端口遵循生态 `SERVICE_PORTS.md`，Loom 默认使用 `7312`。

`loom-core` 目前是确定性单进程库。要成为真实 Loom HTTP 服务，需要在库外增加无状态 HTTP/gRPC 接入层、持久化事件日志、Cell/Factory 状态存储、租约续期、身份认证、请求幂等、事件投影和故障恢复。接入层不能把 HTTP 请求处理线程放进 Token 或 Decode 热路径。

Console 通过 Loom Control API 管理 Cluster、Cell、Factory、Run、Quantum、Lease、Drain、Migrate、Pause、Resume 和 Replay。节点事实来自 Cluster Registry，Loom 只消费带版本、环境纪元和有效期的能力快照。Loom 不直接执行 Docker、Podman、节点 Shell 或 GPU 操作，Warp Node Control API 和 NodeAgent 承担执行边界。

接口目标沿用 `GET /v1/clusters/{cluster_id}/cells`、`GET /v1/runs/{run_id}`、`POST /v1/runs`、Run 下的 `pause/resume/migrate/cancel`、`POST /v1/cells/{cell_id}/drain` 和 `POST /v1/replays`。查询和写入都需服务端授权。写入另验版本、幂等、期限、适用的运行及环境纪元。崩溃后从事件恢复，旧纪元不能产生新权威事实。

## TachyAware 语义路由接缝

Loom 是 `RouteScope` 的签发方和阶段级候选范围权威。它可以在阶段边界把租户、RunEpoch、Quantum、候选端点、回退路径、预算、策略版本、环境纪元和有效期写入签名的 `RouteScope`，再让 TachyAware 在热路径中执行端点选择。TachyAware 不取得 Loom 的 Run、Quantum、租约、公平或 fencing 权威。

Loom 不逐 Token 重新做全局调度，也不重建 Data Layer 的驻留索引。它消费 TachyAware 的 `RouteDecision`、路由拒绝和异步性能证据，在安全点根据动态反馈进行阶段级重排、排空、迁移或回退。任何 `DataPerformanceCommitment`、KV 命中、队列指标和 Warp Factor 都只能在安全硬门通过后参与排序。

TachyAware 失联时，已签发且仍在有效期内的 RouteScope 可以按 Warp 的本地硬门继续激活，新的路由范围不得凭旧投影扩大权限。

## 更改记录

- v1.10（2026-12-20）：界定租户准入、分层配额、正确性契约、阶段交接和独立质量结算，补齐 Agent 回执约束。

- v1.9（2026-12-19）：接入 `tachy-aware` 参考实现边界，固定 Loom 签发 RouteScope、TachyAware 热路径选择、Warp 激活重验证和 Data Layer Completion 权威的分工。

- v1.8（2026-12-19）：新增 `/v1/capabilities` 只读能力事实，供 Console 联合预检消费，明确动态性能窗口和真实 Provider 仍未接入。

- v1.7（2026-12-19）：同步 `schedule-decision.v0.5.json` 的类型化 pattern，推理计划只能使用 `tachy-infer:infer-plan`，后端变体只能使用 `tachy-infer:backend-variant`，并把 v0.5 定为新契约入口。
- v1.4（2026-12-19）：链接执行引用规范校验实现，明确 `tachy-infer:infer-plan` 与 `tachy-infer:backend-variant` 的属主和类型硬门。

- v1.3（2026-12-19）：链接跨仓契约桥接文档，明确 Loom 只传播部署级 InferPlan 引用并关联 LogicalPlan/PlanBundle。

- v0.9（2026-12-18）：加入 TachyInfer Adapter Registry 和推理框架 Provider 边界。
- v1.0（2026-12-19）：增加 Loom 服务化、Cluster/Cell/Factory 运维控制和 HTTP/gRPC 适配边界，明确单进程参考库与真实服务之间的工程缺口。
- v1.1（2026-12-19）：补充 Tachy Data Layer `DataPerformanceCommitment` 的 Estimate/Reservation 语义、校准软评分、可行性门、Completion 事实边界和服务化集成原则。
- v1.2（2026-12-19）：增加 Loom 必选动态性能感知、RuntimePerformanceWindow、前馈／反馈联合控制、窗口化观测和防抖策略。

- v0.8（2026-12-18）：加入 PlanDraft 到 DeploymentPlan 的模型部署编排、阶段级部署 Run、Artifact Service/Warp 边界和文本配置权威。

- v0.5（2026-12-18）：加入 `loom-core` 本机参考实现边界，并加入 Replay 与控制面编译动作的调度契约。
- v0.7（2026-12-18）：加入 Agent、Completion、UsageRecord、EventJournal 和 Quantum 的本机安全边界。
- v0.5（2026-12-18）：加入 Infer Compiler 相关的 Replay 和控制面重新编译调度契约。
- v0.4（2026-12-17）：补充 Tachy 生态核心原则的显式约束，并与数据安全、计算正确性和性能验证边界对齐。
- v0.3（2026-12-17）：加入 Web 控制台、模型控制接口、人工审批、模型行为监督、审计链和控制台旁路化边界。
- v0.2（2026-12-16）：统一 Tachy“跃迁”和 Warp“曲率”命名，增加 Warp Bubble、Warp Capsule 和 Warp Factor 的编排边界，并更新执行容器路径。
- v0.1（2026-12-15）：建立 Loom 工厂层、Run/Activation/Quantum 分域、调度决策、Agent 副作用、数据委托和故障语义。
