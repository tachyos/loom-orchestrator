# Tachy Web 控制台与模型控制接口设计

> 文内版本 **v0.7**（2026-12-22）。
> 文档定位：面向 Token 工厂、Agent 工厂、Loom Orchestrator 和 Warp Runtime 的管理、观察、监督与控制面设计。
> 核心约束：数据安全和计算性能同时保持最高优先级。控制台、模型建议和观测系统不能成为推理数据面的同步依赖。

## 0. 设计目标


## Tachy 生态核心原则

**数据安全和性能两手都要抓，两手都要硬，数据安全和性能在我们的生态系统中永远都是第一位重要的。**

所有设计、实现和性能优化都必须先保持数据身份、权限、完整性、隔离、计算正确性、回退和审计，再在相同安全边界内追求性能。不得以性能收益换取数据泄露、错误计算、权限扩大、不可审计副作用或未经验证的正确性。

Web 控制台同时服务三类使用者

- 人工用户，需要简洁的运行观察、审批、干预和审计界面
- 运维和开发人员，需要容量、版本、故障、回放和性能实验界面
- 大模型，需要受限、可审计、可回放的控制接口

三类使用者共享同一个版本化 Control API、策略引擎和命令日志。用户界面和大模型接口不能绕过 Loom、Warp 或 Tachy 的权威边界。

控制台的主要目标如下

1. 让人工用户能够看到运行事实、策略判断、模型建议和风险影响。
2. 让大模型能够提出候选动作、解释故障和生成运维建议。
3. 让人工用户能够批准、拒绝、修改、撤销和紧急停止模型控制行为。
4. 让所有控制行为具备身份、范围、理由、过期时间、幂等键和审计记录。
5. 让控制台性能与安全开销停留在控制面，不能进入逐 Token、逐 Decode 或 GPU 数据热路径。

## 1. 控制台在系统中的位置

```text
                         ┌──────────────────────────┐
                         │        人工用户界面        │
                         │  Dashboard / Review / Ops │
                         └────────────┬─────────────┘
                                      │
                         ┌────────────▼─────────────┐
                         │      Tachy Console API    │
                         │ Query / Command / Policy  │
                         └───────┬─────────┬────────┘
                                 │         │
                  ┌──────────────▼─┐   ┌──▼────────────────┐
                  │  Model Control  │   │ Approval and Policy│
                  │ Adapter / MCP   │   │ Engine             │
                  └──────────────┬──┘   └──┬─────────────────┘
                                 │         │
                         ┌───────▼─────────▼───────┐
                         │    Loom Control Plane    │
                         │ Run / Lease / Fence /    │
                         │ Schedule / Audit         │
                         └──────────┬───────────────┘
                                    │
                         ┌──────────▼───────────────┐
                         │       Warp Runtime       │
                         │ Bubble / Provider / Node │
                         └──────────────────────────┘
```

控制台属于控制和监督面。它不直接连接 Provider、GPU、StateBinding 或工具进程。所有改变运行事实的操作都必须进入 Loom 的命令入口，并由 Loom 决定是否生成新的 Quantum、租约或 fencing 事实。

## 2. 组件设计

### 2.1 Console UI

Console UI 提供以下工作区

- Factory 和 Cell 总览
- Token 工厂运行视图
- Agent 工厂运行视图
- Run、Activation、Quantum 和 Warp Bubble 详情
- 数据需求、PlanBundle、Completion 和状态引用摘要
- GPU、HBM、CPU、NIC、NVMe 和租约视图
- Warp Factor、基线、置信度、过期时间和实际结果
- 模型建议和待审批动作
- 故障、回退、不确定副作用和人工确认队列
- 事件时间线、命令差异和可重放入口
- Provider、Profile、制品和策略版本
- 性能对照和实验报告

界面默认只展示经过脱敏和权限过滤的引用、摘要和指标。模型正文、工具原文、密钥、物理地址、GPU 指针、QP、文件描述符和节点私有句柄不得进入浏览器状态。

#### 从 Loom 读取集群影响（目标）

Loom 按授权范围提供带时窗的服务清单、组成员代次、整组决定、接单资格、待核销份额和阶段尝试关联。一个 Run 跨两个组恢复时，保留旧组的原尝试、消耗和已提交范围。仅在新尝试实际获准后显示接管。服务状态与请求状态分别投影，不能从可见设备总数估计完整副本。

Console 按[集群运维设计](https://github.com/tachyos/tachy-console/blob/main/docs/CLUSTER_OPERATIONS_ARCHITECTURE.md)把这些事实与 Warp 的节点回执和 Control 的共享路径关联。排空预览同时展示影响的完整组、受阻阶段和剩余服务下限。任何关键修订变化都须重算并重新核准。模型可解释差异，不能替代 Loom 的仲裁或 Warp 的执行回执。

### 2.2 Console API

Console API 提供两类稳定接口

- Query API，面向快照、列表、时间线、指标和审计读取
- Command API，面向提议、批准、拒绝、撤销、暂停、恢复、取消、排空和回放

Query API 读取由事件和运行事实生成的物化读模型。它不在每次请求中同步扫描 Loom Journal，也不查询 Warp 的热数据。

Command API 接受版本化的 `ControlCommand`，至少包含

```text
ControlCommand {
  command_id
  tenant_id
  principal
  subject_ref
  action
  scope
  requested_changes
  reason
  expected_version
  idempotency_key
  expires_at
  approval_ref
  policy_revision
}
```

`subject_ref` 可以引用 Factory、Cell、Run、Activation、Quantum、Warp Bubble、Provider、Profile 或实验。命令必须携带期望版本，防止用户或模型依据陈旧快照覆盖新事实。

### 2.3 Approval and Policy Engine

策略引擎在命令执行前检查以下内容

- 用户、服务账号或模型代理身份
- 租户和资源范围
- 目标对象版本
- 操作风险级别
- 当前 RunEpoch 和 fencing 状态
- CapabilityGrant
- 数据范围和布局
- 资源预算和租约
- 外部副作用等级
- 是否需要人工审批或双人审批
- 命令是否已经过期、重复或被撤销

策略通过后，Loom 才能执行命令。策略引擎不可被模型提示、工具描述或浏览器参数覆盖。

### 2.4 模型部署与编排工作台

控制台使用说明手册、数据规范、模型目录和节点能力摘要作为受控上下文。人工用户或授权模型提交 `PlanDraft`，其中保留原始需求、文档引用、结构化配置、模型修订、假设、主体、有效期和幂等键。Loom 的确定性 Planner 生成不可变 `DeploymentPlan`，绑定制品清单摘要、RuntimeProfile 修订、策略修订、资源契约、测试和回滚策略。

部署阶段由 Loom 以阶段级 Run 编排

```text
StageArtifact → VerifyArtifact → PrepareCache → WarmModelInstance
  → CanaryActivation → HealthCheck → CorrectnessTest → PerformanceTest
  → Approval → Activate → PublishEvidence
```

Artifact Service 处理受控下载、断点续传、摘要、签名、许可证、SBOM、撤回和缓存隔离。Warp 重新验证制品和 Provider 能力并执行节点操作。Docker/NVIDIA Runtime 可以作为 Spark 的部署适配器，但不能成为控制台的直接接口或运行事实权威。

工作台采用文本配置为主、可视化为辅的方式。图形和表单从配置派生，编辑产生 JSON Patch 并显示完整差异。人工可以修改模型生成的配置，大模型可以被授权直接提交候选计划，二者必须通过相同的 Schema、策略、审批、执行和审计链。部署成功以健康、正确性和性能测试证据为条件，下载结束不会自动激活业务流量。

北大红作为首版 Web UI 主强调色，建议令牌为 `#8C1D40`。品牌强调、危险状态和成功状态使用不同令牌，颜色不独立承担安全结论。工作台必须支持键盘导航、可见焦点、高对比度和屏幕阅读器。


模型部署计划还必须展示所选推理框架、TachyInfer `InferPlan` 摘要、`BackendVariant`、Provider revision、运行时 ABI、权重和引擎摘要、状态布局、Replay 条件以及性能证据。框架选择只能在 Loom 硬约束和 TachyInfer 证据通过后进入审批。UI 不把 vLLM、SGLang、TensorRT-LLM、TGI 或 DeepSpeed-FastGen 的内部指标直接当作全局正确性或安全结论。

## 3. 大模型控制接口

### 3.1 接口形态

大模型控制接口使用版本化 JSON Schema 作为规范来源，同时提供以下适配方式

- Console API 的受限工具端点
- 面向 Agent 的 MCP Adapter
- 面向内部服务的 gRPC 或事件接口
- 面向离线分析的批量回放接口

MCP 可以作为兼容适配层。MCP 的工具发现和授权机制不能替代 Loom 的命令级策略、调用时授权和审计。官方规范也要求实现方为工具集成建立明确的同意和授权流程。[MCP Authorization](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/main/docs/specification/2025-11-25/basic/authorization.mdx) [MCP Specification](https://github.com/modelcontextprotocol/modelcontextprotocol/blob/main/docs/specification/2025-03-26/index.mdx)

### 3.2 只读工具

模型默认只能使用只读工具

```text
get_factory_snapshot
get_cell_snapshot
get_run_snapshot
get_execution_timeline
get_data_plan_summary
get_provider_capabilities
get_resource_snapshot
get_warp_factor
get_failure_summary
get_audit_events
get_replay_result
```

只读结果使用引用和摘要，敏感对象需要按租户、角色和数据范围脱敏。模型不获得数据库连接、原始日志目录、节点 shell 或任意文件读取能力。

### 3.3 提议工具

模型可以提交候选动作，但提议本身不产生执行事实。

```text
propose_schedule_action
propose_pause_run
propose_resume_run
propose_cancel_run
propose_requeue_run
propose_migrate_run
propose_provider_change
propose_capacity_change
propose_tool_quarantine
propose_replay
request_human_approval
```

提议必须包含以下内容

- 动作和目标对象
- 依据的快照版本
- 预期收益和 Warp Factor
- 可能的风险和副作用
- 涉及的资源和租约
- 回退方式
- 置信度和有效期
- 模型版本、策略版本和输入事实引用

### 3.4 禁止模型直接执行的动作

模型不能直接执行以下动作

- 修改 `run_epoch`、fencing 或租约
- 增加能力、权限、配额或网络出口
- 修改数据身份、布局或校验结果
- 发布 ToolRun 的外部副作用
- 访问节点 shell、Docker socket、Podman socket 或 GPU 设备
- 读取长期密钥、私钥、原始凭据或未脱敏工具结果
- 把不确定结果改写为成功或无副作用
- 用未经校准的 Warp Factor 覆盖硬约束
- 删除审计事件或修改历史事实

## 4. 人工监督和控制模型

### 4.1 控制提议状态机

```text
Proposed
  → ContextChecked
  → PolicyChecked
  → AwaitingHuman
  → Approved
  → Executing
  → Executed
  → Verified

PolicyChecked → Rejected
AwaitingHuman → Expired
Approved → Revoked
Executing → Uncertain
```

High、Critical 命令须经过 `AwaitingHuman`，由提议者之外的两位不同人类分别核对范围和原意图。网络出口、Profile 撤回、不可逆外部副作用、跨租户资源、权限变化和高价值数据至少按 High 处理。命令变更、过期或撤销后旧批准失效。

### 4.2 人工界面必须展示的内容

审批页面至少展示

- 谁提出了动作
- 使用了哪个模型和策略版本
- 模型读取了哪些事实
- 快照是否已经过期
- 硬约束通过和拒绝情况
- Warp Factor、基线和置信度
- 资源变化和预计影响
- 数据范围和状态引用
- 是否涉及外部副作用
- 失败和回退路径
- 批准后无法撤销的部分
- 实际执行结果和偏差

批准按钮需要绑定当前命令摘要和期望版本，避免用户批准后页面内容被替换。

### 4.3 人工控制操作

人工用户可以执行以下操作

- 暂停 Run
- 恢复 Run
- 取消 Run
- 重新排队
- 迁移到指定 Cell
- 隔离 Provider 或工具
- 撤销 Profile 或制品
- 排空 Node 或 Cell
- 冻结模型控制接口
- 撤销未执行命令
- 触发确定性回放
- 触发紧急停止

这些操作仍然经过 Loom 的状态机、租约和 fencing。用户界面不能通过绕过 Loom 的方式直接杀进程或删除容器作为正常控制路径。

## 5. 安全设计

### 5.1 身份和权限

- 人工用户使用企业身份、短期会话和 WebAuthn 或等价强认证。
- 服务账号使用短期凭据、受限受众和最小范围。
- 模型代理使用独立的主体类型，不能继承人工用户的全部权限。
- 每个命令绑定租户、资源范围、目标对象、动作和有效期。
- 前端会话、模型会话、服务会话和节点会话使用不同凭据。

WebAuthn Level 3 已成为 W3C Recommendation，适合承担高风险人工审批的强认证基础。[W3C WebAuthn Level 3](https://www.w3.org/TR/webauthn-3/)

### 5.2 模型输入安全

模型上下文只包含允许的事实摘要和版本化引用。以下内容必须在进入模型前处理

- 工具输出脱敏
- 提示注入标记
- 外部网页和文档内容标记为不可信
- 密钥和凭据删除
- 节点地址和物理句柄泛化
- 跨租户对象过滤
- 原始模型正文按策略截断或摘要

工具描述、检索内容和模型输出都按不可信输入处理。调用时必须再次执行授权检查，不能只依赖工具发现阶段。

### 5.3 审计

每次模型读取、提议、人工查看、批准、拒绝、撤销和实际执行都生成审计事件。事件至少包含

- 主体和主体类型
- 模型版本或人工账号
- 输入事实摘要
- 策略版本
- 命令摘要
- 审批链
- 目标版本
- 执行结果
- 回退和不确定状态

审计事件使用追加式存储。控制台不能修改既有事实，只能产生更正事件。

## 6. 性能设计

### 6.1 控制台旁路化

- Console UI 不进入 Token 或 Decode 热路径。
- Query API 读取物化视图和聚合指标。
- RunEvent 通过异步投影生成 UI 读模型。
- WebSocket 或 SSE 只推送摘要和状态变更。
- 详细日志、模型正文和工具结果按需分页加载。
- 模型分析在独立 Worker 中运行。
- Console API、模型 Worker 或 UI 故障不能阻塞已授权 Run。

### 6.2 命令异步化

除紧急停止和安全撤销外，控制命令默认返回 `accepted`、`rejected` 或 `pending`，不长时间等待执行完成。执行结果通过事件和查询接口获得。

紧急停止要有独立的安全通道，但仍必须记录理由、主体、目标范围和结果。紧急停止后的清理、结算和状态修复由 Loom 完成。

### 6.3 大模型调用预算

模型 Worker 使用独立的 CPU、内存、网络和请求预算。它不能争用推理 Provider 的 GPU 资源。高频运行不会触发逐 Token 模型调用。模型建议只在以下边界触发

- 新 Run 准入
- 阶段切换
- 资源异常
- 失败分类不确定
- 迁移候选生成
- 工具副作用风险评估
- 人工审批请求

## 7. 可观测性

控制台需要把以下链路关联起来

```text
ModelAdvice
  → ControlProposal
  → HumanReview
  → PolicyDecision
  → LoomCommand
  → RuntimeActivation
  → Warp Bubble
  → ProviderResult
  → Completion
  → UsageRecord
```

每条链路使用统一的 `trace_id`、`run_id`、`run_epoch`、`command_id` 和 `proposal_id`。模型调用、工具调用和 Agent 运行可以采用生成式 AI 观测语义作为补充，但敏感正文只保存受控引用。[OpenTelemetry GenAI Events](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/gen-ai/gen-ai-events.md)

### 7.1 Token 工厂先展示哪些调度依据（D-E41）

从[运营工作台](https://github.com/tachyos/tachy-console/blob/main/docs/TOKEN_FACTORY_OPERATIONS.md)选定同一业务请求，按当时的 Cell 授权、候选组、排队、备数、估计时效和领取回执解释派发。点开失败尝试，仍能看见旧占用和未清账，再回到最终确认的一份结果。允许只读重放原有规则和[增量估计](SCHEDULING.md)的差异。试算无权签发新动作。

运营侧持有完整成本和成交条件。Loom 按范围交出必要的归因依据，模型工具默认不能查看采购和客户明细。旧版评分只在原时窗内复查。价格变化不得改写旧候选或授权。

## 8. 开发阶段

下列 C0 起的条目保留本仓的初始划分。跨仓实施和验收按 [Console 开发计划 §8](https://github.com/tachyos/tachy-console/blob/main/docs/DEV_PLAN.md)与 [Loom 开发计划](DEV_PLAN.md)衔接。先交带归属的只读投影，再接预览、审批、执行和核销。

### C0 控制契约

- 定义 `ControlCommand`、`ControlProposal`、`ApprovalDecision`、`ModelAdvice` 和 `AuditEvent`
- 定义风险级别、权限范围和命令状态机
- 定义 Query API 和 Command API Schema
- 定义模型工具白名单和输入脱敏规则

### C1 人工只读控制台

- Factory、Cell、Run、Warp Bubble 和资源快照
- 事件时间线、失败摘要和 Warp Factor
- 基础租户隔离、身份认证和审计
- 只读性能不影响 Loom 和 Warp 热路径

### C2 人工命令和审批

- 暂停、恢复、取消、重新排队、迁移和隔离
- 命令幂等、期望版本、过期和撤销
- 高风险动作审批和双人审批
- 紧急停止与事后审计

### C3 大模型只读接口

- 查询工具和运行摘要
- 故障解释和回放摘要
- 工具调用授权
- MCP Adapter 或同等工具协议
- 模型输入脱敏和输出验证

### C4 模型提议和人工监督

- 候选调度动作
- Warp Factor 解释
- 人工审批队列
- 提议差异和风险展示
- 模型建议执行结果对账

### C5 多租户和生产运维

本节保留早期阶段名。交付以 [Console 计划 C36–C41](https://github.com/tachyos/tachy-console/blob/main/docs/DEV_PLAN.md)和[操作设计](https://github.com/tachyos/tachy-console/blob/main/docs/MULTI_TENANCY.md)为准。Console 校验身份和意图，Loom 独立核对生效策略与额度。从提交、重试、查询到暂停和恢复均绑定当前租户与项目。租户内同键不同意图拒绝，跨租户同键独立。切换范围后不能沿用旧审批、旧订阅和模型上下文。

- 组织、租户、项目和资源范围
- 审计导出和合规查询
- 控制台高可用和故障演练
- 模型 Worker 资源隔离
- 全链路性能和安全门

### C6 模型部署和计划工作台

- 文档、数据规范、模型目录和节点能力摘要的版本化引用
- PlanDraft 生成、人工编辑、JSON Patch、Schema 诊断和编排图派生
- Artifact Service 的来源、摘要、签名、许可证、SBOM、撤回和缓存隔离
- M6 Provider 与 Spark CUDA Provider 的部署、健康、正确性、性能和回滚阶段
- 未经人工批准的高风险激活不能接收业务流量
- 控制台失联不能停止已授权的部署 Run 或 Warp Bubble

## 9. 验收门

### 数据安全门

- 未授权主体不能发现或调用工具。
- 模型上下文没有长期密钥和节点私有句柄。
- 过期快照不能直接产生执行命令。
- 旧目标版本的命令被拒绝。
- 人工批准不能扩大模型原有能力范围。
- 工具输出和模型输出不能改变权限、配额、数据身份和网络出口。
- 审计事件不可删除或静默覆盖。

### 性能门

- Query API 不同步读取热数据面。
- 模型调用不进入逐 Token 和逐 Decode 路径。
- 控制台故障不阻塞已授权执行。
- UI 推送使用摘要、批量和背压。
- 命令执行使用异步事件，避免长连接占用调度资源。
- 控制台引入的 CPU、内存、网络和存储成本独立计量。

### 正确性门

- 暂停、停止、取消、结算和撤销可以被确定性重放。
- 人工批准的命令只作用于批准时的对象版本。
- 模型建议被拒绝、过期、撤销和执行失败都有明确事实。
- `uncertain` 结果不能自动变成成功或失败。
- 多个管理员和模型代理的并发命令不会产生双重写权威。
- 下载完成、模型预热完成和模型激活分别具备独立事实，摘要或签名漂移会阻止激活。
- 文本配置、表单、JSON Patch 和编排图可以相互重建，导出配置可以在无 UI 环境中重放。

## 更改记录

- v0.7（2026-12-22）　将 Token 工厂的单次调度解释、失败归属和价格隔离接到 Console。
- v0.6（2026-12-22）　明确 Loom 向 Console 提供的服务容量、任务尝试与排空预览事实，衔接现行控制台计划。
- v0.5（2026-12-20）：对齐双人批准、租户内幂等和 Console 多租户管理交付范围。

- v0.4（2026-12-18）：加入 TachyInfer InferPlan、BackendVariant 和框架证据审阅。

- v0.3（2026-12-18）：加入模型部署、Artifact Service、文本优先计划工作台、北大红视觉体系和 M6/Spark 联合流程。

- v0.2（2026-12-17）：补充 Tachy 生态核心原则的显式约束，并与数据安全、计算正确性和性能验证边界对齐。
- v0.1（2026-12-17）：建立 Web 控制台、模型控制接口、人工监督、审批、审计、性能旁路化和安全验收设计。
