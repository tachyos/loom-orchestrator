# Loom 验证计划

> 文内版本 **v1.7**（2026-12-20）。本文件是验证设计，不是已通过的测试报告。

## A0 契约基线

## A0.1 本机 Rust 参考实现

- `loom-core` 单元测试覆盖 Run 状态转换、submission key 幂等、epoch fencing、根预算、硬约束过滤、Warp Factor 过期、事件史 replay、Quantum 租约和 JSON 回环。
- 本机测试只能证明单进程确定性语义，不能证明分布式共识、真实 Provider、GPU 调度或跨 Cell 故障恢复。



## Tachy 生态核心原则

**数据安全和性能两手都要抓，两手都要硬，数据安全和性能在我们的生态系统中永远都是第一位重要的。**

所有设计、实现和性能优化都必须先保持数据身份、权限、完整性、隔离、计算正确性、回退和审计，再在相同安全边界内追求性能。不得以性能收益换取数据泄露、错误计算、权限扩大、不可审计副作用或未经验证的正确性。

- Factory、RuntimeProfile、Run、Activation、Quantum、Continuation、ToolRun、UsageRecord Schema 往返通过
- 未知版本、未知枚举、未知核心字段和缺少 run_epoch 的写操作明确拒绝
- 同一租户的 `submission_key` 重试返回同一 Run，不创建重复运行
- 一个 run_epoch 内最多一个 authoritative Quantum
- DataDemand 只引用 Tachy 数据层对象，不复制第二套缓存身份
- 可选 `DataPerformanceCommitment` 必须绑定需求、布局、环境纪元、证据、签名、校准引用和有效期
- `Estimate` 只能影响显式校准后的软评分，`Reservation` 才能在调用方明确要求时成为可行性门
- 过期或缺失的可选承诺必须回退到保守路径，承诺违约不得改变 `Completion` 正确性、权限、租约或 fencing

## A1 Token 工厂垂直切片

- 干净节点部署单 Cell、Warp 节点代理和 InferenceProvider
- 模型实例绑定不可变 Profile
- 挂起、恢复、KV 完整命中、部分命中、Miss、校验失败和重算回退
- GPU reset、节点失联、旧 Activation 迟到完成和取消
- 导出 RunEvent、Continuation、QualityResult 和 UsageRecord

## A2 Agent 工厂垂直切片

- 持久 AgentRun、事件史、ToolRun、计时器和人工确认
- 工具等待期间释放无效 GPU、执行槽和沙箱
- 工具幂等重试、重复完成、崩溃、不确定外部结果和补偿
- 风扇出上限、根预算、工具并发和事件背压
- MCP、Wasm 或微型虚拟机 Provider 的能力负向测试

## A3 迁移与公平

- 跨 Cell 迁移时新纪元唯一可写
- 源节点在检查点或事件尾传输中死亡
- 旧 Activation 不能写新事件、状态、工具结果或释放资源
- 子运行能力不扩大，预算守恒，状态血缘完整
- 根 Run 的公平性、等待老化、主导资源份额和抢占安全点

## A4 运营和价值

- Factory 失联时已授权运行只能在有界租约内继续或安全结束
- Provider、Profile、制品、驱动和策略版本可导出
- UsageRecord 派生和导出失败不阻塞事实提交
- 与直接推理引擎、现有兼容路径和最强可复现替代方案进行同轨迹对照
- Token 工厂比较合格 Token，Agent 工厂比较成功任务。两者同时报告质量、SLO、资源、恢复和故障总体

## A5 模型部署和计划编排

- `PlanDraft`、`ModelArtifactManifest`、`DeploymentPlan`、阶段 Run 和 Evidence 引用可往返并拒绝未知核心字段
- 人工计划和模型计划使用相同的 Planner、硬约束、审批、执行和审计路径
- 下载中断、摘要漂移、签名撤回、许可证拒绝、节点失联、健康检查失败和激活失败都能幂等恢复或回滚
- 模型激活之前完成来源、签名、摘要、SBOM、能力、资源和正确性校验
- M6 与 Spark 的 Provider 选择有可解释事实，Spark 使用 `/usr/local/cuda/bin/nvcc` 绝对路径探测并记录版本
- 配置文本、表单、JSON Patch 和编排图可以相互重建
- 部署、运行和测试证据不包含长期凭据、节点私有句柄或未脱敏数据
- vLLM、SGLang、TensorRT-LLM、TGI 和 DeepSpeed-FastGen Provider 都通过同一组 InferPlan、StateContract、Completion、取消、恢复和 Replay 门
- 框架内部 batch scheduler、KV manager 或 engine 版本漂移不会绕过 Loom Quantum、Warp fencing 或 Tachy 数据身份
- Data Layer 性能承诺只在提交、阶段边界和安全点使用，不得形成逐 Token、逐 Decode 或 GPU kernel 的同步依赖
- Loom 必须具备独立动态性能感知，覆盖 TTFT、TPOT、E2E、JCT、GPU 空转、Quantum 等待、Provider 状态、SLO 风险、Completion 和数据层实际路径
- 动态感知必须验证观测窗口、环境纪元、采样有效期、置信度和防抖策略，不能由单个异常样本触发无限迁移或扩缩容
- `RuntimePerformanceWindow` 只能绑定相同 `run_id`、`run_epoch`、环境纪元和策略版本，窗口过期、样本数为零、置信度非法或校准引用缺失时必须回退。

## 必过正确性门

- 部分命中不得发布为完整命中
- 旧 run_epoch 不能提交任何新权威事实
- 工具超时不得自动解释为没有副作用
- 取消意图、停止和结算是可观察的不同事实
- Profile 更新不能静默改变既有 Run
- 控制面、计量和观测失联不能破坏安全回退
- 模型文本和工具输出不能直接修改能力、配额和网络出口
- 同一个 authoritative Run 不允许多个业务写者
- 父 Run 结束或租约到期不能错误回收子 Run 仍使用的持久状态
- 计划版本漂移必须拒绝或进入已验证回退
- Inference `ScheduleDecision` 必须携带成对的 `inference_plan_ref` 和 `backend_variant_ref`，半引用在进入 Warp 前拒绝
- 新契约版本的执行引用必须满足 `owner:kind:id@version#sha256=<digest>`。Agent 或 Tool Decision 可以同时省略两个推理引用，Inference Decision 必须同时存在。旧 opaque 引用只能由登记过的迁移适配器处理
- 跨节点事件顺序不能由本地单调时钟差值推导

## 性能和运维纪律

在基线、轨迹、硬件、质量和 SLO 冻结前不写收益比例。每次性能实验至少记录 TTFT、TPOT、E2E、JCT、GPU 空转、数据就绪、复制字节、恢复流量、能耗、写入磨损、成功任务和失败总体。负面对照必须包括短请求、低复用、迁移放大、远程读取高于重算、极短工具等待和预取误判。

数据层承诺专项必须分别对照无承诺、`Estimate`、`Reservation` 和保守回退。原始毫秒、字节、带宽与校准 penalty 分栏记录，不能以未经校准的混合分数宣称端到端收益。必须证明 `Data-ready means evidenced` 的发布谓词仍具备完成语义、布局、完整性、消费者可见性和有效租约证据。

动态性能感知专项还必须比较静态基线、仅 Loom 反馈、仅数据层承诺和两者联合四种模式。四种模式使用相同模型、硬件、输入轨迹、质量契约、租户配额、初始驻留条件和故障注入。结果至少包括 Goodput、TTFT、TPOT、E2E、尾延迟、GPU 空转、复制字节、恢复流量、迁移次数、预取误判和安全拒绝。

按 [D-E38 的调度比较](ARCHITECTURE.md)，四种输入用于识别 Loom 内部各信号的贡献。评价竞争优势还须与可复现的最强等价系统比较，保留其原生批处理、缓存感知路由、配额调度和任务恢复。固定起始缓存状态，实际命中、迁移和排队由各策略产生。开放负载固定到达轨迹，闭环压测固定客户端并发和请求序列，两类结果分开报告。

按租户记录单位设备时间内达标的 Token 或已验收且副作用结清的根任务、等待 P99 和单位有效产出资源消耗。记录全部拒绝、超时、失败、取消和恢复。提前归还后没有其他工作使用的额度单独列出，不能直接换算为吞吐收益。

## 更改记录

- v1.7（2026-12-20）：按 D-E38 分开评估阶段策略的增量与现有完整调度方案的差距。

- v1.6（2026-12-19）：增加 schedule-decision v0.5 的类型化引用 pattern、属主 kind 负向验证门和新契约入口约束。
- v1.3（2026-12-19）：增加 Loom 执行引用语法、摘要、属主和 kind 的负向验证门。

- v1.2（2026-12-19）：补充跨仓引用格式、PlanBundle 桥接和 legacy opaque 引用迁移验证门。

- v0.7（2026-12-18）：加入五类推理框架 Adapter 的契约、恢复和 Replay 验证门。
- v0.8（2026-12-18）：加入 Inference `ScheduleDecision` 成对推理契约引用和半引用拒绝门。
- v1.0（2026-12-19）：增加 Loom 动态性能感知的独立观测、反馈控制、防抖和与 Data Layer 承诺联合模式的四路对照验证门。

- v0.6（2026-12-18）：加入 A5 模型制品部署、文本优先编排、M6/Spark Provider 和回滚验证门。

- v0.7（2026-12-18）：加入 Agent 背压、Completion fencing、UsageRecord 幂等和共享 Schema 联调门。
- v0.6（2026-12-18）：加入 EventJournal replay、MockClock 和 Quantum 租约本机测试门。
- v0.5（2026-12-18）：加入 `loom-core` 本机测试门和单进程能力边界。
- v0.4（2026-12-17）：补充 Tachy 生态核心原则的显式约束，并与数据安全、计算正确性和性能验证边界对齐。
- v0.3（2026-12-16）：统一 Tachy 跃迁与 Warp 曲率命名并加入 Warp Bubble 与 Warp Factor 边界。
