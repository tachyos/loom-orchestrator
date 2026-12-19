# Loom 外部前沿审阅

> 文内版本 **v0.4**（2026-12-16）。本文件记录截至 2026-12-15 的公开资料与采用判断。

## 1. 命名语义


## Tachy 生态核心原则

**数据安全和性能两手都要抓，两手都要硬，数据安全和性能在我们的生态系统中永远都是第一位重要的。**

所有设计、实现和性能优化都必须先保持数据身份、权限、完整性、隔离、计算正确性、回退和审计，再在相同安全边界内追求性能。不得以性能收益换取数据泄露、错误计算、权限扩大、不可审计副作用或未经验证的正确性。

Tachy 对应“跃迁”，Warp 对应“曲率”。Loom 通过 Warp Bubble 表达执行空间，通过 Warp Factor 表达候选动作的动态收益估计。

## 2. 外部方向

### 推理服务

NVIDIA Dynamo 把多节点推理、Prefill／Decode 解耦、KV 感知路由和分层缓存放入一个可拆分的服务框架，并允许采用单个组件。[NVIDIA Dynamo](https://www.nvidia.com/en-us/ai/dynamo/)

其解耦文档把 Prefill 和 Decode 分给不同 Worker，路由器负责选择 Worker，底层传输负责移动 KV。[Dynamo Disaggregation](https://docs.nvidia.com/dynamo/dev/knowledge-base/modular-components/backends/disaggregation)

Ray Serve LLM 以 Deployment、Replica、placement group 和可组合的分布式策略扩展 vLLM 等引擎，并强调基础设施放置与应用路由分离。[Ray Serve LLM](https://docs.ray.io/en/latest/serve/llm/architecture/overview.html)

Kubernetes Gateway API Inference Extension 把 KV Cache 和请求成本感知路由引入 Kubernetes 推理入口。[Kubernetes 推理扩展](https://kubernetes.io/blog/2025/06/05/introducing-gateway-api-inference-extension/)

**Loom 的判断**

Loom 应该把阶段路由、状态保留意图、GPU 资源和服务等级放到同一个可重放决策中，但不复制引擎的 KV 传输或数据层的正确性权威。`PlanBundle`、`Completion` 和 `environment_epoch` 是调度器判断的事实输入。

### GPU 队列和公平

Kueue 已经把配额、公平共享、资源风味可替代、抢占、部分准入、拓扑感知和多集群调度组合起来。[Kueue Overview](https://kueue.sigs.k8s.io/docs/overview/)

**Loom 的判断**

Loom 不复刻 Kubernetes API，但吸收以下方法

- 先做硬约束准入，再做成本排序
- 将异构 GPU、HBM、网络和 NVMe 视为独立资源
- 以根运行而不是单个工具作为公平性和预算单位
- 把抢占安全点、状态恢复和副作用风险算入决策
- 让容量单元兼具故障域、局部性和账务边界

### 长期 Agent

Temporal 把崩溃恢复、多日人工等待、事件历史、任务队列优先级和公平作为 AI 工作流的通用能力。[Temporal Durable AI](https://docs.temporal.io/ai)

**Loom 的判断**

Loom 采用 Run Journal、Continuation、ToolRun、幂等键、工具意图和不确定结果，但保持 AgentRuntimeProvider 可替换，不要求 Agent 业务语言和 Loom 内核同构。Loom 管理运行权威与资源，Agent Runtime 管理模型可见的会话事实。

### Agent 工具协议与安全

MCP 让工具和上下文接入更加标准化，但工具描述、结果和网页内容仍可能携带提示注入。[MCP](https://modelcontextprotocol.io/introduction)

Chrome 的 WebMCP 安全建议把网页和工具内容视为不可信输入，并强调出口和关键操作的额外防护。[Chrome WebMCP 安全](https://developer.chrome.google.cn/docs/agents/security?hl=en)

**Loom 的判断**

协议互操作不能等同于授权。Loom 的 CapabilityGrant、网络出口、工具策略、人工确认和审计应独立于 MCP 或其他工具协议。

### 微型虚拟机与 Wasm

Firecracker 面向安全多租户的微型虚拟机服务。[Firecracker](https://firecracker-microvm.github.io/)

Wasmtime 提供 WebAssembly、WASI 和 Component Model 运行时。[Wasmtime](https://docs.wasmtime.dev/introduction.html)

Microsoft Wassette 展示了用 Wasm Component 承载 AI Agent 工具的路径，并强调第三方工具需要强隔离。[Wassette](https://opensource.microsoft.com/blog/2025/08/06/introducing-wassette-webassembly-based-tools-for-ai-agents/)

**Loom 的判断**

Loom 只选择隔离能力和资源事实，不固定沙箱实现。工具风险、数据范围、出口和副作用等级进入准入硬约束。共享硬件侧信道不能仅靠进程或微型虚拟机假设为已解决。

## 3. 与 Loom 设计的差异化

1. 把 Token 工厂和 Agent 工厂的生命周期统一到 Run、Activation、Quantum，但保留推理和 Agent 的不同质量语义。
2. 把状态和数据路径作为调度输入，却不让调度器复制数据层身份、布局或完成语义。
3. 把运行价值、公平、恢复成本和副作用风险放在同一个可解释决策中。
4. 将大模型定位为候选和预测的建议者，将确定性策略、权限、预算和 fencing 保留在内核。
5. 把安全、计量、导出和失败总体放入第一版契约，而不是后补运维能力。

## 4. 对照结论

- 相对于 Kubernetes/Kueue，Loom 的优化对象是 Run 生命周期、状态、数据路径和 AI 质量，不是任意 Pod。
- 相对于 Ray Serve/Dynamo，Loom 的控制范围向上延伸到 Agent 长任务、工具副作用、运行纪元和人工介入，向下只通过 Provider 和 Tachy 数据契约连接推理与数据面。
- 相对于 Temporal，Loom 增加异构 GPU、HBM、KV、数据就绪和资源租约，但不承担通用工作流 DSL 的全部语义。
- 相对于 Firecracker/Wasm，Loom 只决定风险和能力契约，具体隔离由 Warp Provider 实现。

## 更改记录

- v0.4（2026-12-17）：补充 Tachy 生态核心原则的显式约束，并与数据安全、计算正确性和性能验证边界对齐。
- v0.3（2026-12-16）：统一 Tachy 跃迁与 Warp 曲率命名并加入 Warp Bubble 与 Warp Factor 边界。
