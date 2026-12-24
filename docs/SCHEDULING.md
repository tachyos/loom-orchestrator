# Loom 调度与编排控制律

> 文内版本 **v0.13**（2026-12-23）。以下控制律是设计目标，尚无实测参数。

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

### 2.2 先把完整服务准备好，再给阶段分配份额

**部署路径。** 仅在容量、部署、拓扑或故障变化时重算设备组合。按 [Cell 权威与组级提交](ARCHITECTURE.md)检查同一授权域、逐 rank 峰值、互连、冲突设备、后端支持、清理余量和故障留量。保留一组时，同步扣减其冲突候选与共享链路的可用量。一次完整部署归一个权威，部分准备不进入可路由集合。

**派发路径。** 只看本阶段兼容、整组就绪的端点投影。在根预算和公平约束内，按服务版本、阶段和数据域限定最多 K 个候选。优先比较当前已就绪、负载较轻的副本。选择就地等待、数据跟随、合法重算还是迁移时，计入后续阶段和干扰。未命中本地投影只表示这次没有可选项，允许有界等待并触发异步补充，不能推断全池无容量。配置固定上限时扫描为 O(K)，仍需另计投影维护与失效成本。

**分开扩容信号。** 若长期排队且整组均达到其服务上限，再比较建组、增加副本和变更阶段配比。若执行槽经常等 KV 或链路饱和，先削减低收益搬移、调换数据来源和修正驻留。短期波动不触发整组搬迁。变更前设定最短驻留期、滞回和单窗变更上限，安全撤销立即执行。

### 2.3 第一版派发算法与过载处置（待验证）

部署期先生成合法组合，按硬约束排除不可行解。第一版可用确定性贪心，在容灾约束内优先保留稀缺互连组合，逐组扣减实际占用。对小拓扑另做穷举，报告贪心少放了几份及原因。不得把启发式结果当作容量上限。需要重排时单列迁移和停服代价。

派发按以下次序回放，策略修订固定候选上限、等待上限和并列顺序。

1. 先由 Cell 的公平策略选出有额度的租户与阶段，保留已等待时长和最早承诺。如果该阶段暂缺数据，只在有证据表明不会挤占其保留资源和开始窗口时，允许其他短工作回填。预计耗时不足以保障硬承诺，不能据此回填不可抢占的工作。
2. 在本地按服务、阶段、部署代次去重的投影内取至多 K 组。剔除过期、错域、受围栏、没有增量额度或不兼容的项。只对剩余项计算 §4.1 的阻塞时间与 §5 的目标。等分时按稳定组标识和入口排序，回放记录输入版本及淘汰原因。
3. 数据仍在准备的组只保留为有期限的等待方案。就绪后重新检验并竞争真实份额，再签发受限范围。若选中后额度已被占用，重新核验剩余候选。本轮用尽上限就排队、显式拒绝或走获准回退。候选补充异步进行。
4. 分别记录本轮扫描数、耗时、预留冲突、回填造成的额外等待和因局部候选漏掉的可行解。小规模回放用全量合法候选作离线参照。若经常误拒或损失超过已登记阈值，先修投影或缩小启用范围，不能把全池搜索移入逐词元路径。

在排队和取数能重叠时，每条请求先计算剩余等待，再聚合尾延迟。准备预算按物理瓶颈扣除前台、恢复与在途承诺后的余量计算。没有余量时不启动推测性工作。只有同一输入在相同保护条件下节约的关键路径和资源超过新增成本，才提高预热强度。

### 2.4 什么情况下可以少比较（D-E42）

**当前参考路径。** [准备索引](../crates/loom-core/src/preparation/index.rs)与[可选明细展开](../crates/loom-core/src/preparation/index/prepared.rs)限于一份不可变请求及其既定目标。当前最多八个目标，每目标至多六十四片。发布摘要时预计算相对延迟，不保存执行权。新的请求、目标、成员或绑定变化重建，撤销先行。启用供给窗口时须覆盖全部目标且与本次时刻一致。真实容量和权限在决策时复核。

Adaptive 的目标是最早开工。先按已到槽的稳定标识、后按未来槽时刻及既定次序遍历。对通过校验的实例，令 `G = max(现在, 槽可用, 前驱就绪)`，`S = max(G, 预计可见)`。跳过不在有效期内的结果，只有更早才替换当前最佳。由于后续 G 不减，遇到 `S = G` 且并列保留先到者时可停。可选路径只展开中选实例的分片明细。供给失效、过期、计算溢出或缺摘要按原拒绝或未知规则处理。这个结论限于所用目标和给定输入。

**首词元旁路对照（待验证）。** 沿用同一公平选择与硬约束。假定本次首词元在解码端生成，独立接收位已获准，时刻可比，W 为预填充与交接时长，D 为解码最早可算时刻，R 为解码尾时长。算例中这些量已知且固定。`T = max(S + W, D) + R`，故 `max(G + W, D) + R` 是下界。按下界排序，只有剩余最小下界严格大于当前最佳才停。相等继续看，最终按稳定实例编号打平。

若首词元在另一端产生、交接分块、接收与解码共用槽或尾时长未知，须重新推导。仅有经验分位数时，比较所有合法的有限候选，不按估计剪枝。比较含不确定性的预测只说明在既定模型下的选择，不保证真实最优。完整枚举同时核对选中标识、时间与拒绝原因。小池另查候选截断造成的遗漏。

**不得牺牲后续交付。** 对首词元更早的选择，另看输出间隔、每词元时延、长请求与小租户等待、重试和每获配设备小时合格产出。以[独立反例](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/memo/20261223_002_COMPUTE_BEFORE_SCHEDULING/README.md)固定回归输入，旁路比较不占真实槽、不签租约、不触发第二次预取或发布。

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

在各步骤必须串行时，恢复或继续的预计时延可按下式分解。并发路径改用下文的依赖关系。

\[
T_a = T_{queue}+T_{lookup}+T_{transfer}+T_{conversion}+T_{execute}+T_{merge}+T_{interference}+E[T_{fallback}]
\]

货币成本、能耗、介质磨损和风险单独记录，不能在未说明权重时直接相加。每个估计携带环境纪元、校准样本和有效期。没有可用估计时使用保守回退。

### 4.1 计算槽和数据可以同时等待

只有两条路径可独立开始时，才取两者耗时的最大值。以决策结束为共同起点，W 是等待计算槽的剩余时间，P 是直到全部必要分片通过验证且对消费者可见的剩余时间。暴露给请求的额外等待为 `max(0, P − W)`。跨阶段已启动的准备只计剩余部分。若必须先拿到设备缓冲才能启动传输，就从实际可启动时刻计算。按依赖图取最长路径，串行工作、转换和同步按实际顺序计。

比较 A 的轻量派发与 C 的精细选址。后续计算相同且给 C 本地命中时，A 更早开工的条件为 `S_C − S_A > W_A − W_C + max(0, P_A − W_A)`，S 为决策延迟。两边都要取数时按各自真实依赖比较。长上下文、共享带宽拥塞、唯一热副本、热点转移或明显的排队差异均可能改变选择。不得主动延长队列制造覆盖率。

用同一请求的配对样本估计剩余等待与尾部，不能对两个独立均值求差代替。重叠只降低关键路径时延，不免除 GPU 占用、HBM、读写和链路计费。在 Warp Factor 和运行窗口中对同一段等待只校准一次。端点毫秒估计只供选路，不能直接和无量纲收益相减。

### 4.2 为下一次派发估计增量成本（设计目标）

[工厂核算](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/TOKEN_FACTORY_ACCOUNTING.md)按账期核对完整成本。阶段派发关心在当前已承诺的资源和任务之上，再选择这个动作会新增什么。先记录各候选的预测，再做离线影子对照。当前确定性规则保持为基线。

1. 沿用 §2 的硬约束。按完整副本去重并限制扫描数量，剔除不能满足授权、布局、可见性、围栏、预算、公平份额和服务承诺的动作。等待老化与受保护租户的保留不能被低价覆盖。集合为空按原拒绝或等待规则处理。
2. 在同一决策窗口比较增量。对候选 a 取 `ΔC(a) = 新增计费单元 + 增量电费 + 额外传输与存储费 + 期望回退开支`。各项先换算到同一货币与时间范围，排除已打包项目。重算按实际新增资源计，若已含在执行估计中不再加。预留卡仍在合同内时，新增一次请求的租金可为零。若请求导致跨越额外计费步长或启动新组，则计入完整新增承诺。
3. 时延、机会成本与货币分列。只有满足同等时限、公平与容量约束且估值可比时才以增量费用择优。对已承诺工作造成的延误先按原约束处理。估计误差覆盖价差时保留原有稳定顺序。不得把历史平均单位成本、客户定价或租户利润作为优先权。
4. 仅使用本地有版本、时效和环境绑定的增量摘要。记录估计输入、候选数、排除原因、原动作、影子动作、实际用量与无法比较的原因。过期或缺字段时整次退回原策略，不能把缺失的候选按零成本排序。执行前重验租约和成员代次。禁用优化不能撤销原有保护。
5. 调度与控制面都不得为每个 Token 同步请求计价、财务系统或模型判断。新策略在 C34 与 CT4 先验后才进入 C35、CT5 同窗对照。另报热路径耗时、拒绝、积压、TTFT、TPOT、逐租户合格产量和完整成本，任一必需条件退化即撤回。

**反例。** 驻留副本甲仍在已付时段，副本乙缓存更热但要新开一个计费单元。若两者都能按时交付，先比较甲的重算与乙的新增持有和搬运。若甲排队将违约，则不能因租金已付就选甲。若只修改客户报价，候选范围与派发结果应保持不变。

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

### 5.5 在排队或上个阶段准备数据

- 先从已认证的放置事件与可知依赖产生有时限的 `DataDemand`，限定对象修订、精确区间、布局、目标代次、用途及字节上限。按作用域、需求版本、目标和尝试合并重复事件，撤回使旧意图失效。禁止提前授予运行或发布权。
- 用数据层的本地摘要选择有限目标。估计只用于排序，必要预留须逐项有效。预取、恢复和正常解码共享的路径按真实瓶颈限流，预留恢复与关键流量份额。预测收益不足以抵偿带宽、驱逐和干扰时跳过。无历史时使用保守静态策略。
- 若目标需要独占缓冲，先取得该缓冲的有界授权。将数据准备与排队并行，在安全点核查所需 Completion、布局、时限、当前可见性和额度。未就绪不得把准备中目标交给 TachyAware。取消或换代后等待清理，未确认不退账。
- 若排队比预期短，可保留已就绪路径、就地重算、等待或显式失败。重算须有独立获准计划。不能把带宽预测、缓存命中率或预留当作执行证据。语言模型离线时以上流程仍须可用。

`ContinueLocal` 与 `ReadyPrefix` 所在的本地适配只证明该次本地继续。§2.4 另有进程内候选与供给对照。两者都不能证明多机接收、真实传输、整组重建或跨机回退已经成立。

## 6. 大模型参与点

大模型可以生成候选动作、估计工具等待区间、摘要异常、预测状态热度和解释人工确认请求。以下决策必须由确定性策略或人工完成

- 授予或扩大能力
- 改变租户配额和网络出口
- 接受未验证的状态命中
- 放行不可逆外部副作用
- 绕过布局、校验、租约、预算或 fencing

模型建议必须带置信度、来源、过期时间和可追踪的 `policy_revision`。预测错误只能造成额外时延或资源成本，不能改变正确性。

### 6.1 学习策略怎样进入评估

第一版只需本地规则、近期分位数和固定上限。若现有估计在突发、长上下文或工具等待时持续偏离实际，先选一个可验证的目标，例如“下一阶段在可用槽到来前完成准备的概率”。先与分桶统计、小型树模型对照。只有额外净收益覆盖特征、推断和失效成本时，再考虑训练专用模型。

沿用[训练样本与公开轨迹清单](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/memo/20261222_001_CONSOLE_CLUSTER_LAB/LOOM_SCHEDULING_NOTES.md)。公开轨迹校准到达和负载形态，合成轨迹注入故障，获准的脱敏实测提供本次决策时可见的特征和实际结果。未选择的动作只在独立对照中估算。按时间和完整会话隔离评估集，保留超时、取消与删失样本。禁止把事后命中或实际输出长度作为决策时输入。

离线回放通过后才做异步影子预测。固定同一排序与预算，只替换预测值。记录尾部误差、逐租户服务结果、预测开销和回退频次。输入漂移、预估超时或缺少收益证据就使用原规则。任何大模型服务离线都不能阻塞正常派发、释放和故障接管。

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
bounded_actions(run, facts, policy):
  groups = bounded_distinct_ready_groups(facts, run.stage, policy.max_candidates)
  actions = stage_actions_including_wait_and_release(run, groups)
  return feasible_actions(actions, facts, groups)

on_run_ready(run):
  scope = authenticate_and_scope(run)
  policy = verified_local_policy(scope)
  facts = cell.scoped_snapshot(scope)
  require(current(scope, facts) and compatible_plan(run, facts))
  candidates = bounded_actions(run, facts, policy)
  if candidates.empty:
    return explicit_admission_failure_or_verified_fallback(run)

  commitments = data_layer.performance_commitments_snapshot(run.data_demands)
  candidates = apply_reservation_feasibility_gate(candidates, commitments)
  if candidates.empty:
    return explicit_admission_failure_or_verified_fallback(run)
  scored = [score(action, calibrated_model, run.quality, commitments) for action in candidates]
  decision = stable_argmax(scored, policy.tie_break)
  if waits_or_releases_without_data_demand(decision):
    return recheck_and_apply_bounded_wait_or_drain(run, decision, scope)
  demand = to_data_demand(run, decision)
  reservation = debit_once_if_current(scope, run, decision)
  try:
    preparation = start_or_join_authorized_preparation(demand, decision, reservation)
    return enqueue_until_ready_or_deadline(run, decision, preparation, reservation)
  on_failure_or_unknown:
    cancel_or_reconcile_preparation(run, reservation)
    fence_and_reconcile_attempt_before_refund(run, reservation)

on_stage_wakeup(run, decision, preparation, reservation):
  try:
    require(current_owner_and_attempt(run, decision, preparation, reservation))
    if expired_or_cancelled(run, preparation, reservation):
      return revoke_fence_and_settle_once(run, preparation, reservation)
    if still_pending(preparation):
      return await_next_event_with_original_deadline(preparation, reservation)
    bundle = verify_completion_or_local_evidence(preparation)
    scope = recheck_policy_group_and_budget(run, decision, reservation)
    ticket = bind_quantum_identity_once(run, decision, reservation)
    routes = issue_bounded_route_scope(scope, decision, ticket, bundle)
    endpoint = select_ready_endpoint_or_fail(routes, bundle)
    lease = reserve_increment_once(endpoint, ticket, reservation, bounded_ttl)
    quantum = commit_if_current(routes, ticket, decision, lease, bundle.ref, reservation)
    return warp.activate_after_recheck(quantum, run.profile)
  on_failure_or_unknown:
    cancel_or_reconcile_preparation(run, reservation)
    fence_and_reconcile_attempt_before_refund(run, reservation)

on_failure(quantum):
  fence_old_attempt_and_keep_pending_charges(quantum)
  tachy_data.cancel_or_settle(quantum.bundle_ref)
  record_data_performance_violation_if_needed(quantum)
  if has_unknown_publication_or_tool_effect(quantum):
    return reconcile_original_intent(quantum)
  if publication_already_committed(quantum):
    return reconcile_committed_boundary_and_costs(quantum)
  return choose_verified_fallback_or_requeue_if_fenced(quantum.run_id)

on_runtime_observation(run, window):
  facts = merge_local_observations(window, completion_facts, commitment_facts)
  if safety_or_correctness_risk(facts):
    return safe_pause_drain_or_fallback(facts)
  policy = verified_local_policy(authenticate_and_scope(run))
  candidates = bounded_actions(run, facts, policy)
  return propose_for_next_safe_point(candidates, facts)
```

到达、撤销或超时等事件触发回调。返回等待会立即结束本次回调，不延长原始期限。选择前校验当前部署与执行资格，`RouteScope` 必须绑定本次确定的 Quantum 身份，最终提交再验证同一身份。重复通知查原尝试结果，不重复保留或执行。已确认提交后的异常，先核对原决定并围栏，再判能否重试。后台意图、正式分发与节点执行各自核对授权。

## 9. 可解释记录

每个决策保存候选动作、硬约束拒绝理由、评分输入、策略版本、环境纪元、模型建议及其是否采纳、数据层 PlanBundle 引用、租约、结果和回退原因。决策日志支持确定性重放，不要求重新执行模型即可得到相同模型正文。

本例省略错误类型。所有重试依运行、尝试、预留及代次对账。异步反馈只能触发安全点重判，不能直接授权新阶段。参见 [生态备忘录](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/memo/20261220_001_INFERENCE_CORRECTNESS_AND_TENANCY/INFERENCE_CORRECTNESS_AND_TENANCY_MEMO.md)和[联合计划](https://github.com/tachyos/tachy-ecosystem/blob/main/docs/memo/20261216_001_AI_FACTORY_RUNTIME_ORCHESTRATION/JOINT_DEVELOPMENT_PLAN.md)。

## 10. 可推翻的对照

固定质量、租户配额、请求轨迹、总设备时间和原生引擎优化。依次对照负载派发、精细选址、排队期准备、后台驻留、驻留加精细选址，以及根据剩余等待切换路径。预测器只在同一控制律下单独替换。报告按期可见率、暴露等待、误搬字节、决策尾部、拒绝和分租户达标产出。参考就绪时刻用不增加推测流量的同轨迹基线。覆盖反例包括精细选址省时超过决策差、共享路径饱和、最后一个分片迟到、预留过期和旧结果到达。安全和公平约束不变，若维护成本吃掉收益就保留较简方案。

## 更改记录

- v0.13（2026-12-23）　说明已有 F 最早开工判据，另列首词元下界、并列次序、反例和完整比较要求。
- v0.12（2026-12-23）　更新调度算法、联合计划、计算正确性与租户治理的引用。
- v0.11（2026-12-22）　给出边际计费的候选筛选、影子回放、价格失效与安全回退判据。
- v0.10（2026-12-22）　给出有界派发的确定性基线、回填边界和提前准备的收益核对方法。
- v0.9（2026-12-22）　分离整组放置和阶段派发，明确异步数据准备的代价、激活条件、拥塞回退与反例。
- v0.8（2026-12-20）：加入租户份额守恒、重验、预留失败处理和安全点重判，修复二次过滤后空集合。

- v0.7（2026-12-19）：登记 D-E35 TachyAware RouteScope 签发、阶段级反馈和安全/性能双证据门。

- v0.4（2026-12-18）：加入 ReplayFullPrefix 和控制面重新编译候选动作，明确编译不进入推理热路径。
- v0.6（2026-12-19）：补充 Loom 动态性能感知与 Data Layer 承诺的前馈／反馈联合控制、观测窗口、防抖和安全回退。
- v0.3（2026-12-17）：补充 Tachy 生态核心原则的显式约束，并与数据安全、计算正确性和性能验证边界对齐。
- v0.2（2026-12-16）：增加 Warp Factor 结构化评估和记录要求。
