# Lume 实施路线与验收标准

状态：设计。交付目标是 Rust 流批引擎、Flink 2.0 SQL 语法和 Lume Console。兼容范围不包含 Flink REST API。

P3的任务退役后迟到部署已通过 [Worker30准入保护](admission-fencing.md) 补齐限定实现与本地专项。新目录采用作业7/SQL6，保留旧目录协议；此项不关闭完整P3或P0–P7。

P3/P5的 [Key Group状态组件](keyed-stages.md) 已开始补齐固定分片、路由与恢复后的归属重分配；当前仍是组件执行；[独立 Owner 与 Hash Exchange](owner-exchange.md) 继续补齐真实实例与数据31，完整 Source/Worker 全局切面和公开 SQL 扩缩容尚未完成。

[分区 SQL 全局决定](keyed-sql.md) 已补齐真实 Source/宿主/Owner/根输出的组件级持久化与恢复；当前进程编排仍在本地串行运行，不关闭公开多 Worker 的整链验收。

后续 [Worker32](keyed-worker.md) 已将这些组件接入公开 SQL、多 Worker 任务、独占组状态、Hash RowOp、全局切面和原生 Console，并开放保存后 P3/P5 重分配。独立组件的历史证据继续保留；该布局的持久 Job/SQL/控制注册表、自动重启、Kafka 分区切面及完整阶段范围仍待完成。

[分区 SQL 持久管理](durable-keyed.md) 后续已接通作业8/SQL7、同 Job 启动恢复、SQL/控制身份、固定 N/实际 P 与有限自动重启，并完成 437 项 Rust、进程故障、历史 Worker 和 Console 专项。该项不关闭 Kafka 分区切面、HA、跨机器状态、时间/窗口或完整阶段范围。

后续 [分区决定维护](keyed-disposal.md) 已补齐该布局的周期保留、墓碑登记与手动释放，并验证维护间隙下的同 Job 恢复；整链退役与配额仍待实现，不关闭完整 P0–P7。

## 1 阶段划分

| 阶段 | 主要工作 | 必须通过的验收 |
| --- | --- | --- |
| P0 规范与原型 | 固定 2.0.0 参考、语法测试集、核心 IR、端口、依赖规则、Arrow 与可选 DataFusion 原型 | 核心无技术框架依赖；一个查询能生成流批两种计划；批内核受控取消与内存预算可行 |
| P1 单机流批与 UI | 文件/测试 Source、Print 与文件 Sink、基础 SQL、表达式、聚合、TUMBLE、EOF、本地运行、Console | 有限事件分别跑流和批，物化结果一致；UI 提交、DAG、状态、取消完整可用 |
| P2 可恢复流处理 | Kafka、Keyed State、Timer、Watermark、aligned checkpoint、恢复提交、基础快照 UI | 故障重放无输入缺口；状态正确；具备事务能力的 Sink 满足其承诺 |
| P3 分布式流与管理 | Coordinator/Worker、RPC、Credit 背压、部署、资源预留、整作业恢复、历史与 Worker 页面 | 多 Worker SQL 长期运行；Worker 失败恢复；慢 Sink 不造成无界内存增长 |
| P4 分布式批与外存 | Stage 调度、阻塞 Shuffle、Spill、Join、排序、重算、批 Stage UI | 数据超过分配内存可完成；Shuffle 丢失可重算；少于全图并发资源仍可调度 |
| P5 混合与高级状态 | 维表快照 Join、快照加 CDC、Savepoint、扩缩容、异步状态、远程后端原型 | 历史增量边界无遗漏与重复；Key Group 迁移正确；在途状态请求不越过快照 |
| P6 SQL 与运维扩展 | 高级窗口、Top N、OVER、Temporal Join、Statement Set、Materialized Table、HA、Kubernetes | 逐项通过 SQL 矩阵；领导者切换有 fencing；声明式刷新可追踪与恢复 |
| P7 生态补齐 | CEP、广播状态、更多连接器与格式、函数执行、跨语言扩展、专用性能优化 | 按固定功能清单关闭差异，功能与故障测试可复现 |

这是依赖顺序与验收门槛，不是日历工期。P5 涉及多个较大的独立能力，应分里程碑推进，不能把远程状态、扩缩容和 CDC 作为一个不可拆分交付。

## 2 全能力清单

“重写所有实现”按功能验收。建立可机读登记表，并包含 SQL 之外的引擎能力：

- SQL 方言、类型、函数、DDL、查询、时间、窗口与错误分类。
- Rust DataStream API、状态与 Timer、异步函数、广播、侧输出与 CEP。
- 有界无界 Source、Split 枚举、变更格式、Sink 模式与一致性保证。
- Checkpoint、Savepoint、状态 Schema 演进、重分布和连续计算切换。
- 任务部署、内存、背压、Shuffle、Spill、重算、自适应执行和倾斜处理。
- Catalog、会话、Operation、声明式刷新、结果拉取与保留。
- 集群资源、Standalone、Kubernetes、HA、历史、指标、日志和 Console。
- 文件系统、表格式与外置连接器生态；每项固定独立版本。

每项至少包含定义、参考版本、实现状态、执行模式、依赖、验证集合、已知差异和目标阶段。第一版的 Flink 1.19 参照表不再作为兼容依据。

Java 类加载、JVM 内存管理和 Java 序列化等机制不逐类重写，登记其对用户有用的能力并选择 Rust 实现。Java JAR、Flink REST 和 Flink 二进制状态迁移不在当前兼容范围内。

## 3 首个版本的实施顺序

1. 建立 types、expression、plan 与作业/一致性状态机的最小领域结构。
2. 建立解析端口与 Flink SQL 前端，支持基础 DDL、SET、INSERT SELECT 和 TUMBLE。
3. 实现进程内 Source、向量化 Filter/Project、聚合、事件时间和 EOF。
4. 为同一个关系 IR 添加流式与批式物理规则。
5. 完成 Native API、CLI 和 Console 的一条真实提交链路。
6. 增加固定 Parquet 输入与输出，建立流批结果对照。
7. 只有语义与控制链路通过后，再引入 Kafka、持久化状态和真实故障恢复。

原型允许先用少量 crate，但物理计划不能携带 HTTP DTO 或 DataFusion 公共类型。UI 从真实 API 读取，不用演示数据冒充执行进度。

## 4 架构验收

| 规则 | 检查方式 |
| --- | --- |
| 核心无 Tokio/HTTP/RPC/Arrow/DataFusion/存储 SDK | Cargo metadata 与依赖白名单 |
| 模块图无环，应用不反向依赖适配器 | 自动检查依赖图 |
| Domain、Wire 与 HTTP 类型分离 | 公共接口审查与契约测试 |
| DataFusion 为可替换适配 | 禁止其他模块直接引用其公共计划类型 |
| 领域迁移无隐式 I/O | 使用内存端口、虚拟时钟和确定性事件测试 |
| 热路径按批处理，有界资源 | 内存预算与背压集成测试 |
| UI 只使用 Lume API | 客户端契约及前端依赖检查 |

架构约束在 CI 中执行。增加依赖或引入跨层引用时，先修改架构决策并说明必要性，不靠无限扩大的例外名单维持通过。

## 5 语义验收

最小事件集：用户 1 在 12:00:10 支付 10.00，12:00:20 支付 20.00；用户 2 在 12:00:30 支付 7.00。同一分钟窗口结果为用户 1 的 30.00、用户 2 的 7.00。

测试分别使用批窗口、有限流 EOF 和无界流显式 Watermark 关闭窗口。不能用不同的输入截断条件后直接比较结果。

增加乱序、重复、删除、更新、NULL、空输入、空闲恢复、单侧 EOF、时区和 Decimal 测试。流输出按 RowOp 物化；没有 ORDER BY 时按多重集比较。

SQL 对照基线固定 Flink 2.0.0，外置 Kafka 等连接器另锁版本。解析覆盖率与执行覆盖率分别报告。Lume 原生扩展不计为 Flink 兼容项。

REST API 单独验证 Lume 的提交、查询、取消、恢复、会话和幂等行为，不运行 Flink REST 兼容测试，也不以原版 Flink Dashboard 能否连接作为交付条件。UI 验收使用 Lume Console 与原生 API 的真实链路。

SQL 方言、Native API、Worker 协议与计划/状态格式分别维护版本和兼容测试。发布时分别报告 SQL 覆盖、原生接口稳定性和历史作业恢复结果，避免把管理接口一致性当作 SQL 兼容证据。

## 6 故障验收

| 故障点 | 必须成立的性质 |
| --- | --- |
| Source 读后未发 | offset 恢复没有缺口 |
| 多通道 Barrier 对齐中 | 不保存混合切面的状态 |
| 状态快照完成但未上报 | 不恢复不完整 Checkpoint |
| Sink prepare 后 | 根据持久化决定恢复或清理 |
| commit 已决定但 ACK 丢失 | 幂等完成，不重复外部效果 |
| Coordinator 切换，旧 Worker 仍存活 | 旧领导者与 Attempt 被 fencing |
| Shuffle 只写一半或磁盘丢失 | 不消费半文件，能回退重算 |
| 批最终提交中退出 | 恢复提交，不把部分输出当成功 |
| 历史到增量切换中退出 | 沿用原快照与原日志位点 |
| UI 请求超时或重复提交 | 原 Operation 可查询，幂等键阻止重复动作 |

还需验证磁盘满、快照超时、Kafka 保留期与事务超时、取消和恢复竞态。初期用可控事件调度复现次序，随后再做真实进程、网络和存储故障。

## 7 性能评估

流侧记录吞吐、延迟分位数、Watermark 延迟、背压、状态体积、快照与恢复耗时。批侧记录总耗时、峰值内存、CPU、Spill、Shuffle、Stage 重试和资源占用。UI 记录查询耗时和控制面负载，避免管理查询拖慢作业。

比较时固定硬件、输入、并行度、内存、持久化和一致性等级。先验证等价语义，再评价性能；Rust、Arrow 或存算分离都不自动保证更快。

## 8 当前交付状态

本地性能基线（2026-11-06）已按第 7 节建立：批量、流式吞吐与空载控制面延迟的测量方法、
机器/构建元数据和当前数字见 [本地性能基线](performance.md)；它是同机对比基线，不是 SLO，
事件延迟分位数、背压、状态体积、Checkpoint/Restore 与多 Worker 扩展性仍在后续范围。

[SQL 日时间隔](intervals.md) 已在窗口与 Watermark 中补齐小数秒、复合限定符和精度规则，前端归一化到既有毫秒字段，并用真实历史程序验证执行/恢复兼容。独立间隔值、通用时间算术和完整 P1 仍需继续实现。

[CUMULATE 累计窗口](cumulate.md) 已补齐统一窗口规格、惰性分配、流批时间/输出策略、独立 Plan v5 与 Worker v19 准入，以及已有各布局的状态恢复。固定 Flink 对照同时修正新 SQL 的整数 AVG；本地验收单独登记参考规划器异常与历史冻结计划。该项进展不关闭完整语法、流式多输入或其余阶段。

已经实现首轮单机 SQL、流批窗口执行、文件适配、Native API 与 Console，并完成对应的本地验收。完整 P0 至 P7 目标尚未完成，后续要求和验收证据见 [实现进度](progress.md)。

批执行已具备固定 Source/分区 Compute/Finalize 模板、SQL 并行度与自动路由，以及实际参与调度和 UI 的核心 DAG 校验，见 [SQL 批并行与 DAG](automatic-batch.md)。有界关系树、外存 Join、跨 Worker 关系 Stage、就绪阶段并发、封存结果采用/局部重算和同 Job 持久恢复也已通过限定范围的本地验收，见 [关系批 DAG](relational-dag.md)。单个 Join 的 [Hash 分区并行](parallel-join.md) 也已通过限定范围验收。显式 [Broadcast Join](broadcast-join.md) 已开放；有界批 [UNION/UNION ALL](union.md) 已开放；自动选边/成本优化、任意公共子表达式优化与更多流状态拓扑仍需继续实现；无状态多 Source 流式分支另见 [v21](multi-source-network.md)。

有界批 [WITH / CTE](cte.md) 已接入现有物理计划、执行与恢复格式，支持限定范围的作用域与列名校验。基础作用域首先按树形计划落地；同一词法绑定的共享扫描与 DAG 已由下一阶段补齐，流式无状态引用展开见 [关系事件时间](relational-time.md)，共享流生产者仍未开放。完整 P0–P7 仍有剩余范围。

同一词法 CTE 的 [有界共享执行](shared-cte.md) 已开放，具备实际多消费者 DAG、统一列需求与独立版本恢复。任意查询 CSE、流式共享、更多状态参与者的 Barrier、成本优化、跨机器存储和完整资源回收仍在剩余范围。

有界批 [USING / NATURAL Join](using-join.md) 已从语法识别补齐到执行，通过应用层命名空间生成现有物理 Join/表达式，复用各布局与恢复格式；流式 Join、完整 SQL 语法/语义覆盖与其他阶段仍未完成。

[SQL 会话生命周期](sql-session-lifecycle.md) 已开放显式关闭、可配置空闲过期和受回执保护的有界关闭事实。完整 Worker/v3 的持久范围、原作业与回执恢复已验收；长期归档、其他布局的持久注册表和全阶段剩余能力继续推进。

P4 的有界批根 DISTINCT 已完成 [分区并行实现与限定验收](parallel-distinct.md)，包含真实 Spill、故障恢复和事务输出；嵌套 DISTINCT 分布式重写、分布式最终归并、自动成本优化和其余 P4 验收继续推进。

[根据部署布局生成 EXPLAIN](physical-explain.md) 已完成限定实现：运行时只读规划、逻辑/物理图、端口与 Schema、CLI/Console 和不可变解释回执；不读取输入或预留任务，仍需继续补齐完整计划属性与 SQL 覆盖。

当前非最新 Savepoint/Stop 的显式释放已提供应用维护端口、本地/活跃 Worker 协调、持久幂等回执以及 CLI/Console。原生 `POST /api/v1/checkpoints/dispose` 完成后返回回执，未修改 Flink SQL 或引入 Flink REST 兼容；最新决定与整链退役边界见 [手动保存点释放](savepoint-disposal.md)。


[输入门控](input-gate.md) 已集成进 v3：逐批记录游标与快照命令校验、540 种领域交错和实际 Flink 水位对照，以及真实错误帧的失败/空恢复点视图均已验收。该 v3 专项只验证原有单通道集成。完整单任务的 [流式 UNION ALL](stream-union.md) 有独立位点向量，网络多输入与全局 epoch 后续已接入独立 [v21](multi-source-network.md)。

[跨 Worker 多 Source](multi-source-network.md) 已接入独立 v21、全 Source Ready/零切面、持久 ID 的全局 Barrier、多任务日志 v3 与整图恢复，并完成真实三进程故障验收；流 Join、多 Compute 状态参与者、Hash/Broadcast 与完整 P0–P7 继续推进。

[关系事件时间窗口](relational-time.md) 已接入 Plan7/Worker22、流式无状态 WITH、列位置时间属性、全 Source 最小水位和窗口状态恢复；批窗口覆盖本地/完整 Worker 与共享 CTE。分布式批窗口根 profile、共享流生产者、状态分支、流 Join 和完整 P0–P7 继续推进。

[关系窗口批 Stage](batch-relational-time.md) 继续补齐了同一窗口关系在阻塞 DAG 中的执行、重算和最终恢复；仍需状态分片、更多流状态拓扑、跨机器存储和完整 P0–P7。

[增量流式 INNER/CROSS JOIN](stream-join.md) 继续补齐了持续追加关系的双侧状态、分页匹配与原始位点/派生输出的一致恢复。外连接撤回、更多状态任务、TTL/时间界限回收、流 Hash/Broadcast 与完整目标继续推进。

[可撤回 Join 状态核](retractable-join.md) 已通过每个输入前缀的关系对照和跨后端恢复，继续接入带 RowOp 的 SQL 关系端口、可撤回聚合及新版本作业快照；组件通过不代表已完成外连接 SQL 与分布式故障验收。

[可撤回聚合状态核](retractable-aggregate.md) 已补齐 DISTINCT 重数、极值删除、分组可见性与组件恢复，并验证 Join 撤回输入；继续接入带 RowOp 的作业图及统一快照，新 Decimal AVG 查询使用历史 Worker 可执行的既有精确算子。

[带 RowOp 的关系执行图](change-graph.md) 已接通多个可撤回状态核和无状态变换，提供 Source 账本与边/节点交叉校验的组件切面，并验证聚合 v1→v2 行键迁移；继续接入实际任务、版本准入、外部位点和 Sink 决定。

[Worker25 变更 SQL](worker-changes.md) 已将外连接与私有聚合接入独立 Worker 完整计划，保持 Plan9/原生快照/控制协议分别版本化。当前本地验收绑定 `test-results/worker-changes-summary.json`；P3 的跨 Task 变更、持久远程接入以及其余 P0–P7 能力继续推进。

[Worker26 持久协调](durable-changes.md) 已补齐 Plan9 的 v4 作业/SQL 日志和控制恢复。367 项 Rust 及进程/Console/版本回归形成独立验收，完整 P0–P7 与跨 Task 变更、状态分片和长期管理继续推进。

[Worker27 Source/Compute](network-changes.md) 已接入 Plan9 原始追加 Source、全局 Barrier 和 v5 持久流水。368项 Rust、13组专项、14项固定 SQL、真实历史非终态接续、Console/CLI及八组旧路径回归形成限定范围验收。跨 Compute 的 RowOp 通道、多分区状态、Kafka/外部变更 Sink、窗口撤回和完整 P0–P7 继续推进。


变更流的[Stage/RowOp组件](change-stages.md)和[全局SQL决定组件](global-change-stages.md)已分别形成独立验收。新全局格式绑定真实读取位点、各Stage状态、参与者实例/Attempt和根输出历史；原 `sql_change_task/version2` 及 Worker27 继续保持原语义。多 Compute 的 Worker 准入、混合原始/RowOp 输入驱动、全局 Barrier、持久部署/控制日志和 Console 链路仍按 P3 继续推进，组件验收不计为公开分布式 SQL 交付。

[混合输入Compute执行器](mixed-stage-compute.md)已完成单Stage驱动与真实TCP组件验收，支持原始Source21与RowOp28、片段边界、全局准备保持、Stop终态和跨进程释放凭据。它尚未接入Worker资源准入、独立Source生命周期、持久日志和公开SQL/Restore/Console，P3继续按完整目标推进。


P3 的 [Worker29 多 Stage](worker-stages.md) 已实现独立 Source/Compute、全局决定、显式恢复和原生 Console 链路。397项 Rust、实际五 Worker API/浏览器及八类进程/重试专项已通过；固定 Flink 的40项真实切面对照及93个全局决定/558份状态产物审核通过；最终构建、回归和预览身份由 `test-results/worker-stages-summary.json` 绑定。该限定交付不包含新布局的持久部署/控制日志、自动重启、状态分区、跨机器状态或完整 P0–P7。


P3 的 [多 Stage 持久协调](durable-change-stages.md) 已补齐作业/SQL布局日志、Coordinator重启、原控制/提交身份和有界整图自动恢复；专项覆盖401项Rust、11项进程/管理、真实旧Worker/Coordinator及Console重启。最终对照与回归证据由 `test-results/durable-stages-summary.json` 绑定，完整目标仍未完成。
