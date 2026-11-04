# Lume 流批一体架构设计

日期：2026 年 11 月 1 日。状态：SQL 单一兼容面设计基线。当前实现与验收范围见 [进度记录](progress.md)。

Lume 使用 Rust 实现流批一体计算引擎，以 Apache Flink 2.0.0 的 SQL 语法为兼容基线，提供 Flink 风格的 Web 作业管理界面。计算引擎、CLI 和 UI 使用 Lume 自有协议，不兼容 Flink REST API。

架构采用 Clean Architecture 与端口适配器模式：核心持有 SQL 关系语义、执行计划和一致性规则，网络、存储、连接器和 UI 位于外层。流批共用关系模型与运行时基础设施，分别选择物理算法、调度和恢复策略。

## 1 设计范围与阅读入口

本方案替代第一版设计。最终目标覆盖 SQL、Rust DataStream API、流批运行时、状态与时间、容错、连接器、部署和可观测性；通过能力清单逐步实现，不以翻译 Java 类数量验收。

| 用户要求 | 本方案决定 |
| --- | --- |
| 结合 Flink 2.0 源码 | 固定官方 2.0.0 提交作为设计与 SQL 对照基线 |
| SQL 语法兼容 Flink | 独立的 Flink SQL 前端，兼容项逐项验收 |
| 具备 flink-ui | 自建 Lume Console，沿用熟悉的作业图、任务、指标和快照操作体验 |
| REST API 无需兼容 | 仅实现 Lume Native API，不维护 Flink 路由、DTO 或状态映射 |
| 架构 clean | 依赖向内、模块无环、边界有测试、协议不进入领域模型 |
| 流批一体 | 统一语义与计划，流批分别规划、调度和恢复 |

配套设计：

- [SQL 兼容与执行设计](sql-compatibility.md)：语法范围、前端结构、兼容矩阵及完整流批 SQL 示例。
- [Lume Console 与原生 API](console-and-api.md)：页面、操作流程、接口和 UI 验收。
- [实施路线与验收标准](implementation-plan.md)：模块落地顺序、能力清单和测试门槛。
- [累计窗口与整数 AVG](cumulate.md)：流批共用的累计分配、迟到语义、版本与实际验收。
- [SQL 日时间隔](intervals.md)：小数秒与复合限定符在适配器内归一化，执行/恢复契约保持不变。
- [关系事件时间与流式 WITH](relational-time.md)：列位置血缘、三种窗口、Worker22 与 CPF10/11 恢复。
- [跨 Worker 多 Source](multi-source-network.md)：原始 Schema 任务图、v21 初始化/全局 Barrier、日志 v3 与整图恢复。
- [流式外连接 SQL](stream-changes.md)：Plan9、绑定 SQL 的独立快照、原生操作与 Console。
- [独立 Worker 变更 SQL](worker-changes.md)：Worker25 完整计划准入、回执确认、原生恢复与能力刷新。
- [变更 SQL 持久协调](durable-changes.md)：Worker26 生命周期、v4 作业/SQL 日志和 Coordinator 重启恢复。
- [独立 Source 与变更 Compute](network-changes.md)：Worker27 原始追加通道、全局切面与持久流水 v5，限定范围已验收。
- [变更 Stage 与 RowOp 组件](change-stages.md)：无连接器程序、Stage 划分、精确通道历史和协议28组件；后续部署见 Worker29。
- [多 Stage 全局 SQL 决定](global-change-stages.md)：独立参与者准备、真实 Source 向量、根日志审核、持久化与强杀恢复组件；后续部署见 Worker29。
- [混合输入 Compute 执行器](mixed-stage-compute.md)：原始21/RowOp28输入、真实TCP对齐/恢复与持久释放凭据。
- [独立 Worker 关系变更 Stage](worker-stages.md)：Worker29 真实 Source/多 Compute、全局切面、显式恢复、原生 API 与 Console。
- [多 Stage 持久协调](durable-change-stages.md)：作业日志6/SQL注册表5、Coordinator 启动恢复、控制与提交身份及有界整图自动重启。
- [任务准入与退役](admission-fencing.md)：Worker30票据、校验阶段资源与真实退出；新目录使用作业7/SQL6，旧目录保持原协议。
- [Key Group 状态组件](keyed-stages.md)：固定组、类型化路由、组绑定程序快照及重新分配；组件证据独立保留。
- [独立 Owner 与 Hash Exchange](owner-exchange.md)：每实例组状态、原生数据31及多进程收据/切面组件。
- [分区 SQL 全局决定](keyed-sql.md)：真实 Source 位点、规范参与者、组状态与根输出的独立提交格式。
- [Worker32 分区状态 SQL](keyed-worker.md)：公开 Source/宿主/Owner 任务、准入与退役、显式恢复/扩缩容及原生 API/Console；后续持久管理单独验收。
- [分区 SQL 持久管理](durable-keyed.md)：作业8/SQL7、固定组数与实际并行度、同 Job/回执恢复、有限自动重启及 fsync 故障验收。
- [分区 SQL Kafka Source](keyed-kafka.md)：raw33、完整分区向量、全局决定 v2 的宿主回执、部分 EOF 与真实 Broker 恢复。
- [本地变更任务](change-task.md)：真实 Source 位点、关系切面与原生变更日志提交；SQL/Worker 网络接入继续推进。
- [带 RowOp 的关系执行图](change-graph.md)：Source 账本、多算子推进与图级组件切面，任务/提交协议仍在推进。
- [可撤回聚合状态核](retractable-aggregate.md)：删除/更新、DISTINCT 重数、极值和恢复核对；统一作业接入仍在推进。
- [可撤回 Join 状态核](retractable-join.md)：外连接关联计数、补 NULL 撤回与跨后端组件快照；SQL 接入仍在推进。
- [流式 UNION ALL](stream-union.md)：同一关系模型上的无状态多输入、Plan6/CPF9/Worker20 与完整任务恢复。
- [输入门控](input-gate.md)：多通道领域状态机与现有 v3 接收端集成，完整多输入部署继续推进。
- [Flink 2.0 基线记录](flink-baseline.json)：固定版本与源码入口。

本文所有命令、配置、类型、接口和能力均为设计目标，不表示当前仓库已实现。

## 2 Flink 2.0 源码基线

### 2.1 固定版本

使用官方 `release-2.0.0`，对应提交 `cc017da9ae12ea58d473d730a84d39440ef928a3`。版本身份由官方 tag 对象核对。[固定源码](https://github.com/apache/flink/tree/cc017da9ae12ea58d473d730a84d39440ef928a3)、[tag 对象](https://api.github.com/repos/apache/flink/git/tags/56611aba639bd9adfcc8b14d5d65bdf43b7ca6c8)。

当前 `/home/bobo/code/flink` 工作区 POM 为 `2.5-SNAPSHOT`，不将该工作区当前分支标记为 2.0。参考源码使用固定提交链接；后续实现时可建立独立参考检出，不改动用户现有源码。

Flink 的发布文档可能随维护版本调整。语法、配置和函数行为有冲突时，以固定源码及其测试为准；维护版修复单独登记，不静默改变兼容基线。

### 2.2 借鉴的机制与源码位置

以下路径均相对于固定的 Flink 2.0.0 源码树：

| 机制 | 源码入口 | Lume 的设计取舍 |
| --- | --- | --- |
| SQL 方言 | flink-table/flink-sql-parser/src/main/codegen/includes/parserImpls.ftl | 将语法与测试整理成 Rust 前端规范 |
| 流批规划 | flink-table/flink-table-planner | 统一关系 IR，分离流批物理规则 |
| 模式选择 | flink-runtime/src/main/java/org/apache/flink/streaming/api/graph/StreamGraphGenerator.java | 区分 Source 有界性与执行模式 |
| 批调度 | flink-runtime/src/main/java/org/apache/flink/runtime/scheduler/adaptivebatch | 从阻塞 Stage 调度逐步演进到自适应执行 |
| Checkpoint | flink-runtime/src/main/java/org/apache/flink/runtime/checkpoint | 独立快照状态机与恢复提交协议 |
| 异步状态 | flink-runtime/src/main/java/org/apache/flink/runtime/asyncprocessing/AsyncExecutionController.java | 同 Key 保序，跨 Key 有界并行 |
| 远程状态 | flink-state-backends/flink-statebackend-forst | 预留存算分离能力，分阶段实现 |
| Materialized Table | flink-table/flink-sql-gateway 的 materializedtable 服务 | 声明式刷新服务，复用流批作业生命周期 |
| Web Dashboard | flink-runtime-web/web-dashboard | 参考信息架构，自建 UI 和 API |

Flink 2.0 的存算分离状态、异步状态访问、Materialized Table 和自适应批执行，为 Lume 的后续演进提供参考；这些能力不应在首期同时承担实现风险。[Flink 2.0 发布说明](https://flink.apache.org/2025/03/24/apache-flink-2.0.0-a-new-era-of-real-time-data-processing/)。

不在 Lume 中复制 JVM 类加载、Java 序列化或 Janino 代码生成结构。Lume 用版本化计划、Rust 算子工厂和表达式内核实现相应职责。

## 3 兼容边界

### 3.1 SQL 是唯一的 Flink 兼容面

本轮确认的边界如下，后续模块设计、排期与验收均按此执行：

| 接口或行为 | 兼容要求 |
| --- | --- |
| SQL 文本 | 以固定 Flink 2.0.0 默认方言为基线，逐项覆盖语法 |
| 已开放执行的 SQL | 校验类型、关系与时间语义；不承诺相同物理计划或性能 |
| SQL 中的配置和连接器属性 | 仅支持能力清单中明确登记的项目 |
| REST 与 SQL Gateway 网络协议 | 使用 Lume 原生协议，不作为 Flink 兼容项 |
| Web UI | 提供 Flink 风格的管理体验，由 Lume Console 实现 |

兼容目标包括 Flink 2.0 SQL 的词法、语法结构、DDL、查询、窗口 TVF、Watermark、主键和会话语句。支持执行的语句必须同时具备正确的关系计算语义，不能只做到解析成功。

兼容进度分为“可解析、可校验、可规划、可执行、已对照验证”，每项分别记录。已识别但执行尚未实现的语法返回明确的能力错误和源码位置，不改变查询含义。

Flink 优化器计划文本、错误文案、内部算子 ID、Java API、JAR、连接器 SPI 和 Savepoint 二进制格式不属于兼容承诺。连接器配置的支持范围独立登记；Java 类名形式的 UDF 声明需要显式的函数适配，不能仅凭同名 SQL 自动运行。

### 3.2 自有 API 和 UI

Lume Console 使用 Lume Native API。原版 Flink Dashboard 不直接连接 Lume，也不增加 Flink REST 协议适配层。页面可以采用相似的信息组织方式，但 API 字段与资源模型按 Lume 实际能力设计。

SQL 兼容与管理接口分别验收：SQL 使用固定版本的语句与结果对照；原生 API 使用 Lume 自己的资源、操作状态和幂等契约测试。Flink 的 REST 路径、字段、HTTP 状态码和版本变化不约束 Lume API，实施路线不安排 Flink REST 适配工作。

SQL Gateway 是“SQL 会话与操作服务”的架构职责，不代表兼容 Flink SQL Gateway REST、JDBC 驱动或原版 SQL Client 协议。Lume CLI 是原生客户端。

### 3.3 配置策略

SQL 入口保留已支持的 Flink 常用设置名称，例如 `execution.runtime-mode`、`execution.checkpointing.interval` 和 `table.local-time-zone`。不再使用第一版的 `execution.mode`、`checkpoint.interval`、`sql.local-time-zone` 作为兼容示例。

Lume 的部署、调度和 UI 配置放在原生配置文件中。未知或尚未支持的执行设置在提交前报错；不能接受后悄悄忽略。SQL 兼容不扩展为 Flink 全量配置兼容。

### 3.4 各契约独立演进

SQL 是唯一需要与 Flink 对照的入口。SQL 文本通过前端生成 Lume 自有关系 IR；编译、提交和管理分别通过应用用例进入引擎。兼容语法不要求运行时沿用 Flink 的对象、部署协议或管理资源。

| 契约 | 版本与验收依据 |
| --- | --- |
| SQL 方言 | 固定 Flink 2.0.0 语法及测试；分别登记解析、校验、规划与执行覆盖 |
| Lume Native API | 自有资源、DTO、错误、幂等与异步操作契约；以 OpenAPI 和客户端契约测试验证 |
| Coordinator 与 Worker 协议 | 自有部署、租约、Attempt、数据交换和能力协商；独立进行混合版本与故障测试 |
| 计划与状态格式 | 自有版本、兼容检查与迁移策略；通过历史产物恢复验证 |
| Lume Console | 基于原生 API 验证 SQL 提交、作业图、指标和控制流程；页面按实际运行能力开放操作 |

SQL 方言升级不自动升级 REST 或快照格式；REST 升级也不改变已冻结 SQL 作业的语义。运行时按明确能力准入，不通过模拟 Flink REST 字段补齐尚未实现的功能。

“具备 flink-ui”在本方案中指提供熟悉的作业管理能力：SQL 工作台、作业列表、执行图、Worker/Task、Watermark、背压、Checkpoint/Savepoint、错误与日志。页面的数据结构由 Lume 持有；流作业突出持续进度与恢复点，批作业突出 Stage、Shuffle、Spill 与最终提交。

## 4 Clean Architecture

### 4.1 依赖方向

```mermaid
flowchart BT
    P[进程组装 Coordinator Worker CLI] --> A[适配器 HTTP RPC 存储 连接器 Arrow]
    P --> U[应用用例与端口]
    A --> U
    U --> D[领域 类型 关系计划 作业与一致性规则]
    A --> D
    W[Lume Console] --> H[Lume Native HTTP API]
    H --> U
```

箭头表示编译依赖方向，不表示数据流。运行时可以通过端口回调外层实现，编译依赖仍然向内。

| 层 | 持有职责 | 允许依赖 |
| --- | --- | --- |
| Domain | SQL 类型与表达式、关系 IR、计划属性、作业与快照状态机、不变量 | 标准库与受控的基础值类型库 |
| Application | 编译 SQL、提交、调度决策、恢复、会话与生命周期用例；端口定义 | Domain |
| Adapters | SQL 文本前端、Arrow 执行、Tokio、RPC、HTTP、状态存储、连接器 | Domain、Application 与各自技术依赖 |
| Composition | 创建配置、线程池、端口实现并启动进程 | 前述各层 |
| Console | 页面、图表、编辑器与用户操作 | 原生 API 客户端，不直接访问 Worker 或存储 |

Domain 不依赖 Tokio、Axum、tonic、prost、serde、Arrow、DataFusion、RocksDB 或对象存储 SDK。网络 DTO、文件路径和数据库句柄不能混入核心实体。Schema、Expr、OperatorSpec 等采用 Lume 自有类型，适配器负责转换。

### 4.2 领域边界与职责

| 边界 | 核心对象 | 不负责 |
| --- | --- | --- |
| SQL 与关系规划 | LogicalType、Expr、RelNode、Traits、PhysicalPlan | 网络部署、事务提交 |
| 作业管理 | JobSpec、ExecutionGraph、Attempt、JobLifecycle | 执行用户算子、渲染页面 |
| 调度 | ResourceRequest、Region、Stage、SchedulingDecision | 直接调用 Kubernetes SDK |
| 状态与一致性 | StateSchema、KeyGroup、CheckpointState、CommitDecision | 具体 SST 编码和 HTTP 请求 |
| Catalog 与函数 | TableDefinition、FunctionSignature、ConnectorCapabilities | 外部连接器读写 |
| SQL 会话 | Session、Statement、Operation、ResultSchema | 决定全局作业的存活时间 |

避免将所有规则放进一个 `common` 或巨大的 Coordinator 类。共享模块只容纳确实跨边界使用的值类型，业务规则留在拥有它的模块。

### 4.3 端口与副作用

应用用例按需要声明 `CatalogRepository`、`JobRepository`、`TaskDeployment`、`CheckpointStore`、`StateSnapshot`、`SinkCommitter`、`ResourceProvider`、`Clock` 等端口。实现放在适配器中，由进程入口显式注入。

SQL 解析同样通过 `SqlFrontend` 端口进入：适配器内部保留 Flink AST，对应用层返回核心定义的未绑定 StatementSpec，绑定器再生成关系 IR。应用层不反向引用 `lume-sql-flink` 或解析库的 AST。

状态机采用“输入命令或事件 → 新状态与待执行动作”的形式。外层执行动作后报告成功或失败，核心据此继续迁移。资源申请、快照上传、Sink 提交不能在状态迁移函数中隐式发生。

持久化提交决定与外部 commit 无法跨系统做一次本地事务，采用先记录决定、再执行可重试动作的协议。该原则同样用于 Task 部署、快照和批结果发布。

### 4.4 对计算热路径的处理

Clean Architecture 不要求为每行数据调用远程接口或动态 Trait。核心 IR 在部署时编译为具体算子与向量化表达式；热路径按批调用，使用具体类型、泛型或枚举分派。

算子数据批和 Arrow 内核位于计算实现模块。核心领域不持有 `RecordBatch`，也不要求在处理每行时反复转换成领域 Row 对象。状态端口采用批量读取、批量更新和快照边界，减少小请求。

异步 I/O 和 CPU 计算使用不同的受控执行资源。网络等待不占用计算线程，长时间计算不阻塞 Tokio reactor。物理计划与运行时预算共同限制并行度和在途数据。

### 4.5 架构规则的自动验收

实现后通过 Cargo metadata 与依赖检查验证：核心层无禁止依赖、模块图无环、应用层不反向引用适配器、DataFusion 只出现在指定适配 crate、Wire DTO 不进入领域接口。

领域状态机用内存端口与虚拟时钟测试，不启动网络服务。端口实现做契约测试；UI、HTTP、存储与算子分别做集成测试。采用 SOLID、组合优先和显式不变量，避免为尚不存在的替换需求创建泛化框架。

## 5 总体运行架构

```mermaid
flowchart TD
    U[Lume Console 与 CLI] --> G[Native API 与 SQL Session Service]
    G --> P[Flink SQL 前端与 Lume Planner]
    P --> C[Coordinator]
    C --> S[流调度或批 Stage 调度]
    S --> W[Workers]
    W --> O[Source 算子 Exchange Sink]
    W --> T[状态 时间 快照]
    W --> B[内存 Spill Shuffle]
    C --> M[作业元数据与提交决定]
    W --> Q[指标与运行事件]
    Q --> R[查询视图与历史归档]
    R --> G
```

协调器持有作业控制权，Worker 执行计算。SQL 编译可先与 Coordinator 同进程运行，后续通过端口拆成独立服务；从模块上保持分离，首期部署不必引入大量服务进程。

当前独立进程部署包括完整单任务计划，以及跨 Worker 的单 Source → Compute 布局，包含幂等准入、资源预留、租约与有界报告。后者已有 Forward Arrow Exchange、字节额度与两阶段一致切面/显式恢复，见 [部署协议](cluster-runtime.md) 和 [一致切面](aligned-checkpoints.md)。活跃 Coordinator 内已有有界流重启，见 [自动重启](automatic-restart.md)。单 Forward 批图已有[持久 Coordinator 恢复](batch-coordinator-recovery.md)。完整计划/v3 流图也有可选[持久作业管理](coordinator-recovery.md)。该模式也有[持久控制 Operation/key](durable-controls.md)与 [SQL 会话/脚本持久管理](sql-journal.md)。SQL 批并行度、自动路由与核心 DAG 校验见 [批 DAG](automatic-batch.md)，流式多输入 Barrier 与网络拓扑见 [v21](multi-source-network.md)；多分区流 Exchange 仍需实现。[会话关闭/过期](sql-session-lifecycle.md) 已有原生生命周期与持久回执保护。任意 SQL 多 Stage 批图、更多布局、完整事件历史与 HA 仍按下述设计继续实现。

管理查询读取缓存或归档的运行视图，避免每次 UI 刷新遍历所有 Task 或阻塞调度线程。关键操作通过应用用例进入真实状态机，UI 不直接修改作业表的状态字段。

JobSpec 固定 SQL、Catalog 快照、函数版本、连接器能力、物理计划、状态拓扑和原始配置。WirePlan、Checkpoint manifest 和对外 HTTP Schema 分别版本化，不能用任意 Rust 结构体自动序列化结果充当永久协议。

当前有界关系树已可编译为 Input/Kernel/Join/Finalize Stage，通过 v12 部署到不同 Worker，并用 v5 批图日志复用封存结果、局部重算和恢复同 Job；详见 [关系批 DAG](relational-dag.md)。就绪队列按槽位/预算并发运行独立阶段，完成后立即解锁后继；SQL 并行度 2..32 时新增 v13 [分区 Hash Join](parallel-join.md)，两侧 Exchange、多个 Join 与统一 Gather/Finalize 沿用上述不变量；显式 v14 [Broadcast Join](broadcast-join.md) 已包含全局未匹配右行判定；自动选边/成本优化仍需实现；流式多 Source 对齐另见 [v21](multi-source-network.md)。

当前另已通过 [Worker29](worker-stages.md) 开放真实多 Source、多 Compute 的原始/RowOp 混合流水，并通过 [持久多 Stage](durable-change-stages.md) 补齐可选的作业/控制/SQL 日志、同 Job Coordinator 恢复和有界自动重启。每个 Stage 当前仍为单实例，状态分区、跨机器状态和完整布局自动选择继续推进。

## 6 流批一体的语义与规划

### 6.1 统一动态关系

批输入是固定关系，流输入以变更持续维护关系。变更包含 Insert、UpdateBefore、UpdateAfter、Delete；输出模式分为 Append、Upsert 与 Retract。

例如 `SELECT user_id, SUM(amount) FROM orders GROUP BY user_id`，批计算输出每个用户最终金额；流计算维护用户金额并输出更新。二者共用关系语义，输出时机和物理结构不同。

Upsert 必须有稳定唯一键；将 Upsert 转为 Retract 需要保存旧值。Filter 需要处理更新前后跨越条件的情况；删除参与 MIN/MAX 的值需要有序多重集或等价索引。Sink 必须声明可以接收的变更，不能把更新聚合直接写成普通追加文件。

### 6.2 有界性与执行模式

| 输入与设置 | 执行策略 |
| --- | --- |
| SQL 显式 Streaming | 支持有界或无界 Source，选择流物理计划 |
| SQL 显式 Batch | 要求全部 Source 有界，选择批物理计划 |
| 兼容 SQL 未设置模式 | 采用基线的流式默认行为；在支持矩阵中验证 |
| 原生 Auto 模式 | Lume 扩展入口，全有界时尝试批计划，否则流计划 |

Auto 不作为 Flink SQL 语法兼容的隐含行为；使用者必须明确启用 Lume 原生扩展。Auto 还需检查算子能力，不能仅凭 Source 有界就忽略其他约束。

文件读取固定清单属于有界输入，持续发现文件属于无界输入。Kafka 固定分区集合与 `[start, stop)` offset 可以作为批输入，持续订阅则无界。LIMIT 或事件时间 WHERE 条件不能证明永久订阅的 Source 会结束。

### 6.3 核心计划属性

每个关系节点推导 Schema、NULL 属性、唯一键、有界性、变更模式、分区、排序、统计量、事件时间与 Watermark 血缘、确定性和状态保留需求。

逻辑重写后重算属性；先验证语义，再选物理实现。流规则需要考虑撤回、时间推进和无限状态，不能直接启用所有传统批 SQL 优化规则。

| 逻辑运算 | 流物理实现 | 批物理实现 |
| --- | --- | --- |
| Filter 与 Project | 传播变更的向量化计算 | 向量化计算与表达式融合 |
| 聚合 | 按 Key 增量维护状态 | 局部与全局 Hash/Sort Aggregate |
| Join | 双边状态、Interval 或 Temporal Join | Broadcast Hash、分区 Hash、Sort Merge |
| 窗口 | 时间属性、状态与 Timer | 计算窗口键后聚合 |
| Top N | 排名状态与结果撤回 | 局部 Top K 与归并 |
| Exchange | 流水连接与背压 | 阻塞 Shuffle，后续增加 Hybrid |
| 恢复 | Checkpoint 与重放 | 物化边界与 Stage 重算 |

### 6.4 流批结果等价

对相同的有限输入，在函数确定、快照相同、时区与类型规则相同、没有迟到丢弃或语义性 TTL 时，应满足：

```text
materialize(stream_query(input)) = batch_query(input)
```

比较时先物化 Upsert/Retract，结果按多重集比较。浮点数按明确误差规则比较，整数与 Decimal 精确比较。处理时间、外部可变查询和不同迟到策略不纳入无条件等价承诺。

## 7 SQL 前端与计算内核

### 7.1 以 Flink 方言为入口

```text
Flink SQL 文本
 → Lexer 与 Parser
 → Flink AST
 → 名称绑定 类型推导 函数解析
 → Lume 统一关系 IR
 → 规则优化 属性推导
 → 流或批物理计划
 → JobGraph 与执行部署
```

前端以固定 Flink 语法和测试为规范，实现 Rust 解析器。可复用词法与表达式解析基础设施，但不能以普通 PostgreSQL/MySQL 方言或替换字符串的方式冒充 Flink 方言。

Flink AST 位于文本适配边界；关系 IR 不依赖解析器 AST。错误需要标注语句范围，并区分语法错误、名称类型错误和能力未实现。完整方案见 [SQL 兼容设计](sql-compatibility.md)。

### 7.2 DataFusion 作为可替换的执行适配

Lume 自己持有 SQL 方言、类型规则、逻辑 IR、流语义和分布式计划。DataFusion 仅用于经过测试的表达式或有界批子图，不进入核心公共 API，不决定用户 SQL 能否被接受。

将 Lume Expr 映射为内核表达式时，需要适配 CAST、NULL、Decimal 和时间语义。不能正确适配的表达式采用自有实现，不能静默产生另一种 SQL 方言的结果。

有界批子图适配负责内存预算、取消、Spill、并行分区和错误传播。不能把 Barrier 混进只理解 RecordBatch 的接口；同一子图只有一个调度与内存管理责任方。原型不满足约束时，只复用计算内核。[DataFusion 扩展机制](https://datafusion.apache.org/library-user-guide/extending-operators.html)。

### 7.3 Rust API

Rust DataStream API 构建相同的关系或算子 IR。借鉴 Flink 2.0 DataStream V2 的职责划分，将用户函数接口与运行时内部解耦，不向用户暴露 Barrier 对齐和执行线程模型。

内置算子按计划部署。自定义 Rust 函数编译进匹配版本的 Worker，后续可引入 WASM；任意提交端闭包不能自动跨机器传输。Rust API 不兼容 Java 二进制接口。

## 8 Worker 与数据交换

### 8.1 数据与控制消息

```text
DataBatch     Arrow RecordBatch 与行操作向量
Watermark     事件时间进度
Barrier       Checkpoint 一致性边界
InputStatus   活跃或空闲
EndOfInput    当前输入永久结束
```

实际传输帧包含 Job、Edge、上游 Attempt、通道、序列号和协议版本。控制消息与数据遵循同通道顺序；Watermark、Barrier 和 EOF 前先 flush 或切开待发送数据批。

流处理持续运行，用最大行数或最大等待时间形成数据批，Checkpoint Epoch 不等于微批执行周期。Arrow 用于交换与向量化计算，频繁更新的 Keyed State 使用独立键值布局。[Arrow 列式格式](https://arrow.apache.org/docs/format/Columnar.html)。

### 8.2 内存与背压

Worker 统一管理网络缓冲、数据批、Hash 表、排序、状态缓存、连接器缓存、在途状态请求和快照开销。流通道采用字节额度和 credit 流控，队列有界；下游变慢时压力传播到 Source。

控制消息可保留发送额度，但不能越过前序数据。取消与故障控制不依赖被阻塞的数据通道。Spill 释放可重建计算结构，TTL 删除业务状态，二者不能互相代替。

### 8.3 Task 生命周期

算子生命周期覆盖 Open、ProcessBatch、Watermark、Barrier、EndInput、Snapshot、Restore、Close。批算子可以等待输入结束再输出；多输入算子分别跟踪各输入是否结束。

每个 Subtask 初期使用顺序状态更新模型。CPU 计算在受控线程池运行，阻塞存储调用进入专用池；每个 Task 记录 Attempt，拒绝旧 Attempt 发布结果。

## 9 状态 时间与一致性

### 9.1 状态标识与扩缩容

状态以稳定 Operator UID、State Name、Key Group、Namespace 和编码 Key 定位。Key Group 由稳定哈希和固定 max parallelism 确定，再映射到当前并行实例；扩缩容迁移 Key Group，不能直接更换取模除数。

状态编码、Schema 与 manifest 独立版本化。Savepoint 恢复前检查状态拓扑兼容性；SQL 改写造成的随机节点序号不能作为唯一恢复依据。

### 9.2 事件时间

算子 Watermark 为所有活跃输入通道进度的最小值，且不倒退。Idle 输入不阻塞水位，重新活跃后的旧事件按既定迟到策略处理。兼容功能的触发边界、迟到处理与窗口结果模式需与 Flink 对照测试；自有策略显式标记为扩展。

有界 Source 在枚举结束、Split 全部完成且前序数据送达后发 EOF。单个输入 EOF 不代表整个 Join 完成；已结束通道不再阻塞 Barrier 合并。流模式的最终 EOF 可触发剩余事件时间定时器，使用逻辑正无穷标记，避免最大时间戳算术溢出。

批窗口按事件时间计算窗口键，不依赖周期性 Watermark。Watermark 推进和 Checkpoint 一致性是两套独立协议。

### 9.3 Checkpoint 与提交

目标协议采用 aligned checkpoint，单作业一次只进行一个快照：

1. Coordinator 分配 ID，Source 固定读取切面并按通道顺序注入 Barrier。
2. Source 保存 offset、Split 分配、发现状态与缓冲恢复规则。
3. 多通道输入逐一对齐，阻塞已收到 Barrier 的通道，继续消费其他通道。
4. 固定算子状态、Timer、时间进度和必要的在途操作，转发 Barrier 后异步持久化固定版本。
5. Sink flush 与 prepare，返回可恢复的事务或发布句柄。
6. 收齐参与者后持久化完整 manifest 和提交决定，再通知 Sink commit。
7. 提交与确认可幂等重试，失败恢复沿用持久化决定。

当前两阶段实现由唯一 Compute writer 分配恢复链内编号，Source 暂停并排空单 Forward 通道后提交一致切面。它尚无上述多输入汇集或 Coordinator 全局 epoch 分配，具体实现与边界见 [两阶段 Checkpoint](aligned-checkpoints.md)。

提交决定已保存而 ACK 丢失时不能任意 abort。没有决定的尝试按连接器契约回滚或清理。恢复先协调未决提交，再按快照恢复 Source、状态和时间。

内部状态一致性不自动保证外部 Exactly Once；必须同时具备可重放输入、正确快照与可恢复提交的 Sink。Print 可重复，主键 Upsert 通常只保证最终关系幂等，多独立 Sink 不自动获得跨系统原子可见性。

### 9.4 异步状态与存算分离

从 Flink 2.0 的异步状态模型借鉴“同 Key 有序、跨 Key 并行”的思路。每个 Key 维护执行上下文，限制在途请求数和总字节；Watermark、Barrier 与 EOF 必须等待其前序状态操作达到安全切面。

先在快照前排空请求，再评估记录在途操作的优化。异步函数可能有外部副作用，需要额外的幂等或事务契约，不能仅凭 async 自动保证重放正确。

状态后端分阶段支持内存、本地磁盘与远程持久状态。远程后端需要一致性版本、缓存、增量快照、文件引用计数和恢复协议；将本地文件拷贝到对象存储不等同于实现 ForSt 式存算分离。活跃状态存储与 Checkpoint 存储分别建模。

## 10 流作业如何运行

```text
提交 SQL → 固定配置与 Catalog → 流物理计划
 → 为流水 Region 预留资源 → 部署 Worker Task 与通道
 → 下游就绪后启动 Source → 增量处理与周期性快照
 → 长期运行，或受控停止后提交终态
```

流水相连 Task 需要足够资源同时工作。调度器不能让上游用完资源，再无限等待无法启动的下游。

Cancel 尽快终止；Stop with Savepoint 在一致性切面停止；Drain 显式推进结束语义，可能关闭尚未完成的窗口。三者在 CLI 和 UI 分别呈现。所有有界输入结束时，流作业完成最终快照与 Sink 提交后才算成功。

拟定本地入口：

```bash
lume start --local --web-address 127.0.0.1:8081
lume sql --endpoint http://127.0.0.1:8081 --file examples/orders-stream.sql
lume explain --file examples/orders-stream.sql
```

SQL 文件通过 `SET 'execution.runtime-mode' = 'streaming'` 选择执行方式。Console 可提交同一 SQL，并跳转到作业详情。

## 11 批作业如何运行

```text
提交 SQL → 固定文件版本或读取 offset → 批物理计划
 → 阻塞 Exchange 划分 Stage → 调度就绪 Stage
 → 扫描与局部计算 → 封存 Shuffle → 下游全局计算
 → 最终 prepare 与 commit → 成功退出并回收资源
```

同 Stage 内可以流水执行，Stage 之间通过物化解耦。内存不足时聚合与 Join 分区溢写，排序做外部归并。首期采用明确的阻塞边界，后续增加 Hybrid Shuffle、运行时过滤、自适应广播与倾斜处理。

当前已有 [批外部排序](batch-sort.md)、[批 SELECT DISTINCT 外存去重](batch-distinct.md) 与 [阻塞批 Stage](batch-stages.md)。单输入布局已有 [Hash 分区集合](hash-partition-sets.md) 和 [分区 Compute/统一 Finalize](automatic-batch.md)；关系树已有独立 Input/Kernel/Join 的资源受限并发调度、封存结果复用和恢复。单槽复用、固定输入重算与最终提交协调仍适用。任意 SQL DAG、广播成本优化、并行全局归并与自适应调度仍是后续目标。

Shuffle 分区包含生产 Stage、Partition、Attempt、Schema 版本、校验与封存 manifest；下游仅消费 Coordinator 接受的成功 Attempt。丢失本地 Shuffle 时按血缘重算生产者，不消费半写文件。

批默认不做周期性流 Checkpoint，依靠稳定输入和物化边界重算。最终结果仍需 prepare、持久化 commit 决定和幂等发布，不能因没有周期性 Barrier 而省略结果提交。

```bash
lume sql --endpoint http://127.0.0.1:8081 --file examples/orders-batch.sql
```

脚本使用 `SET 'execution.runtime-mode' = 'batch'`。输出文件采用支持原子发布的存储操作或表格式事务；对象存储上的临时文件加自有 manifest，只有遵循该 manifest 的消费者才获得相应可见性保证，不能自动当成普通 Flink filesystem Sink 的完全兼容实现。

## 12 历史到实时与声明式刷新

流批一体分三个交付层次：同一 SQL 分别处理历史与实时数据；有界维表与无界流混合；一致性快照与增量日志连续计算。

首期连续计算使用同一套流状态算子，从历史 Source 阶段切到增量阶段。Source 固定快照与日志位点、处理重叠并保证日志保留，不能简单 UNION 快照与 CDC。阶段结束不是整个输入结束，不能发永久最大 Watermark。

后续支持批状态引导：批算子导出稳定 Operator UID、Key Group、完整累加器、Timer、时间进度和日志切点，持久化切换决定后恢复流任务。AVG 的最终值不足以恢复 sum/count，Join 也需要关联行，因此仅对具备状态导出契约的算子开放。

Materialized Table 服务负责定义、Freshness、全量或连续刷新、调度与生命周期，复用现有作业用例。该能力参考 Flink 2.0，但不等同于任意现有流任务能够无状态转换地切换执行模式。首期可以识别语法，执行能力按矩阵逐步开放。

## 13 工程模块与技术选择

```text
lume/
  crates/
    core/
      lume-types/              SQL 类型 ID 时间与错误值
      lume-expression/         领域表达式与函数签名
      lume-plan/               关系 IR 属性 物理计划
      lume-job/                作业与执行状态机 调度策略
      lume-consistency/        快照与提交状态机
    application/
      lume-ports/              存储 部署 时间 连接器能力等端口
      lume-compiler/           绑定 优化 物理规划用例
      lume-services/           提交 会话 生命周期 恢复与查询用例
    adapters/
      lume-sql-flink/          Flink SQL 文本与 AST 适配
      lume-compute-arrow/      向量化表达式 流批算子
      lume-compute-datafusion/ 可选的表达式或有界批子图适配
      lume-runtime-tokio/      Task 驱动 线程池 网络与时间驱动
      lume-exchange/           Credit 通道 IPC 阻塞 Shuffle
      lume-state-memory/       内存状态与快照
      lume-state-disk/         磁盘状态与恢复
      lume-storage/            元数据 快照 对象存储
      lume-connectors/         文件 Kafka 格式与能力注册
      lume-native-api/         HTTP DTO 认证入口与原生 API
      lume-control-rpc/        Coordinator 与 Worker Wire 协议
      lume-observability/      指标 事件 日志归档
    binaries/
      lume-coordinator/        控制面组装入口
      lume-worker/             数据面组装入口
      lume-cli/                本地模式与客户端入口
  web/lume-console/            原生 Web 管理界面
  contracts/                   HTTP Schema 与版本化 WirePlan
  compatibility/               SQL 能力表与参考测试
  tests/                       端到端 故障 架构规则
  docs/
```

该目录是目标职责划分；可以先以更少 crate 实现同样的逻辑边界，避免首期创建大量空模块。依赖图必须保持单向，协议 crate 只被适配器和组装入口引用。

技术模块内部也有固定方向：Task 驱动调用计算实现与 Exchange，计算实现不引用 Task 驱动，Exchange 不引用 HTTP 服务或调度进程。状态实现通过端口接入，不反向引用算子，以防适配器之间形成新的依赖环。

建议采用 Tokio、Arrow/Parquet、HTTP 服务库、受控 RPC 和结构化指标日志。具体库版本在原型验证后锁定。默认要求引擎主体为 Rust；可选 RocksDB、librdkafka 等原生依赖单独列明，不把“Rust 引擎”误写为“整个依赖树纯 Rust”。

## 14 必须满足的不变量

1. 同一通道控制消息不能越过前序数据，状态操作不能跨越已完成的快照切面。
2. Source 恢复沿用原快照和 offset 边界，重试不得重新选择 latest。
3. 只有完整快照可以恢复，只有封存的成功 Attempt 可以发布 Shuffle。
4. Sink commit 先有持久化决定，恢复重试不能改变决定。
5. Coordinator 领导权使用 fencing，旧领导者与旧 Attempt 不能提交结果。
6. 状态 TTL、迟到处理和不确定函数的语义变化必须显式可见。
7. 核心模型不依赖框架 DTO，UI 和 CLI 不能绕过应用用例。
8. 未实现的 SQL 能力必须明确报错，不能修改语义后继续执行。

## 15 交付与验收

先交付单机流批 SQL 与基础 Console，再建设可恢复流执行、分布式流、超内存分布式批、自适应执行和完整生态。UI 从首个可运行版本参与验收，不能留到引擎完成后才补做。

首个版本必须演示：同一份有界事件，以流和批模式执行同一窗口 SQL，最终结果一致；Console 能提交、查看 DAG 与状态并取消作业。完整阶段、SQL 能力清单和故障测试见 [实施路线](implementation-plan.md)。

设计阶段不作性能或工期承诺。后续以语义对照、端口契约、架构依赖、故障注入与实测资源成本决定是否进入下一阶段。

有界批根 DISTINCT 已接入完整行 Exchange、独立去重任务、Gather 与唯一 Finalize；版本、全局语义、恢复与限定验收见 [分区并行 DISTINCT](parallel-distinct.md)。

[根据部署布局生成 EXPLAIN](physical-explain.md) 已完成限定实现：运行时只读规划、逻辑/物理图、端口与 Schema、CLI/Console 和不可变解释回执；不读取输入或预留任务，仍需继续补齐完整计划属性与 SQL 覆盖。

当前非最新 Savepoint/Stop 的显式释放已提供应用维护端口、本地/活跃 Worker 协调、持久幂等回执以及 CLI/Console。原生 `POST /api/v1/checkpoints/dispose` 完成后返回回执，未修改 Flink SQL 或引入 Flink REST 兼容；最新决定与整链退役边界见 [手动保存点释放](savepoint-disposal.md)。

[关系窗口批 Stage](batch-relational-time.md) 已通过独立 Worker23/profile7 接入已有关系调度、固定输入重算和 Final 协调；Plan7/CPF11 的窗口语义复用原实现，私有产物与作业日志另行版本化。

[增量流式 INNER/CROSS JOIN](stream-join.md) 已增加框架无关的 JoinFlow、分页 Keyed State、完整派生批切面、Plan8/CPF12 与 Worker24 准入，复用 v21 原始 Source 通道。根聚合与多个 Join 算子仍处于同一个 Compute，不计为多状态任务提交。
