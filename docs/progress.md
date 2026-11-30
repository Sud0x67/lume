# Lume 实现进度与本地验收

更新于 2026 年 11 月 5 日。总体目标仍为按设计实现并完成本地验收。单机 SQL 与本地单任务恢复已形成可运行闭环；P0 至 P7 的完整目标仍未完成。

## 2026-11-05 本地完整验证交接

本轮在交接工作区上按 [本地完整验证](verification.md) 的分层矩阵重跑并修复了可复现验证链路：
`scripts/verify_all.py` 用一次运行覆盖静态检查（`fmt`、`clippy -D warnings`、448 个 `#[test]` 中 447 项通过/1 项显式忽略、架构断言、Console 构建）、72 个标准本地验收套件、26 组真实隔离 Docker Kafka 矩阵、18 个固定 Flink 2.0.0 差分套件和默认 Playwright 套件。2026-11-05 07:30 该运行完成：51 条套件记录全部通过、0 失败（standard 72/72、Kafka 26/26、Flink 18/18），逐套件结果与失败清单写入 `test-results/verify-all.jsonl` / `test-results/verify-all-summary.json`，交付标签为 `v0.1.0-verified`。

同时修复了两处由 keyed 保留清理引入的真实缺陷：一是恢复流程提前请求 Stop/Savepoint 时，保留清理会把尚未被决定引用的新 epoch 状态产物当成孤儿删除；二是清理删除合法的空输出根与私有 staging 目录，使零输入作业的 Stop 在校验时找不到输出根。两处均补了回归测试，并分别用 `durable_keyed_acceptance.py`（4/4）与 `keyed_kafka_acceptance.py`（5/5）复现、验证。此外修正了一批与当前规划器不一致的历史验收脚本（见验证文档），并建立了实施计划第 7 节要求的
[本地性能基线](performance.md)（release 构建；批量/流式吞吐与空载控制面延迟，证据快照见
`docs/evidence/2026-11-06-perf-baseline.json`）。

本节不改变既有结论：SQL 仍是唯一的 Flink 兼容面，完整 P0–P7 仍未完成，下列逐轮记录保持原证据与边界。

最新 [分区决定维护](keyed-disposal.md) 已为 keyed 布局补齐周期保留与手动释放：周期决定按保留窗口退役并先写严格墓碑，非最新 Savepoint/Stop 决定经维护锁下的意图/回执协议幂等释放，`Lineage::acquire` 以墓碑区分维护间隙与损坏，离线路径要求上一个 keyed writer 已退出。Rust 专项与真实四 Worker/持久 Coordinator 进程验收通过（周期退役、存活 writer 手动释放/重放/冲突/拒绝、Coordinator 强杀后同 Job 跨间隙恢复、停止后离线 CLI 释放与终态物理输出核对），证据见 `test-results/keyed-disposal-summary.json`。整链退役、无归属 pending 清理与维护日志长期归档继续推进；完整 P0–P7 仍未完成。

最新 [分区 SQL Kafka Source](keyed-kafka.md) 已通过 raw33 接入真实 Kafka 分区向量与全局决定 v2 的宿主回执，保留文件/datagen 的 raw21/v1 编码。441 项 Rust、5 组真实 Broker 执行/恢复、7 组快照回执检查、历史 Worker32 文件正例/Kafka 准入负例，以及 Console 位点展示/原址重启/P3→P5 恢复均通过。19 个已释放决定、357 份状态产物和固定 Flink 2.0.0 的38次流/批切面对照由 `test-results/keyed-kafka-summary.json` 汇总，构建 SHA-256 为 `a28e593df52a58c911c8b507ab341cce1cd592aab30fb4bbae0ffa8f311b4c66`。该布局仍限无时间 Plan9、单叶子 Source 读取全部 Kafka 分区和共享本地存储；窗口、外部变更 Sink、并行 Kafka Split、跨机器状态/HA、长期回收与完整 SQL/P0–P7 继续实现。

最新 [分区 SQL 持久管理](durable-keyed.md) 已通过附加 `--durable-jobs` 接通作业8/SQL7、同 Job 的 Coordinator 启动恢复、持久 SQL/控制键、实际并行度和有限重启预算。437 项 Rust、4 组主进程链路、5 个真实 fsync 故障点、历史 Worker32 互操作及 Console 原址重启/扩缩容均通过。18 个已提交决定、292 份状态产物和固定 Flink 2.0.0 的 36 次流/批切面对照由 `test-results/durable-keyed-summary.json` 绑定；本轮二进制 SHA-256 为 `46e4c015b82d39a982ff7dcfa4fb4fe55bf9180788df13e5716eca49e97932d2`。

此前 Worker32 显式恢复及各组件的验收构建保持独立，不覆盖其历史结果。上述持久管理轮次尚未包含 Kafka；后续分区切面验收见本文开头。时间/窗口、外部变更 Sink、跨机器状态/HA、长期回收及完整 SQL/P0–P7 继续推进。

最新 [Worker32 分区状态 SQL](keyed-worker.md) 已将公开 SQL 接入独立 Source、Stage 宿主和 Owner 任务，使用原始21/RowOp28/Hash31及独立全局决定。已验证内存 P3、磁盘 P5、保存并停止、P3→P5/P5→P3 显式恢复、实际 Worker/Coordinator 强杀恢复、零输入 Stop、先于输入打开的整池准入，以及 Console/移动端恢复。最终构建、固定 Flink 对照及回归证据由 `test-results/keyed-worker-summary.json` 绑定；完整目标继续推进。

本布局明确尚未接入持久 Job/SQL/控制注册表、同 Job Coordinator 启动恢复、自动重启、Kafka 分区切面、通用时间/窗口和跨机器状态。下文各轮“公开 SQL 待接入”属于独立组件验收时的历史边界，不覆盖本轮 Worker32 交付，也不能将其组件检查算作公开执行证据。

Worker32 本地记录：431 项 Rust 回归通过；5 组真实执行与故障、4 组零输入与准入、1 组 Console 交互通过。主执行链核对 12 个全局决定和 248 份状态产物，并完成固定 Flink 2.0.0 的 24 次流/批切面对照；新构建 SHA-256 为 `b9bee7c774888e7ad39b8e1e5db6fa14cd078ac5e86e1aaf5b6f411d67d9a21a`。原 Worker30 预览与历史验收二进制保留；新 CLI 的该布局通过 `--keyed-stages` 显式开启。

## 已有实现

- [跨 Worker 多 Source](multi-source-network.md) 已开放 v21：所有 Source Ready/初始零切面、全局 Checkpoint ID、CPF9 多输入对齐、日志 v3、独立任务 PID 与整图显式/持久恢复。16 组真实进程场景与 161 项固定 Flink SQL 对照已通过；流 Join、状态分支、多 Compute 与完整 P0–P7 仍未完成。

- 本地有界关系输入与批 Join 已完成限定范围验收：类型化输入树、派生查询、INNER/LEFT/RIGHT/FULL/CROSS、磁盘 Hash 分区/倾斜回退、CPF6 最终提交恢复和 Console 双输入图；独立 Worker 完整单任务布局也已开放；树形跨 Worker 批 DAG 也已开放，流式 Join 仍未开放，见 [批 Join](relational-batch.md) 与 [Worker 关系执行](worker-relational.md)。

- Cargo workspace 包含 framework-free 的 lume-core、仅依赖核心的 lume-application，以及 SQL、Arrow 执行、CLI 与 HTTP 适配。
- 作业生命周期、提交幂等、取消、脚本部分失败与查询视图由应用服务持有；后台执行与时钟通过端口注入，HTTP 不直接调度算子。
- 自有 Lexer 与 Pratt 表达式解析；支持当前测试范围的 SET、RESET、CREATE/DROP TABLE、SHOW、DESCRIBE、SELECT、INSERT、EXPLAIN 和 Statement Set 结构识别。
- 类型绑定、聚合校验、有界性检查、流/批物理计划、Sink 变更模式检查、未知设置拒绝。
- NULL 三值逻辑、整数与 Decimal 计算、投影过滤、COUNT/SUM/AVG/MIN/MAX、TUMBLE/HOP/CUMULATE、ORDER BY、有限结果和基本 DISTINCT；累计窗口的时间类型和语法边界见 [CUMULATE](cumulate.md)。
- VALUES、CASE 与 COALESCE 按全部候选值推导公共类型并加入显式转换；NULLIF 保留首参数类型。小数字面量保留书写精度，整数按值区分 INT/BIGINT。
- 表达式绑定/校验独立于规划服务；嵌套函数、条件、比较、转换和参数数量在提交前校验。支持简单 CASE、Unicode SUBSTRING 及 FROM/FOR 语法。
- Decimal 算术使用有界精确中间值和声明的 scale，修正除法精度、宽乘法中间溢出与取余类型。
- CASE、IN 和 BETWEEN 内递归识别聚合，参与分组与嵌套聚合校验，并由聚合运行时正确替换累加结果。
- 流式增量聚合与 UpdateBefore/UpdateAfter、窗口关闭与有限流 EOF、批侧最终聚合。
- Arrow 数据批，JSON Lines、CSV 与 Parquet 文件输入，以及确定性 datagen 测试 Source。
- Kafka JSON Source、初始 offset 与固定批边界、动态分区发现、事务隔离、分区 Watermark 和可恢复文件输出。
- Kafka JSON Sink 支持默认 at-least-once，以及本地持久日志、Kafka 事务提交标记和恢复链 Identity 支撑的 exactly-once；运行中复用事务生产者，恢复时隔离旧实例并协调不确定提交。
- 版本化本地快照保存完整执行计划、配置、Source 边界、聚合累加器与去重集合、Watermark、结果视图和输出提交句柄。
- 周期性 Checkpoint、手动 Savepoint、保存并停止，以及通过 CLI、API 或 Console 显式恢复。
- 文件 Sink 先 prepare，再持久化提交决定，最后幂等发布；恢复先协调未决提交，再打开 Source。最终提交也使用该协议。
- 快照与 Source 文件使用 SHA-256 校验，恢复链使用 OS 文件锁限制并发写入；恢复采用原始文件清单，不重新选择输入。
- 在线磁盘状态通过应用端口接入；分组、DISTINCT、窗口定时器分别在线存储，按缓存、条目和分页预算访问，不要求完整状态驻留内存。
- 快照 v4 保存外部状态文件及后端配置，按页复制与恢复；v1–v3 经显式迁移读取，保留完整 Decimal 精度和旧 File/Kafka 提交决定。
- 周期 Checkpoint 默认保留 3 个，手动点固定保留；新提交确认后按引用回收旧状态和 Kafka 日志，恢复前清理默认目录孤立缓存，旧作业视图同步更新。
- 快照尝试区分准备、已决定、完成、准备失败与需要恢复协调，Console 展示耗时、错误和回收维护状态。
- Savepoint/Checkpoint/Stop/Cancel/Restore 使用独立异步 Operation；原子幂等准入、具体快照关联、完成/竞态/恢复需求、CLI 等待与查询均有实现。
- Console 控制票据在发送前保存，丢失响应及刷新后仍沿用原 key，按单调版本查询状态；服务实例改变后阻止旧请求重放。
- Console 提供工作台、执行图、结果、作业、节点、Catalog、恢复点、恢复入口与窄屏布局。
- 独立 Coordinator/Worker 进程与原生 RPC v1：多个 Worker 承载不同的完整单任务计划；支持真实部署反馈、幂等准入、字节/槽预留、命令与事件重投、提交回调 ACK、5 秒租约与节点健康缓存。
- Console 从原生 API 显示真实 Worker PID、实例、任务槽、预留、上报时间与作业 Attempt；相对路径按 Coordinator 工作目录固定。
- `--pipeline` 使用核心 ExecutionGraph 将同一作业分为跨 Worker 的 Source/Compute；Arrow IPC 直接传输，2 MiB 字节额度、累计 ACK、不可变重投、批内 Watermark 边界与 EOF 有序。
- 默认 v3 两阶段布局已有顺序 Barrier、一致 Source/Compute 切面、周期 Checkpoint、Savepoint、保存并停止和显式恢复。Source Ready 在旧提交协调及输入校验之后、状态恢复与新输入消费之间完成握手；旧 v2 仍保留仅终态协议。
- 手动快照的请求标识贯穿应用、Source Barrier 与 Compute Preparing 事件；已投递的请求也不会被在途周期快照完成。无效 ACK/回调不会部分准入命令，完成旧快照不会清除已排队的新请求。
- 两阶段布局包含最终提交决定、部分部署回收、独立取消与租约释放。Console 显示实际跨 Worker 图、任务角色、额度、背压和一致切面恢复能力；多输入对齐另通过 v21 开放；完整计划/v3 的持久 Coordinator 管理由可选 `--durable-jobs` 提供。
- 应用层可选开启有次数限制的流作业 I/O 故障自动重启，完整计划与 v3 两阶段图均使用同一用例。同 Job、新 Attempt、磁盘最新决定、原地址 Worker 替换、取消/停止意图、旧操作结果和 Console 重启记录均有实现；可选持久模式已有跨 Coordinator 恢复，默认模式仍显式恢复。
- 批 ORDER BY 已有预算缓冲、有序 Spill 段、四路/分层归并、全局 LIMIT、按字节截断预览、取消与损坏检查；默认临时段在退出和取得写锁后的启动维护中清理。适用于当前各布局中的单个 Compute；排序段与可重用的封存 Shuffle 分区独立。
- 新增可选 v4 Worker resources 诊断，独立于冻结的执行/控制与 Checkpoint 编码。Console 显示真实排序缓冲估算、Spill 和归并；读诊断检查所有者并且不续租。
- 新增可选 --batch-stages：单 Forward 阻塞分区、固定原输入边界、封存 Attempt、两阶段顺序调度与单槽复用；有界 Compute 重试、健康分区复用、损坏分区重算和 Final 协调。原生 v5 部署/诊断、Stage 进度与失败 UI 已实现，详见 [阻塞批 Stage](batch-stages.md)。
- 阻塞批图已有持久准入、部署前意图、接受分区/重试预算、取消、终态结果，以及 Coordinator 重启后同 Job 自动恢复；v6 retirement 与写锁后的租约检查防止旧 Task 迟到提交，详见 [持久批图](batch-coordinator-recovery.md)。
- 新增可选 `--durable-jobs`：完整计划/v3 的首次读取前 Source 固定、初始零切面、持久准入/部署意图、同 Job 启动恢复、共享重试预算、Stop/Cancel 与结果历史；v7 只协调选项不打开 Source，见 [作业持久恢复](coordinator-recovery.md)。
- `--durable-jobs` 另保存控制 Operation、每个 key 的原实例与快照关联，Stop/Cancel/Restore 原子准入；启动恢复可查询原记录，无法证明的手动快照结束为 recovery_required 且不自动重发，见 [持久控制](durable-controls.md)。该模式的 SQL 会话与脚本请求也已持久化，见 [SQL 持久恢复](sql-journal.md)。
- `--durable-jobs` 已有 SQL 会话/Catalog/配置、脚本回执/key 与冻结作业准入的两阶段发布；支持原会话重建、提交前缀部分失败、CLI 与 Console 原身份核对和未确认票据，见 [SQL 持久恢复](sql-journal.md)。
- 终态恢复会在原提交协调成功后重建恢复点视图，补回未上报的 Final；同一路径幂等更新，不产生新恢复点或重复记录。
- 批布局现已支持 SQL `parallelism.default` 2..32 与自动分区键推导，核心 DAG 校验端口、Schema、环与完成切面，并驱动任务选择及 UI 连线。新增 Worker v10、批日志 v4、终态 Checkpoint v5，保留旧版本约束，见 [SQL 批并行与 DAG](automatic-batch.md)。
- Hash 批集合已有稳定路由、2..32 个成员与默认单 Compute；新增 v9 多分区 Compute、受资源限制的分波并行和唯一 Finalize，批图 v3 显式迁移旧 v1/v2。支持健康结果复用、单结果补算、固定输入重建、原策略恢复及真实 UI，见 [多分区批计算](parallel-batch.md)。
- 批 SELECT DISTINCT 已支持有界分段排序、完整行相邻去重、去重后 LIMIT 和单前序行预算；四种布局共用该算子。原生 API 与文件 JSON 不再把非有限 DOUBLE 写成 NULL，详见 [批外存去重](batch-distinct.md)。

- 计算列已完成物理引用与类型绑定、逻辑 Source 行、按需要执行/裁剪、虚拟 Sink 字段、派生时间与冻结恢复；五种布局、能力缺失/混合集群与真实 Kafka 分区水位均已验收，详见 [计算列](computed-columns.md)。

这些能力仅适用于当前实现子集。完整 Flink 2.0 语法覆盖、完整 Flink 差分与全部连接器尚未完成。datagen 不承诺与 Flink 的随机数据分布一致。

有界批根 DISTINCT 已支持完整行分区、2..32 个独立外存去重任务和唯一 Finalize；v17/profile6/产物6/日志10 保持 Plan2/3/4 与 CPF6/7/8 不变，见 [分区并行 DISTINCT](parallel-distinct.md)。

## 当前验收证据

| 验收 | 证据范围 |
| --- | --- |
| Rust 语义测试 | Decimal、NULL、VALUES 公共类型、聚合表达式遍历与负例、更新结果物化、流批窗口、空聚合、取消、预算、Parquet 读回、重叠窗口 |
| Flink 2.0 表达式对照 | 65 例 × 流批两模式；129 项匹配，1 项空流聚合 EOF 差异明确验证；逻辑类型和 RowKind 物化结果，覆盖正例与提交前负例 |
| Rust 解析测试 | 注释、引号、分号、错误位置、Watermark、Statement Set |
| 应用服务测试 | 取消前不执行用户代码、幂等提交、脚本部分失败、结果与元数据视图分离 |
| 领域状态机测试 | 多参与者准备、禁止提前完成与提交后 abort、终态迁移 |
| 本地恢复测试 | COUNT/SUM/AVG/DISTINCT 状态恢复、固定 Source、校验损坏、活跃恢复链互斥、提交决定与 ACK 故障、Source 丢失前补完已决定提交 |
| 架构检查 | 核心无框架依赖、应用依赖向内、Cargo 与引擎内部模块依赖无环，HTTP 不持有调度与作业 Registry |
| HTTP 验收 | 真实服务、流批结果、幂等、EXPLAIN、无界取消、JSON 404、静态 UI |
| 真实进程恢复 | SIGKILL 后新进程从磁盘继续；改变工作目录仍写入原输出；60 条事件对应 18 个唯一窗口行；终态 API 与离线 CLI 重放不新增文件 |
| Kafka broker 验收 | Source 边界与恢复；Sink 三个阶段 SIGKILL 后各 40 条唯一提交记录；终态幂等、损坏日志、已提交日志缺失、保留策略及标记主题重建；完整流批 SQL 脚本 |
| 磁盘状态验收 | 4 MiB 配置下 4 万分组和单键 10 万 DISTINCT；分页、负时间戳、AVG 与窗口恢复；真实 SIGKILL、损坏缓存与快照、3 万唯一 Parquet 窗口行、终态幂等 |
| 保留与回收验收 | 手动点与共享文件保护、损坏 manifest 保守处理、120 条唯一物理事件、SIGKILL 后恢复、旧视图同步、真实准备 I/O 故障与 UI |
| 原生控制验收 | 16 个并发 Savepoint 重试、12 个恢复重试、提交前后状态、取消竞态、恢复 readiness、key 冲突、CLI 等待、真实重启与浏览器响应丢失/刷新 |
| 独立进程部署验收 | 两个 Worker PID 执行流作业、真实丢弃部署/事件/命令响应、准入冲突与资源拒绝、远程流批/快照/恢复、提交回调失败后 40 条唯一发布、Worker/Coordinator SIGKILL、2 MiB 慢消费者队列与 UI |
| 作业内流水验收 | 同一 SQL 的双 Worker PID、实际 Arrow 响应丢失、大批拆帧/批内乱序、2048 条宽 Unicode 数据的额度背压与文件 Final 重放、畸形 IPC、非法 ACK、取消/部分部署回收、真实进程故障与 UI |
| 两阶段一致切面验收 | 真实暂停周期与手动 Barrier、已投递请求关联、Ready/ACK 响应丢失、12 次 Savepoint 与 10 次 Restore 并发重试、磁盘 DISTINCT/SUM、Stop/readiness、2048 条唯一物理输出、真实 Coordinator/Source Worker SIGKILL、UI |
| 双 Worker Kafka 恢复 | 真实 broker 的 offset、发现、Watermark、事务隔离与事务 Sink；本地内核生成三个 SIGKILL 切点，两阶段图恢复并验证每次 40 条唯一提交及终态重放 |
| 流作业自动重启 | 真实 Source/Compute SIGKILL、备用 Worker、原地址新实例、连续两次恢复及第三次耗尽预算、完整计划恢复、等待中取消、无快照拒绝重新选源；真实未上报提交决定、writer 锁与最新 manifest 损坏 |
| Kafka 自动重启 | 真实 Compute Worker SIGKILL；同一个 latest-start Job 读取故障期间新消息，事务 Sink 输出精确 40 条唯一 read_committed 记录，无手动 Restore |
| 批外部排序 | 30000 条、约 18 MB CSV 在 4 MiB 配置下完成三种布局的真实 Spill/有序物理输出；LIMIT、预览、段/归并前和提交前后 SIGKILL、缺失/损坏段、写锁清理与资源诊断租约 |
| Flink 排序对照 | 12 个固定 2.0.0 批案例按有序数组比较，11 项匹配、1 项 signed-zero 常量 CAST 表示差异明确验证；默认/显式 NULL、Unicode、多键、宽 Decimal、表达式、时间与 LIMIT |
| 阻塞批 Stage | 8192 条宽记录、4 MiB Task、16 MiB 单槽 Worker；顺序资源复用、磁盘聚合、丢响应、分区丢失/损坏/消费中损坏、Source 消失、真实 Compute/最终提交 SIGKILL、预算耗尽和取消，共 11 组 |
| 阻塞批 Kafka | 真实两分区 latest 边界后新增消息；删除分区后固定边界重算；Final 决定/提交后实际 Compute Worker SIGKILL，重放后精确 20 条唯一 read_committed 输出 |
| 批外存去重 | 24576 条输入、8192 条唯一宽行的原始数据与唯一结果均超过 4 MiB Task 设置；四种布局、唯一行 LIMIT、真实 Compute SIGKILL 后复用封存输入、分段/归并/Final 故障、损坏/缺失段、取消和非有限 JSON 读回，共 12 组 |
| Flink DISTINCT 对照 | 38 个模式/案例项匹配，批按有序行、流按物化多重集比较；流普通排序执行限制单独处理，不将有限流原生排序扩展计为 Flink 流计划兼容 |
| 计算列验收 | 五种布局九组流批文件作业；源端派生、物理 Sink、时间窗口、Final；实际 SIGKILL 后从物理偏移 1024/1600 的 v4 决定恢复为 160 个唯一窗口，混合集群只部署到具备能力的 Worker，共 11 组 |
| Flink 计算列对照 | 38 项模式/案例的值、类型与失败结果匹配；物理列前向引用、计算列互相引用的拒绝、派生窗口、可裁剪 CAST 与 Watermark 流式失败 |
| Kafka 计算列 | 双 Worker 的慢分区时间门控、派生水位与 Decimal 状态 Stop/Restore；事务 Sink 只写物理字段，保留输入中的有意重复记录，17 项原有加扩展检查 |
| 批图 Coordinator 恢复 | 9 组真实进程故障；原 Job/时间与预算、健康分区复用、固定边界重建、零预算 Final、取消竞态、Worker 替换、连续崩溃耗尽预算、重复实例与损坏日志拒绝、终态历史及真实浏览器 |
| 完整计划/v3 持久管理 | 18 组真实 Coordinator 故障；初始零切面、未上报决定、磁盘计算列窗口、零预算 Final、Stop/Cancel、原预算耗尽、Stop 恢复基础的新 Job 继续、终态历史与真实浏览器 |
| Kafka Coordinator 恢复 | 真实 broker 新增 4 组；两种布局的初始/未确认提交决定 SIGKILL，原 latest 每分区 offset 10 不重选、停机期间消息保留、各 40 条唯一 read_committed 事务输出；原 15 项加扩展共 19 项 |
| 控制 Operation 持久恢复 | 18 组完整计划/v3 真实 Coordinator SIGKILL；周期/手动关联、Stop 基线、Cancel 别名、Restore readiness、历史修订与缺失原 manifest 时 CLI 重放；实际浏览器丢响应、重启/刷新、原 key 核对及未准入旧请求拒绝 |
| SQL 注册表恢复 | 12 组完整计划/v3 真实进程检查；同步提交日志/首个 Job 日志后 SIGKILL 且未部署、16 次并发重试、更换工作目录、DDL/配置/计算列、部分失败脚本、原 CLI key、丢响应、丢失已发布 Job 与损坏校验拒绝；浏览器真实重启与部分失败回执核对 |
| Hash 分区集合 | 9 组真实 Worker/CLI 检查；8192 条宽记录、4 MiB Task、四路封存、精确分组/Decimal、丢失/损坏/原 Source 缺失、实际 Coordinator/Worker Final SIGKILL、取消、旧能力拒绝与可执行文档；实际浏览器明确一个 Compute |
| Kafka Hash 集合 | 新增 3 组真实四路集合故障，与原 15 项及 Forward 3 项共 21 项；两个原始输入分区 0..10 重算不扩边界，Final 故障及重放后精确 20 条唯一 read_committed 输出 |
| 多分区批计算 | 65536 行、四分区、4 MiB Task；真实双 Worker 同时活跃、单槽分波、Coordinator/Worker 强杀、丢失完成回执、单结果损坏仅补算该分区、Source 集合重建、Final 恢复、取消和能力拒绝，共 10 组；另有真实 CLI 文档示例与实际 PID/Attempt 浏览器 |
| Kafka 多分区批计算 | 新增 3 项，原有/Forward/Hash/多 Compute 共 24 项；原两分区边界固定，Final 决定/提交后 Worker SIGKILL，在零重试预算下协调提交，重放后精确 20 条唯一 read_committed 记录 |
| SQL 自动批并行与 DAG | 22 项真实服务检查；SQL 设置 4 分区、自动键与 Schema 边、受槽限制的并发、原配置/预算恢复、完整/表达式/计算列分组、全局聚合和 DISTINCT/LIMIT、仅 Final 重放、CLI、能力/布局/范围拒绝；核心双输入非连续 ID 图仅验证依赖规则，不计为 JOIN 执行 |
| Kafka SQL 自动批并行 | 新增 3 项，与原有/Forward/Hash/手工并行共 27 项；v10 部署、v4 日志、v5 Final，保持原两分区边界，Worker 决定/提交后强杀且零预算协调，恰好 20 条唯一提交记录 |
| 浏览器验收 | 提交与计划、结果与详情、运行中取消、390px 诊断、保存并停止后恢复、按路径恢复 |

目前共 294 项 Rust 测试、50 项浏览器用例。常规浏览器运行 12 项，另外 38 项需要 Kafka、独立 Worker、故障切点或其他专用环境，由各自验收脚本运行；本轮另运行输入门控、v2/v3 流水与 Kafka 专项浏览器。各专项的证据范围和最近运行时间分别登记，不把注册数量视为全量本轮通过数。脚本见 README，最新流式 UNION ALL 验收见下文。

本轮已通过上述验收、格式/Clippy/架构检查和前端构建。旧 v2 流水验收保留 11 组真实服务检查；v3 一致切面验收包含 6 组，双 Worker Kafka 套件包含 15 组。新增运行时请求关联与 Worker 原子控制准入测试。Flink 对照仍为 129 项匹配与 1 项已登记差异。

自动重启新增 5 项 Rust 测试、6 组真实进程检查及 1 项实际故障浏览器测试；Kafka 扩展共 16 组检查。本轮重跑了全工作区 Rust、格式/Clippy/架构、前端构建、HTTP、控制、独立进程、旧 v2 流水、v3 一致切面与浏览器；Flink 表达式、磁盘大状态等未改变部分沿用此前报告。

外部排序新增 7 项 Rust 测试、7 组真实进程检查及 1 项实际 Worker 浏览器测试。本轮还重跑了真实恢复与磁盘大状态回归；排序 Flink 对照为 11 匹配加 1 登记差异，原表达式对照仍为 129 匹配加 1 差异，二者分别报告。

阻塞批新增 4 项 Rust 测试与 1 项实际单槽 Worker 浏览器测试。Kafka 扩展共 18 组：原 15 组加 3 组阻塞批真实 Worker 检查。本轮重跑 Rust、格式/Clippy/架构、前端构建、HTTP、恢复、磁盘状态、保留、控制、集群、v2/v3、流重启、排序及浏览器回归。Flink 对照沿用此前未受影响的固定案例报告。

外存去重新增 5 项 Rust 测试、12 组真实服务/进程检查和 1 项实际批图浏览器测试，以及 38 项固定 Flink 对照。普通排序对照仍为 11 匹配与 1 已登记差异，不能与 DISTINCT 对照合并宣称全部 SQL 一致。批运行时新增拒绝非终态恢复点和在途快照的明确检查，防止把未归并段遗漏在快照之外。

计算列新增 5 项 Rust 测试、11 组本地服务/进程验收、38 项固定 Flink 对照、1 项常规工作台/Catalog 测试和 1 项双 Worker UI 测试。Java 参考程序新增可选 DDL setup 与验证/失败原因字段，原有表达式、排序、DISTINCT 案例格式仍可运行；文件连接器与格式依赖只进入测试参考程序。计算列不引入新 WirePlan/Checkpoint 版本，节点执行能力通过原生 v5 info 的可选 computed_columns 声明协商。

批图持久恢复新增 10 项 Rust 测试（领域恢复计数、日志写锁/损坏/写入封闭、Worker 退休/租约与 Channel 取消锁顺序、应用准入/取消/重建），9 组真实 Coordinator 故障及 1 项重启后浏览器测试。文件输出场景与 Kafka 验收分别报告；流作业、会话和 Operation 的跨进程持久化仍未完成。

作业持久管理新增 7 项 Rust 测试（genesis、前置切面、只协调 Stop、持久预算/控制/损坏日志与应用层无伪快照恢复），18 组真实 Coordinator 故障及 1 项浏览器测试；Kafka 新增 4 项真实 Coordinator 故障，与原 15 项共 19 项。初始化与恢复使用独立 v7 信封，冻结 v1/v3 与 v4 Checkpoint 保持不变。默认布局回归、旧批图持久恢复与全部原有本地套件均重跑通过。

控制持久化新增 4 项 Rust 测试（v1 日志迁移、失败写入与意图原子性、别名实例/不可变终态、Restore Job/Operation 原子准入）、18 组真实 Coordinator 故障，以及 1 项浏览器重启/丢响应测试。应用层通过 ControlJournal 端口保持向内依赖，durable-job 使用 v2 信封且显式读取旧 v1；原 Worker/Checkpoint 编码保持不变。本轮重跑 Rust、格式/Clippy/架构、前端构建、HTTP、原控制/常规浏览器、独立 Worker、旧 v2/v3 流水、自动重启、流/批 Coordinator 恢复与 19 项 Kafka Coordinator 套件；其他未改变的 SQL 差分、磁盘大状态与外存算子专项沿用此前报告。该阶段后续补齐了 SQL 注册表，完整事件历史仍未持久化。

SQL 持久注册表新增 6 项 Rust 测试（会话/回执和精确静态值、未发布与已发布缺失区分、写失败封闭、应用原子失败、冻结路径、v7 宽 Decimal），12 组真实进程验收和 4 项浏览器用例（其中 2 项常规丢响应/部分失败、2 项实际重启）。同步故障使用独立测试 syscall 拦截器，不加入运行时测试开关。本轮重跑 Rust、格式/Clippy/架构、前端构建、本地 HTTP、原控制/常规浏览器、持久控制、独立进程与 v3 一致切面、流/批 Coordinator 恢复及 19 项 Kafka 套件；未改变的外存算子、磁盘大状态和 SQL 差分专项沿用此前报告。

Hash 集合新增 6 项 Rust 测试（稳定路由、精确成员与空分区、固定输入/损坏、取消不封存、v1 迁移、Hash 规格校验），9 组真实服务/CLI 检查、3 项真实 Kafka 扩展和 1 项专用浏览器。原 LUMESHF1 编码提取为共享 I/O，旧 Forward 字节结构保留；批图升级为 v2。重跑了 Rust、格式/Clippy/架构、前端构建、本地 HTTP/常规浏览器、Forward 批 Stage/Coordinator、外部排序/DISTINCT 和 21 项 Kafka；其他未修改的 SQL 差分、流持久控制/会话与大状态专项沿用此前报告。当前实现仍是两阶段单消费者，多 Compute/全局提交继续推进。

可重建报告包括 test-results 下的 local-acceptance.json、recovery-acceptance.json、kafka-acceptance.json、kafka-barrier-acceptance.json、disk-state-acceptance.json、retention-acceptance.json、flink-expression-acceptance.json、control-acceptance.json、cluster-acceptance.json、pipeline-acceptance.json 和 barrier-acceptance.json、restart-acceptance.json、kafka-restart-acceptance.json、sort-acceptance.json 和 flink-sort-acceptance.json、batch-acceptance.json、kafka-batch-acceptance.json、distinct-acceptance.json、flink-distinct-acceptance.json、computed-acceptance.json、flink-computed-acceptance.json、kafka-computed-acceptance.json、batch-coordinator-acceptance.json、coordinator-acceptance.json、kafka-coordinator-acceptance.json、durable-controls-acceptance.json、sql-journal-acceptance.json、hash-shuffle-acceptance.json、kafka-hash-acceptance.json；截图包括 console-job.png、console-mobile.png、console-savepoint.png、console-kafka-offsets.png、console-disk-state.png、console-snapshot-failure.png、console-checkpoint-cleanup.png、console-expression-types.png、console-control-retry.png、console-control-instance.png、console-worker-pool.png、console-pipeline.png 和 console-aligned-checkpoint.png 和 console-automatic-restart.png 和 console-external-sort.png、console-batch-stages.png、console-external-distinct.png、console-computed-columns.png、console-computed-catalog.png、console-batch-coordinator.png、console-durable-coordinator.png、console-durable-controls.png、console-sql-journal.png、console-hash-shuffle.png。测试中的保存点位于隔离临时目录，测试结束后清理，截图里的路径不作为长期恢复点。


多分区 Compute 新增 8 项 Rust 测试（计算分解/最终结果、全局和空聚合、窗口、结果完整性、v2 迁移与持久 accepted 引用），10 组真实进程检查、1 组文档 CLI 示例、3 项 Kafka 扩展及 1 项浏览器。实际采样两个 Worker 同时活跃，一个槽仍能完成四分区；验证已封存但未收到完成报告的结果采用、仅补算损坏结果、原 Source 集合失效整体重建、Final 已决定后不重算。共享框架检查覆盖新模块依赖方向。重跑了 Rust、格式/Clippy/架构、前端构建、HTTP、旧 Hash、Forward 批/Coordinator、v2 流水/v3 Barrier、控制/SQL 会话和 24 项 Kafka；其他未改变的专项沿用此前报告。任意批 DAG、Join/Broadcast 和分布式全局归并仍未实现。


SQL 自动批并行新增 8 项 Rust 测试（DAG 双输入切面/环/端口、配置与自动键、v5 Final/旧 v4 拒绝、v4 日志/旧 v3 拒绝、v10 宽 Decimal 与单任务基座），22 项真实服务和 3 项 Kafka 扩展；复用并验证已有并行浏览器用例，浏览器用例数保持 29。原日志/Checkpoint/部署编码约束不放宽，新版本只承载批并行规格。重跑 Rust、格式/Clippy/架构、HTTP、原并行套件、Forward 批/Coordinator、v2 流水/v3 Barrier、控制、SQL 会话、流 Coordinator、常规浏览器和 27 项 Kafka。当前 SQL 仍生成固定三层模板，通用关系 IR、JOIN/UNION 执行、广播和多输入流对齐未实现。


本地批 Join 新增 15 项 Rust 测试、4 项真实进程检查、1 项常规浏览器用例和 16 组实际 Flink 2.0.0 对照。恢复测试删除输入与临时表并重复协调 Final，验证文件只发布一次；Spill/倾斜、取消与工作目录回收有验证。完整 Rust 共 177 项通过，常规浏览器 12 项通过；旧 HTTP、实际进程恢复和 Forward 批已回归。其他专项沿用此前证据。新关系输入仅在本地执行，旧分布式布局在准入前拒绝，详见 [本地批 Join](relational-batch.md)。



独立 Worker 关系执行新增 4 项 Rust 测试、9 项真实进程检查，并在 Worker 上通过相同 16 组实际 Flink 2.0.0 对照。v11 显式承载完整关系计划，旧 v1–v10 边界不变；递归能力/路径校验、丢失部署响应、Final 回调失败、异地进程恢复、取消与控制租约、真实 PID/Join 指标/Finalize 页面已验证。完整 Rust 共 181 项；常规浏览器 12 项及复用的 Worker Join 专项通过。真实 Kafka 18 项通过，其中新增双 Source Join 的正常、决定阶段 SIGKILL、提交阶段 SIGKILL 3 项，验证每个 20 行/两分区切面与事务输出 10 行只出现一次。跨 Worker Join、关系日志和多输入流对齐仍需推进，详见 [Worker 关系执行](worker-relational.md)。

树形跨 Worker 关系批图新增 5 项 Rust 测试与 v12 协议契约，六种真实故障场景覆盖采用未上报结果、局部损坏重算、同 Job Coordinator 恢复和零预算 Final 两切点；还验证取消、单槽和无输入/产物恢复。双 Worker 的 16 组实际 Flink 对照、18 项 Kafka（新增 3 项关系 Stage 扩展）及 1 项 Stage 浏览器通过；完整 Rust 共 186 项。日志使用显式 v5，旧图路由不变；当前按依赖顺序执行 Stage，尚非并行 Hash Join 或任意 SQL DAG。详见 [关系批 DAG](relational-dag.md)。

关系 Stage 就绪队列现支持独立输入、查询核与 Join 并发，按健康 Worker 槽位/预算限制驱动数，完成即解锁后继。11 项真实进程验收覆盖双输入重叠、无整层屏障、单槽/字节限制、取消、同 Job 重启、失败取消兄弟、执行资源失败、32 驱动封顶、部署日志写失败即时中止与真实占槽等待；新增 1 项浏览器验收显示两侧 running 与不同 PID。原 6 项关系 DAG 故障、双 Worker 16 项固定 Flink 对照、18 项 Kafka、22 项 SQL 自动批并行与常规浏览器回归通过。Rust 仍为 186 项，未改 v12/v5 持久格式；并发阶段不等于单个 Join 分区并行，后者继续推进，详见 [关系批 DAG](relational-dag.md)。

分区 Hash Join 已接入 SQL 并行度 2..32：两侧单次 Exchange、分区 Join、Gather 与唯一 Finalize；源切面按叶身份去重，残余条件/NULL/外连接与全局计算保留原语义。新增 4 项 Rust 测试与 v13 宽 Decimal 契约，16 组查询分别验证 2/4/32 分区；真实进程覆盖非空产物采用、单个结果局部修复、Source/Exchange 重算、同 Job 重启、Final 两切点、单槽/CLI、四个 Join 同时执行与取消、4 MiB 任务内 Spill 和旧能力拒绝。p4 固定 Flink 对照 16 组、真实 Kafka 18 项及分区图浏览器通过；完整 Rust 190 项。使用 v13 部署/v2 产物/v6 图，旧 v12/v1/v5 保留；仍缺 Broadcast、任意 DAG、流式多输入与完整 SQL，见 [分区 Hash Join](parallel-join.md)。

显式 Broadcast Join 已接入：轮转分片左关系、稳定右行 ordinal、Probe 匹配位图及全局 Resolve，RIGHT/FULL 未匹配右行只输出一次。使用独立 v14/v3 产物/v7 图，默认 Hash 布局及 CPF6 保持各自合同；重启以保存布局为准。新增 5 项 Rust 测试（含混父 Attempt 拒绝）、25 组固定 Flink 对照、12 项真实进程验收和 18 项 Kafka：两侧各 20 行、最终 RIGHT 输出 11..30 各一次。单槽/默认 p1/CLI、四 Probe 并发取消、Spill、表/位图局部修复、改启动参数恢复、零预算 Final 与实际旧能力拒绝已验证。Rust 共 195 项，详见 [Broadcast Join](broadcast-join.md)；自动成本选择、任意 DAG、流式多输入等仍未完成。

有界批 UNION ALL、默认/显式 UNION DISTINCT 已开放本地、单 Worker 与持久关系 Stage。按位置对齐公共类型，保留分支去重/截断和外层 COUNT 的基数；与 Join 组合并复用外排全局 DISTINCT/排序。独立 Plan v3、Worker v15、profile/artifact 4、RelCut v2、journal v8 与 CPF7，旧版本严格拒绝。新增 9 项 Rust 测试（含递归绑定前的查询复杂度拒绝），全工作区 204 项；24 组固定 Flink 查询覆盖各运行布局；12 项实际进程故障、1 项真实双 PID/移动端浏览器及 Kafka 事务恢复见 [UNION](union.md)。完整 P0–P7 与流式多输入尚未完成。

有界批 WITH / CTE 已接入：按声明顺序捕获词法作用域，允许同名后续项覆盖，校验未使用定义、列名/数量与隐式重名，输出标签唯一化不放宽绑定歧义。44 组固定 Flink 案例覆盖 30 个执行与 14 个拒绝案例；12 项真实进程、历史 v15 Worker/关系图读取与无输入终态重放、Kafka CTE 扩展和真实 Console 验收见 [CTE](cte.md)。新增 4 项 Rust 测试，完整工作区 208 项，浏览器共 36 项。该阶段的 WITH 在应用层消去，不新增执行/持久版本，采用未共享关系树；下一阶段已补齐共享 DAG。流式 CTE 与完整 P0–P7 继续推进。

有界批共享 CTE 已生成实际多消费者 DAG：全局合并列需求、仅计算一次共享生产者、单引用消除、按物理叶去重 Source 切面，保留 SQL 多重性。使用 Plan v4、Worker v16、profile/artifact 5、RelCut v3、journal v9 和 CPF8，旧格式保持原合同。新增 8 项 Rust 测试，完整 216 项；24 组固定 Flink 查询、12 项真实进程、18 项 Kafka 与双 PID/窄屏浏览器见 [共享 CTE](shared-cte.md)。同时修正新 SQL 的 SUM(INT) 宽度/环绕/NULL，旧未降级计划仍可解释。全量流式多输入、任意公共子表达式优化、跨机器存储与 P0–P7 仍未完成。

有界批 USING/NATURAL Join 已完成应用层命名空间绑定，分别保留星号合并键、限定原始键、SELECT/GROUP BY 与原始子句作用域；普通关系不增加持久化/网络版本。66 组固定 Flink 案例覆盖五种布局，新增 5 项 Rust 测试，完整 221 项；10 项真实进程、历史 Worker/Coordinator、18 项 Kafka 与 Console 结果/双 PID 验收见 [USING Join](using-join.md)。流式多输入、完整 SQL 覆盖与完整 P0–P7 仍未完成。

SQL 会话已支持显式关闭、可配置空闲过期、后台维护、活动名额回收、受回执保护的有界关闭事实，以及 Console/CLI 操作。SQL 注册表升级 v2，严格读取 v1；关闭后冻结 Job 与原 SQL/key/实例回执保持有效。新增 8 项 Rust 测试，全工作区 229 项，13 项实际进程/同步切点、3 项浏览器与 19 项 Kafka 检查见 [会话生命周期](sql-session-lifecycle.md)。长期归档、更多布局的持久注册表、HA 与完整 P0–P7 仍未完成。

## 本地恢复的边界

1. 已有单任务安全切面及单 Source/Compute 双 Worker 的顺序 Barrier 切面。后者排空前序帧并暂停 Source，不保存通道在途数据；没有多输入对齐、全局 epoch 协调或多 Sink 原子提交。
2. 可选内存或在线磁盘状态；磁盘模式使用完整可移植快照，不复用未提交的工作数据库。增量快照、远程状态与统一全进程内存硬限制尚未实现，具体资源边界见 [状态后端](state-backends.md)。
3. 同一恢复链只允许一个活跃写入者，并只允许从最新决定继续，避免向原文件输出重复写入。任意历史保存点分叉与状态迁移尚未实现。
4. 阻塞批布局已有持久准入与原图启动恢复。完整计划/v3 可开启 `--durable-jobs`，保存初始 Source、零切面、准入、重试、控制意图与结果历史；未开启时仍为原显式跨 Coordinator 恢复。该模式的控制 Operation/key 与 SQL 会话/脚本回执/key 均持久化；其他布局的注册表、会话/回执长期归档和完整事件历史仍待推进。
5. Source 文件必须保留原内容。非终态恢复检测到输入变化或丢失会失败；终态恢复无需重读已处理完成的 Source。
6. 文件提交依赖原子发布；Kafka 恢复依赖输入保留、本地待提交日志、标记主题和 read_committed 消费。Kafka Sink 的保证与原生扩展见 [提交协议](kafka-sink.md)；v3 两阶段布局沿用单个 Compute Sink 的持久提交决定，不外推到对象存储或多 Sink。Print 恢复时允许重复外部输出。
7. 周期点保留、外部状态/日志引用回收、默认缓存清理与快照尝试视图已有实现。已有非最新 Savepoint/Stop 显式释放；旧版无归属 pending、维护 scratch、空间配额、整链退役、完整历史、完整跨进程事件日志与细粒度恢复仍需完善，见 [恢复点生命周期](checkpoint-lifecycle.md)。
8. 阻塞批布局在同一数据目录自动重建原图，显式 Restore 仍仅恢复 Final；失败产物尚无空间配额/手动释放。完整计划与 v3 两阶段流布局可选持久管理；未开启时仍显式跨 Coordinator 恢复。Hash 批集合已有固定多 Compute/Finalize 拓扑，关系树已有跨 Worker Stage 和持久恢复；同一词法 CTE 的共享批 DAG 与显式 Broadcast 已开放；任意公共子表达式优化、多 Compute 流状态对齐和 HA 未实现。共享本地存储、合作式租约/所有者检查与 OS 锁不等于共识 fencing，资源预留也不是 RSS 硬上限，见 [持久批图](batch-coordinator-recovery.md)、[部署协议](cluster-runtime.md) 与 [自动重启](automatic-restart.md)。

## 分区 DISTINCT 本轮验收

新增 9 项 Rust 测试后，全工作区 238 项通过；格式、Clippy、架构和前端构建通过。12 项实际进程场景、1 项真实 Worker 浏览器和 18 项真实 Kafka 检查通过；常规浏览器为 12 项通过、30 项专用场景跳过。新宽记录测试证明 4 MiB 下四个去重任务均实际 Spill，并验证全局 ORDER/LIMIT、窗口先聚合后去重、路由篡改、旧版本拒绝和无私有产物的终态重放。

41 个固定 Flink 2.0 案例分别检查本地、完整 Worker、串行 Stage、Hash P4 和 Broadcast P4。每个布局 40 个执行匹配，1 个共享 CTE/CROSS JOIN/DISTINCT 的参考规划器异常明确登记，只按校验与显式预期结果检查；不计为参考执行匹配。表达式 130 项回归保持 129 匹配加 1 已登记差异，USING/NATURAL 的本地及 P4 各 66 项、共享 CTE P4 的 24 项也回归通过。自动批并行已更新 DISTINCT 的物理拓扑断言并通过完整 22 项回归，原生 HTTP 回归通过。证据与源码指纹见 `test-results/parallel-distinct-summary.json`。

## 物理 EXPLAIN 本轮验收

[物理 EXPLAIN](physical-explain.md) 新增独立应用结果和运行时只读规划端口，复用与调度相同的流水/批/关系核心拓扑；原逻辑计划与 WirePlan 不被展示节点覆盖。API、SQL、CLI 和 Console 可查看规划布局、Schema、端口、分区和时间/状态需求。新回执条件使用 SQL 注册表 v3，旧逻辑回执保持不变，关闭/重启及布局变化后按原 key 返回冻结结果。

新增 5 项 Rust 测试后全工作区 243 项通过；19 项真实服务场景和 1 项实际浏览器通过，常规浏览器为 12 项通过、31 项专用环境跳过。验证不存在的文件和不可连接 Kafka 地址不被读取、占满的槽位不新增任务、实际执行拓扑与解释图一致、旧 Worker 拒绝、实际历史程序拒绝 v3。HTTP、原 SQL 注册表 12 项和会话生命周期 13 项回归通过。格式/Clippy/架构和前端构建通过，证据与源码指纹见 `test-results/explain-summary.json`。

## 手动保存点释放本轮验收

手动保存点释放已完成限定验收：应用有界后台端口、本地与 v18 活跃 writer 维护、离线写锁、不可变意图/回执、共享状态与 Kafka 日志引用保护、CLI 与全局 Console 核对。新增 8 项 Rust、15 组原生进程场景（含 5 处真实系统调用边界 SIGKILL）、3 项浏览器和 3 项 Kafka 检查；Kafka 原有 15 项加新增共 18 项。全工作区 251 项 Rust、格式/Clippy/架构、前端、HTTP、保留、控制、Barrier 和常规浏览器回归均通过。最新点、周期点、Final 仍受保护；当时通用 FileSink 孤立 pending、整链退役、配额及维护日志长期归档仍未完成，见 [手动保存点释放](savepoint-disposal.md) 与 `test-results/disposal-summary.json`。

## 文件 Sink 暂存本轮验收

[文件 Sink 暂存](file-sink-staging.md) 新增每链不可变归属与专属隐藏目录，补齐文件/暂存目录/输出根的持久化顺序，以及恢复链写锁下的引用保护与孤立文件清理。已决定文件先协调提交；当前和保留 Source、关系输入、输出、活跃兄弟 writer、未知文件与链接均受保护。没有修改 Plan、Checkpoint 或 Worker 执行协议。

新增 7 项 Rust 后全工作区 258 项通过。专项 24 组包括五布局 × 三格式、8 处实际 Worker 系统调用边界 SIGKILL 和共享输出根；恢复后逐行验证 120 条唯一物理结果，并用真实旧版程序读取终态点。格式/Clippy/架构检查、HTTP、进程恢复、恢复点保留、旧 v2 流水、v3 Barrier、手动释放与浏览器回归通过，Kafka 原有 15 项回归通过。证据与源码指纹见 `test-results/file-staging-summary.json`。

旧版无归属文件、无恢复上下文的崩溃遗留、维护 metadata scratch、配额与整链退役仍未完成；完整 P0–P7 和全部 Flink SQL 兼容没有据此标记完成。

## CUMULATE 与整数 AVG 本轮验收

累计窗口已以独立领域 WindowKind 实现，支持惰性窗口分配、负时间/偏移、原始 TVF 与窗口聚合。流模式检查实际 Watermark 属性，批模式使用相同规格在输入完成后收敛；原始 TVF 转发迟到分配，聚合仅丢弃已关闭端点。新 SQL 的整数 AVG 保留 INT/BIGINT 类型、64 位求和环绕和向零截断，冻结的历史 AVG 仍返回原 DOUBLE。

新增 10 项 Rust 后全工作区 268 项通过，格式/Clippy/架构检查通过。独立 Plan v5 和可选 Worker v19 准入接入完整 Worker/v3、持久作业、阻塞/并行/共享批图；旧版本拒绝新语义，真实历史程序仍能执行新降级 AVG，历史检查点恢复保持原类型。14 组实际进程场景验证五布局 Stop/恢复、Worker/Coordinator 强杀、批图同 Job 恢复和无新增物理输出的终态重放。

36 个固定 Flink 2.0 案例在七布局共 404 项检查，其中 392 项直接对照，12 项命名调用参考规划器异常按已执行的等价位置参数核对并单独登记。真实 Kafka 20 项通过，包括部分迟到聚合 33 行、原始迟到 TVF 34 行及不重复事务提交；专项浏览器通过，普通浏览器 12 项通过、35 项需专用环境而跳过。原生 HTTP、旧 v2 流水/v3 Barrier、流/批 Coordinator、SQL 持久注册表和表达式对照回归见 `test-results/cumulate-summary.json`。

示例、可重建命令与限定范围见 [累计窗口与整数 AVG](cumulate.md)。TIMESTAMP_LTZ/时区、处理时间、小数间隔、SESSION、流式多输入/共享执行和完整 P0–P7 继续推进。

## SQL 日时间隔本轮验收

窗口与 Watermark 已支持小数秒、六种复合限定符、精度、单位复数和外部/内部正负号。SQL 适配器先校验再精确归一化为既有毫秒字段，复用流批计划、运行时和恢复格式。默认精度、向零截断与 TVF 路径的特殊精度行为均按固定 Flink 实际执行核对。

新增 5 项 Rust 后，全工作区 273 项通过；格式/Clippy/架构、前端构建通过。72 个固定 Flink 案例覆盖七种布局，共 864 项直接类型/nullable/行多重集或拒绝对照，没有豁免案例。11 项真实进程检查包含五布局 Stop/恢复、阻塞/四分区批重放、真实历史 Worker/CLI 读取三种窗口和非法 Watermark 提交前诊断。每个累计输出验证 480 行，历史 TUMBLE 为 120 行，HOP 为 480 行。

Kafka 原有 15 项、累计窗口 5 项和新增小数间隔 3 项共 23 项通过；新增场景各产生 160 个精确 read_committed 窗口，并覆盖持久 Coordinator 决定未上报时强杀。历史双 Worker 的 Console 专项通过，常规浏览器为 12 项通过、36 项专用环境跳过。HTTP、SQL 注册表、流/批 Coordinator、累计窗口和表达式回归通过；流批 CLI 示例均为 7 行。证据、源码与二进制摘要见 `test-results/interval-summary.json`。

新运行命令、固定版本行为与边界见 [日时间隔](intervals.md)。独立 INTERVAL 值、通用时间算术、YEAR/MONTH/WEEK、TIMESTAMP_LTZ/时区及完整 P0–P7 仍未完成。

## 输入门控本轮验收

多通道领域 InputGate 已实现固定拓扑、初始 Ready 切面、逐批行数/游标、空闲恢复水位、EOF 和 Barrier 对齐；现有 v3 接收端使用其单通道形式，核对真实 Arrow 行数与快照命令。控制帧不能跨过未交付记录，周期点也不能解除另一个操作的阻塞。领域/适配层保持向内依赖，未改变现有网络、计划或恢复 DTO。

新增 10 项领域和 2 项适配器测试，全工作区 285 项通过。三输入 540 种有效 FIFO 交错保持同一完整切面；固定 Flink 2.0 的真实 WatermarkValve 在 36 条轨迹的 4,128 个水位/Idle 状态逐步一致。8 组进程场景包含六种有合法绑定/序号/摘要的错误帧与两种真实新旧 Worker 组合；前者失败后磁盘无 Checkpoint/已发布文件，后者各恢复到 480 个物理窗口。Console 失败视图专项、常规 12 项浏览器与专用 v2/v3/Kafka 浏览器通过；常规跳过的专用项共 37 项。

v3 Barrier 6 组、v2 流水 11 组、Coordinator 18 组、SQL 注册表 12 组、自动批 22 组、Kafka 23 项和 HTTP 回归通过，格式/Clippy/架构及前端构建通过。证据见 test-results/input-gate-summary.json，边界见 [输入门控](input-gate.md)。

该专项的 v3 网络布局仍为单 Source/Compute，本地轮次不等于全局 epoch。后续完整单任务已增加多输入 SQL 与 Source 位点向量，见下节；跨 Worker 多输入部署、更多状态参与者和全图恢复仍未完成。

## 流式 UNION ALL 本轮验收

同一关系模型已开放无状态流式 UNION ALL、派生投影/过滤和根查询聚合。完整任务初始化全部读取器后才消费；每叶保存原始 Source 位点、映射后行数、EOF 和轮询游标，使用 Plan6/CPF9/Worker20。周期点、Stop/恢复及可选持久全计划/SQL 注册表接入既有提交协议；Console 展示多输入流状态恢复，REST 仍为 Lume 原生。

新增 5 项 Rust 后全工作区 290 项通过。9 组进程场景包含三布局 Stop/恢复、两后端聚合状态、真实 Worker 强杀、Coordinator 决定未确认时强杀、10 类有正确摘要的畸形恢复点拒绝和旧能力/流水拒绝。23 个固定 Flink 2.0.0 案例形成 115 项结果/类型/可空性/列名或双方拒绝对照。真实 Kafka 原 15 项加新增 3 项，共 18 项；新增事务输出分别为 40、40 和 20 条无重复提交记录。专项 Console 已通过，普通浏览器的专用用例数量随本轮增加到 38 项。

运行命令与完整边界见 [流式 UNION ALL](stream-union.md)，证据见 test-results/stream-union-summary.json。最多 64 个同任务读取器，不是跨 Worker 多 Source 图；流 Join、状态分支、关系事件时间属性与全局 epoch 继续推进，完整 P0–P7 未完成。

## 多 Source 网络执行准备（历史阶段）

流式输入分解和追加映射已从单任务适配器提取为共用实现；原始 Source Schema、计算列与分支映射的责任分开。领域层新增多个 Source/一个 Compute 的纯任务图，保留规范叶路径和重复表的初始选择分组。InputGate 可从已决定 epoch 下界恢复，并在首个 Source Barrier 前登记期望标记；运行时校验外部 epoch 必须等于下一个恢复决定 ID，计数耗尽明确失败。

新增 2 项领域门控与 2 项执行/规划测试，全工作区 294 项通过，格式/Clippy/架构检查通过。真实新旧程序双向恢复 CPF9，每次最终精确 100 行，另有 115 项固定 Flink SQL 对照、4,128 个实际 WatermarkValve 状态、9 组原流式 UNION ALL、8 组原网络门控、18 项 Kafka 和 Console 回归。测试启动器改为等待 HTTP 就绪；一次空闲服务设置重启超时的原始记录保留，额外 12 次启动/关闭探测及全套重跑通过，未据此宣称生产信号竞态已被证明或修复。证据见 test-results/multi-source-summary.json。具体实施边界和后续协议步骤见 [跨 Worker 多 Source](multi-source-network.md)。截至该准备阶段，这些基础尚未接入网络，不能将纯任务图构造或本地 fake-input 测试计为分布式保存点验收；后续实际网络实施见下一节。

## 多 Source 网络执行本轮验收

v21 已将同一流式关系模型部署为多个独立 Source 与一个 Compute。Source 只读取原始逻辑列和计算列，分支映射/合并/根状态与 Sink 在 Compute；所有 Ready 齐备前不消费，持久初始点为全叶零位点。Compute 统一分配持久 Checkpoint ID，Source Barrier 携带完整 epoch/用途/Operation，接收端对齐后先保存决定、幂等提交，再逐边 ACK。Plan6/CPF9 和旧 v2/v3/Worker20 DTO 保持原格式。

持久作业日志新增独立 v3，保存规范 task_id、全部 Source/Compute Placement 和重启前历史；旧日志仍按 v1/v2 读取和重写。新版本拒绝摘要正确的降版本与畸形图事实，旧实际程序明确拒绝新日志。Coordinator、Source 或 Compute 丢失后先退休旧图，再从最新决定恢复；EOF 叶不重新打开文件。Console 展示双 Exchange、真实三个 PID、“多 Source 一致切面”和 Stop/恢复，原生 REST 保持自身资源模型。

全工作区 299 项 Rust、格式/Clippy/架构、前端构建通过。16 组实际进程场景包含周期点/Stop/恢复、初始零点、三种角色 SIGKILL、四类回执丢失、六类错误帧与 13 类畸形部署拒绝、删除 EOF 文件后恢复、宽批 2 MiB 额度/真实背压/批中请求保存点、部分部署回收和真实旧能力拒绝。另有两组实际旧程序与新网络布局的 CPF9 双向恢复，最终各精确 100 行且终态不重复发布。Stop/Cancel 决定后强杀另有两组独立验证，恢复只运行无图 task_id 的 Compute 提交协调任务，不重新部署 Source；新增 Rust 回归保护该日志表示。

固定 Flink 2.0 的五种布局对照为 161 项；真实 Kafka 基础 15 项和完整任务/网络各三项，共 21 项，包括停机期间新增消息、重复表固定选择与未上报决定的 read_committed 事务恢复。常规与多 Source 专项 Console、旧 v2/v3、输入门控、Coordinator、控制/SQL 日志与自动批回归继续保留独立记录。命令和边界见 [跨 Worker 多 Source](multi-source-network.md)，汇总见 `test-results/network21-summary.json`。

当前仍为单 Compute 状态参与者，尚不支持流 Join、状态私有分支、共享流 CTE、关系事件时间窗口血缘、多 Compute、流 Hash/Broadcast 和轮次 abort/subsumption；不宣称完整 P0–P7 已完成。

## 关系事件时间窗口本轮验收

核心新增按列位置推导的 rowtime 属性：直接转发、别名、过滤与 CTE 列名列表保留，显式 CAST/计算物化。UNION 首输入类型规则按固定 Flink 2.0.0 实际执行验证，不能按字段名称或普通 TIMESTAMP 反推时间属性。无状态流式 WITH 复用词法作用域，引用展开为独立读取器/映射，重复逻辑 Source 仍固定相同初始边界；批共享 DAG 保持原合同。

根关系窗口使用 Plan7/Worker22：流式 TUMBLE/HOP/CUMULATE 复用多个 Source/一个 Compute 的 v21 运输、全局 Barrier 和状态/Sink 提交；批关系窗口支持本地、完整 Worker 与共享 CTE。CPF10 保存逐叶和根水位及窗口状态，CPF11 仅承载批 Final；旧 Plan6/CPF9 保持严格边界。网络接收端拒绝超过观察事件时间的源水位，写新窗口决定前校验全局水位上界；合法摘要下的降版本与错误元数据也拒绝。

全工作区 302 项 Rust、格式/Clippy/架构通过。17 个固定 Flink 案例在五种布局共 119 项结果、类型、可空性、列名或拒绝对照。16 组真实进程场景覆盖三窗口内存/磁盘状态、五布局 Stop/恢复、七类畸形切面、四个删除输入后的 CPF11 终态重放、Coordinator 未上报决定强杀、Stop/Cancel 仅协调提交和真实旧能力拒绝；物理输出分别验证 24 个 TUMBLE、127 个 HOP、116 个 CUMULATE 窗口。

Kafka 基础 15 项及本轮四项共 19 项：两个 Source/四分区按 9 秒最小水位约束快 Source 的 14 秒推进，恢复后的 13 秒迟到事件只丢弃 14 秒端点并进入 16/18/20 秒端点，各事务场景最终精确 63 行；还验证停机追加与错误未来水位不产生 Checkpoint 或提交窗口。新 Console 专项及常规浏览器通过，常规为 12 项/39 个专用环境跳过；CLI 流批各 40 输入、四个窗口。旧网络、CPF9、流式 UNION、44 组批 CTE、24 组并行共享 CTE、12 组共享进程和输入门控回归独立保留。证据见 `test-results/rel-time-summary.json`，命令与边界见 [关系事件时间](relational-time.md)。

该历史阶段尚缺分布式批窗口根的图/profile（后续见下节）；窗口链 window_time、共享流生产者、状态私有分支、流 Join、多个有状态 Compute、配置化输入空闲、完整类型/函数、HA 与完整 P0–P7 仍未完成。

## 关系窗口批 Stage 本轮验收

Plan7 的相同 TUMBLE/HOP/CUMULATE 根窗口已接入阻塞关系 DAG：上游端口传原始关系行，虚拟窗口字段由计算边界生成；共享 CTE、前置有界 Join、Hash/Broadcast 和根并行 DISTINCT 复用已有调度与单个 Finalize。窗口状态仍由一个计算任务持有，不把四路 DISTINCT 计为四路窗口状态分片。

Worker23/profile7 独立协商批窗口准入；私有产物版本 7、持久关系日志版本 11，Plan7/CPF11 格式保持原解释。启动扫描器分发新日志，未知版本明确失败。已封存结果可采用，损坏产物按固定输入重算；Final 决定/提交故障在零重试预算下仅协调提交。Coordinator 强杀后保留同 Job、预算和原布局。

全工作区 305 项 Rust 与格式/Clippy/架构通过。既有 17 项时间案例及新增 6 项 Join/共享 Join、窗口去重、HAVING/ORDER/LIMIT 和空时间输入，在单槽/Hash/Broadcast 三布局共 69 项固定 Flink 2.0 对照。12 组进程场景、8 类准入拒绝、删除 Source/私有产物后的重复 Final 恢复以及实际旧 Worker/Coordinator 拒绝均有记录。

Kafka 原有 15 项加本轮三项共 18 项：两 Source/四分区保留原 40 行边界，损坏后重算不读后来消息；决定/提交时强杀 Worker 后与两次终态重放最终均精确产生 15 个 read_committed 累计窗口。Console 专项显示实际 Stage/PID、并行 DISTINCT、四行窗口结果及窄屏图；常规浏览器 12 项通过、40 项专用环境跳过。8091 流式、8101 阻塞批和 8121 Broadcast CLI 示例均为 40 输入/四个精确窗口。

本轮回归覆盖原有流窗口 119 项 Flink 对照、16 组进程恢复、共享 CTE 12 组和并行 DISTINCT 12 组故障、HTTP 及常规 Console。证据见 `test-results/batch-rel-time-summary.json`，命令与限制见 [关系窗口批 Stage](batch-relational-time.md)。状态分片、窗口链、多流状态参与者、流 Join、共享流生产者、空闲配置、HA 与完整 P0–P7 继续推进。

## 增量流式内连接本轮验收

普通 INNER/CROSS JOIN 已接入无状态 CTE、派生投影/过滤、USING/NATURAL 内连接、UNION ALL 和嵌套。领域 JoinFlow 明确类型端口、稳定节点与读取器身份；Source 只传原始逻辑行，Compute 以分页 Keyed State 保存两侧记录并逐步交付匹配，保留重复重数及 EOF 侧状态。根聚合继续使用既有增量状态与变更输出。

新能力使用 Plan8/Worker24/CPF12，传输及 Barrier 保持 v21，持久日志保持 v2/v3。快照同时保护原始 Source 向量、Join 计数/状态与根聚合；必须排空完整原始批的派生工作后才能接受 Checkpoint/Stop。正确摘要下的计数、节点、标签、类型和游标错误明确拒绝，损坏状态值不能被 Arrow 静默转为 NULL。

全工作区 311 项 Rust 与格式/Clippy/架构通过。固定 Flink 2.0.0 的 21 案例在五布局共 147 项结果多重集、类型、nullable 和标签对照。对照同时补齐查询边界的重复结果标签、新查询 INT 回绕和 Join 浮点 signed-zero 比较，以及空流 Join 的 COUNT 行为；历史表达式、无版本计算列和路由保持原解释，实际旧 Worker 已执行新查询降低后的表达式。

15 个进程场景和 11 类畸形恢复载荷覆盖五布局内存/磁盘 Stop/恢复、重复 Final、内存超限无提交、超过 4 MiB 的磁盘状态、Source/Compute 强杀、Coordinator 未上报决定强杀以及 Stop/Cancel 仅协调。普通故障各精确 1,800 对，磁盘场景为 40,000 对；测试中的 Stop 在产生部分派生输出后提出，实际切面仍覆盖完整 2,500 对。

Kafka 基础 15 项加本轮三项共 18 项：两个 Source/四分区保留重复键状态，20 原始行产生 26 对，恢复追加后为精确 144 对；持久 Coordinator 决定强杀并停机追加后为 196 对，重复恢复停止不重复提交。Console 已验证实际三进程图、两侧/输出统计、保存停止、恢复后的匹配前缀及窄屏图。原表达式 129 匹配/1 登记差异、批 Join 16 项及窗口/批窗口、旧网络、CPF9、控制与输入门控回归独立记录。 最终构建还通过流窗口 119 项、批窗口 69 项、UNION ALL 161 项及共享 CTE 24 项 Flink 回归；常规 Console 12 项通过、41 项依赖专用环境跳过，五个本地/远程 CLI 示例均为 40 输入、100 对匹配。

实现、运行入口与限制见 [增量流式 Join](stream-join.md)，可重建证据见 `test-results/stream-join-summary.json`。追加内连接不等于已支持撤回输入、流式外连接、Interval/Temporal Join、TTL、共享流生产者、多状态 Compute、流 Hash/Broadcast、HA 或完整 P0–P7。

## 可撤回 Join 状态核本轮验收

已实现独立二输入状态核，支持 INNER/LEFT/RIGHT/FULL/CROSS 的插入、删除及更新前后记录；重复行各自保存关联数，在第一个匹配到达时撤回补 NULL 行，在最后一个匹配消失后补回。纯领域转换不含 I/O，分页 KV 适配器有界扫描和交付，状态核可相互串接传递撤回。

组件快照将输入 Schema、连接类型及 ON 表达式绑定到不可变状态，恢复重新核算真实关联数量和结果基数，支持内存/磁盘交替恢复。失败尝试不能产生新切面。5000 条磁盘记录超过其 256 KiB 状态预算；相同预算的内存后端明确失败。

321 项全工作区 Rust 测试、10 项专项及格式/Clippy/架构通过。九组变化序列的 180 个前缀与固定 Flink 2.0.0 批关系进行实际对照，两种起始后端共 360 次跨后端恢复；原追加 Join 的 15 组进程故障回归通过。Flink 对常量空关系 FULL JOIN 的四个前缀触发 PruneEmptyJoin 类型错误，已保留原记录，并以完全相同的 JSON 输入逐项重跑全部前缀，没有跳过空输入。

证据见 `test-results/retract-join-kernel-summary.json`，设计与命令见 [可撤回 Join 状态核](retractable-join.md)。这是执行组件验收，SQL 外连接仍未开放；RowOp 关系端口、可撤回根聚合、新 Plan/Worker/CPF 和真实 Kafka/Console 故障链路仍需接入。预览服务继续运行上一轮已验收的 SQL 构建，未将组件对照描述为端到端交付。

## 可撤回聚合本轮验收

新增独立聚合状态核接收 Insert/Delete/UpdateBefore/UpdateAfter，以完整行和参数多重集维护 COUNT/SUM/AVG/MIN/MAX、DISTINCT、WHERE、分组及 HAVING。删除最后一个重复参数才移除成员，极值从存活参数中重新选择；可见性变化分别发 Insert、UpdateBefore/After 或 Delete。单次输入完成前不能接受新输入或快照，失败尝试必须回到上个完整切面。

组件快照绑定 Schema 与表达式，恢复从完整行核对值索引、分组计数和缓存输出。内存/磁盘交替恢复、外连接补 NULL 撤回到聚合的组合恢复、正确摘要下的状态篡改以及超预算磁盘状态均有专项验证。

332 项全工作区 Rust、11 项专项及格式/Clippy/架构通过。实际固定 Flink 2.0.0 的 96 个前缀在两种初始后端共 192 次恢复，类型、nullable、标签和结果多重集一致；覆盖 INT/BIGINT 边界、Decimal、Float、字符串、DISTINCT 和空关系。

本轮同时修正新 SQL 的 Decimal AVG 舍入：通过已有精确 Decimal 算子表达 SUM/COUNT，历史未降低计划保留原解释。12 个本地/真实历史 Worker 流批 SQL 案例通过；三个布局在历史 Worker 上恢复部分 Join/聚合状态，最终均为平均值 60.500000、1800 对，重复 Final 不重读 Source。表达式 129 匹配/1 已登记差异、原 Join 15 组进程故障回归通过。

当前三个 Worker 和五个 Coordinator 已更新到本轮构建，四个 Decimal AVG CLI 示例通过。证据见 `test-results/retract-aggregate-summary.json`，最新进程清单为 `test-results/current-preview-fleet.json`；旧轮次汇总继续绑定其原构建与历史进程。说明见 [可撤回聚合](retractable-aggregate.md)。带 RowOp 的任务关系端口、新 Plan/Worker/CPF、统一 Source/Join/聚合/Sink 切面及外连接 SQL 端到端故障链路仍需完成。

## 带 RowOp 的关系执行图本轮验收

领域层已有 RowOp/Change、稳定后序节点和带模式/序号/EOF 的 Source 端口；应用层保留原 Rust 类型路径。新的组件执行图组合投影/过滤、UNION、五类 Join 和私有聚合，按有界工作栈排空完整输入引起的变化，再接受下一输入或快照。Source 账本保留未投影字段，非法删除不能被过滤隐藏。

统一组件切面记录 Source 序号与行账本、各边计数/存活多重集摘要，以及所有 Join/聚合状态。恢复核对输入和输出、组件游标与真实行多重集；分别有效但属于不同数据切面的状态混入被拒绝。单侧 EOF、私有聚合结果进入 Join、零列基数和取消中的未交付结果均有测试。

正负零的完整行表示得到保留，表示敏感的投影不会因过早合并或错误删除而残留结果。聚合快照升级为 v2，真实 v1 写入程序的状态先验证，再迁移工作状态的行键；原不可变文件不改写，并验证迁移后的继续撤回。

344 项 Rust、12 项执行图专项及格式/Clippy/架构通过。九个关系查询的 162 个固定 Flink 2.0.0 前缀，在两种初始后端共 324 次全图恢复，类型、nullable、标签和多重集一致；9000 行磁盘状态超过组合状态内存预算。原 Join 180 个前缀/360 次恢复、聚合 96 个前缀/192 次恢复、12 个流批 SQL 与 3 组历史 Worker Join/聚合恢复、15 组既有进程故障回归均通过。

证据见 `test-results/change-graph-summary.json`，设计与命令见 [带 RowOp 的关系执行图](change-graph.md)。本轮实现组件执行图与逻辑切面；生产任务 Arrow/RowOp 适配、新 Plan/Worker/CPF、外部 Source 位点及 Sink 决定的统一切面、外连接 SQL/Kafka/Console 仍需接入。预览继续运行上一轮已验收 SQL 构建，未宣称已经部署新任务能力。

## 本地变更关系任务本轮验收

LocalChangeTask 已将真实文件/datagen 读取器、Source 初始选择和位点、ChangeGraph 状态与原生 RowOp 文件发布绑定到同一持久化决定。首次消费前保存零切面，每个原始批与下游派生工作排空后才能保存和 Stop。恢复验证逐端口位置、关系账本、状态文件、输出前缀和恢复链身份，取得独占写锁后协调已决定提交；Final 不重开输入。

原生决定 profile 为 local_change_task/version1，独立于既有 Plan/Worker/CPF；当前只开放本地 Rust API，未放开流式外连接 SQL。六组实际 SIGKILL 覆盖初始、处理中、决定后、发布后、Stop 与 Final 决定后，每组以独立 FULL JOIN/COUNT/SUM 核对物理日志，随后两次重放终态。输入、恢复决定、状态、输出和过程日志保留在报告指向的 evidence_root。

全工作区 354 项 Rust、10 项任务专项、格式/Clippy/架构与当前构建回归通过。无界 datagen 连续三次 Stop/恢复验证真实位点推进和完整物理关系，不依赖有限输入 EOF；暂存目录重定向的实际删除问题已复现并修复，当前和历史 CLI 旧入口拒绝原生 profile 且不发布日志。

命令、资源边界与限制见 [本地变更任务](change-task.md)，本轮证据为 `test-results/change-task-summary.json`。仍需新 SQL/Worker/Arrow/Kafka/Console 接入、长期快照回收、共享生产者、Upsert 和状态分片；完整 P0–P7 未完成，现有预览仍使用此前已验收 SQL 构建。

## 本地流式外连接 SQL 本轮验收

Plan9 将外连接与私有聚合产生的撤回沿投影、过滤、UNION 和其他状态算子传播。通用关系 IR 允许这些流式结构，Plan6/Plan8 分别保留无状态追加分支与增量内连接的严格范围；嵌套核的模式、聚合标志和变更模式逐层校验。裁剪私有流聚合时保留计算核，零列选择仍维护关系基数。

LocalRuntime 通过应用端口调度本地变更任务，sql_change_task/version2 绑定完整 SQL、Plan9、Source、图状态与内部日志。版本1原生任务仍可由真实历史写入/读取程序继续执行。新路径的快照尝试编号、用途和操作关联已接入准备/决定/完成与恢复需求；现有原生 HTTP 和 Console 可以解释、提交、Savepoint、Stop 和恢复。增量预览优先撤回精确浮点表示，保留正负零与 NaN 位模式身份。

361 项 Rust、28 项固定 Flink 流批 SQL 对照、六类真实强杀及十二次终态重放、公开操作/畸形元数据/旧路由拒绝、真实历史版本1双向读取、桌面/窄屏与常规 Console、离线/新预览 CLI 及既有原生/关系图/SQL/历史 Worker/内连接故障回归均形成独立证据，汇总见 `test-results/change-sql-summary.json`。命令与范围见 [本地流式外连接 SQL](stream-changes.md)。

新预览在8131使用本轮本地构建。当前新路径只支持 SELECT/print/blackhole 与追加文件/datagen/VALUES；普通追加 Sink 拒绝撤回结果。Worker、流水、持久远程和批 Stage 布局在准入前拒绝 Plan9，未修改旧 Worker/CPF 的解释。Kafka、外部变更格式、网络、窗口撤回、共享生产者、Upsert、状态分片和长期回收继续推进，完整 P0–P7 未完成。

## 独立 Worker 变更 SQL 本轮验收

新增 Worker25 完整计划准入与恢复描述，显式声明 Plan9、sql_change_task/version2 和关联控制协议。新旧 Worker 混用时仅向有能力的节点部署；节点实例替换后重新发现能力，升级后开放新任务、降级后明确拒绝。旧 Worker/CPF 的边界保持原解释，v25 描述入口显式读取此前 SQL 计划。

恢复绑定校验复用引擎入口，在预留任务前检查完整计划、配置与原 SQL；元数据 I/O 在阻塞执行池完成。决定、提交、保存点上报与恢复就绪等待协调器 ACK，真实 RPC 拒绝能传回 Worker 并阻止后续输入。三处 Worker SIGKILL 使用新 Attempt 和最新原生决定恢复同一 Job，物理变更日志独立核对四组完整 FULL JOIN/COUNT 结果。

362 项 Rust、Clippy、格式和四组架构检查通过。独立 Worker 上的 28 项固定 Flink SQL 对照、19 项旧路由/非法部署拒绝、六次控制回执丢失、保存/停止/恢复/重复 Final、活跃文件变化、两种回执拒绝、新旧节点混用及双向替换均通过。Console 完成持续流两次 Stop、真实 PID、结果与桌面/窄屏验收；12 项常规 UI、离线/远程 CLI、六类原生进程故障、关系图 162 个前缀/324 次恢复、12 项既有 SQL/3 组历史 Worker 恢复、15 组内连接场景及真实版本1双向读取回归通过。汇总独立核验 175 个保留决定及其状态/日志引用，见 `test-results/worker-changes-summary.json`。

新预览为8141，两个独立 Worker 为8142/8143，进程身份与构建记录在 `test-results/worker-changes-preview-fleet.json`；此前预览保持其原构建。启动、协议与范围见 [独立 Worker 变更 SQL](worker-changes.md)。当前仍限一个 Task 内的多个有状态算子；Plan9 流水、持久远程 Coordinator 日志、Kafka/外部变更 Sink、窗口撤回、共享生产者、Upsert、分片和长期回收继续实现，完整 P0–P7 未完成。

并发磁盘测试时曾出现40秒 SQL 进度观察超时和5秒浏览器观察超时，原切面与 trace 保留。同一构建、相同输入和期限的独立复测通过，SQL 约1.3秒推进到36条输入，浏览器约6秒完成操作；未据此认定性能根因或 SLO。另一次浏览器测试在恢复点页签查找执行图中的 PID，已依据真实页面修正为切换页签后检查。

## 变更 SQL 持久协调本轮验收

Worker26 为完整 Plan9 任务声明独立生命周期能力，支持固定 Source、初始零切面、读取前 Stop 和仅协调提交；快照尝试的可失败 ACK 只对该新部署开放。原生 SQL 快照继续使用 version2，真实上一轮 CLI 可读取当前 Final；原 Worker25 部署和旧 CPF 保留原解释。

作业日志与 SQL 事务日志均新增 v4 与独立摘要域。SQL 事务在发布作业前就标记新计划，真实历史 Coordinator 在两个 fsync 边界重启时明确拒绝 v4，不写旧作业或启动任务。当前 Coordinator 从同一事务恢复原 Operation/Job ID；首次读取前的 Stop/Cancel 复用已固定的两侧 Source，Stop 保留 Checkpoint1 与 Stop2 两个零位点切面。

新增原生决定目录、写锁和最新切面发现，恢复使用冻结计划/SQL，并对 Restore 路径别名规范化。检查发现：刚准入 Restore、尚未登记 last_point 时若恢复链丢失，旧流程可能回退初始化；现已拒绝该回退，真实 Restore 准入 fsync 后强杀、移走决定、重启验证 Job/Operation 失败且没有新 Worker 输入。活跃文件变化也在恢复就绪前失败，失败终态与操作跨 Coordinator 重启保留。

367 项 Rust、格式、Clippy、四组架构和前端构建通过。17 组持久专项覆盖普通操作/终态、四类 Coordinator 决定边界、读前停止/取消、两个 SQL 提交边界、丢失恢复链、三个 Worker 强杀边界、14 项固定 Flink SQL、非法部署/旧能力及文件变化。Console 在保存并停止后真实强杀 Coordinator，原址重启、刷新查询原保存点操作，再恢复并停止持续流，桌面/窄屏与 PID/结果检查通过；离线流批和持久预览流/单 Source 批 CLI 通过。九组回归包括原 Worker25、本地、真实版本1、原生任务、关系图、历史 SQL/Worker、内连接、持久控制与 SQL 事务；常规 UI 12 项通过，42 项专用 fixture 明确跳过。

汇总独立核验 278 个保留决定和 55 个作业/SQL 日志，见 `test-results/durable-changes-summary.json`。新持久预览为8151，Worker为8152/8153，身份记录为 `test-results/durable-changes-preview-fleet.json`；此前预览保持原构建。实现与命令见 [变更 SQL 持久协调](durable-changes.md)。Plan9 跨 Task 数据通道、分区状态、Kafka/外部变更 Sink、窗口撤回、共享生产者、Upsert、回收/完整历史和其余 P0–P7 继续推进，完整目标未完成。

## 独立 Source 与关系变更 Compute 本轮验收

Worker27 为 Plan9 声明独立的原始追加 Source/单个变更 Compute 准入，数据和控制仍使用原始 Arrow/v21 协议。核心任务图持有原始 Schema、Task ID 和算子归属，Source 执行计算列，私有 Filter/Project、聚合、外连接及撤回均由 Compute 执行。旧 Worker/Profile 不扩大准入范围。

首次启动先对齐所有 Source，形成 Checkpoint1 零切面，再释放输入。读前 Stop 在释放 Barrier1 前排入 Stop2，Source 驱动优先处理排队控制，两个切面都保持零输入。恢复时保留 Source Ready ACK，直到关系状态、全部活跃输入、输出 epoch 和恢复回执均成功；源位点和关系状态继续使用原生 version2，没有改写旧快照语义。

持久流水新增作业日志 v5，独立摘要绑定拓扑、Task ID 与角色；SQL 注册表仍为 v4。发现并修复终态恢复将任务误登记为 Whole 的问题，现走无 Source 的 Compute 提交协调，Console 显示真实协调节点。真实旧 Coordinator 拒绝 v5且不修改决定，真实旧 Worker 写出的非终态切面已由新流水接续；本地/流水/完整 Worker 也可共享恢复链，历史 CLI 可读当前 Final。

368项 Rust、格式、Clippy、四组架构和前端构建通过。13组专项包含普通/持久流水、Source与Compute强杀、四类Coordinator决定边界、两个读前控制、跨布局、非法部署和旧能力拒绝、14项固定Flink SQL；资源不足时在首次读取前失败并释放任务。真实Console完成三进程PID、保存/停止/恢复及原址Coordinator强杀重启、桌面/窄屏检查。CLI验证离线流批和新预览流/单Source批；八组回归覆盖Worker25、本地、Worker26持久操作、真实旧原生版本、v21、多输入CPF9互通、关系窗口和增量内连接，常规UI为12项通过、42项专用fixture跳过。

汇总独立审计210个保留决定及其状态/输出引用和38个作业/SQL日志，见 `test-results/network-changes-summary.json`。新预览为8161，Worker为8162/8163/8164，身份记录在 `test-results/network-changes-preview-fleet.json`。本轮只接通原始Source网络入口，跨Compute撤回、状态分片、更多参与者、Kafka/外部变更Sink、窗口撤回、共享流生产者、Upsert、回收/完整历史和其余P0–P7继续推进，完整目标未完成。

## 变更 Stage/RowOp 与全局 SQL 决定组件验收

连接器元数据与程序内核已分离，核心编译器按 Join/聚合划分 Stage 并融合后续 Filter/Project。新的程序切面使用 version2，保留旧图 version1；边界在 RowOp Arrow 中传递精确操作与浮点位表示。协议28保持 Ready/Barrier ACK，并以显式 Boundary 关闭没有末尾输出的处理过程。前一构建的组件验收包含379项Rust、162个Flink关系前缀/324次跨后端恢复、504个程序切面、972份状态、九组回归与12项常规UI，见 `test-results/change-stages-summary.json`。

本轮新增独立 `sql_change_stages/version1` 全局决定格式、准备结果收集器、根变更日志和持久协调器。它冻结完整SQL/Plan9/配置，以规范Task ID和实例/Attempt绑定每个回执；局部准备不能发布结果。唯一全局决定前重新打开全部程序并核对Source位点、边界顺序摘要和根日志，之后幂等发布输出并等待三个可失败回执，成功才返回释放令牌。写入尝试不确定时必须重新获取租约和读取磁盘；每次新租约都需协调最新决定。旧任务格式、CPF、Worker27与REST保持原解释。

388项Rust、Clippy、格式与四组架构检查通过。新专项的九个测试入口包含一个只供父进程调度的强杀子入口；有效场景包括内存/磁盘各五个真实SIGKILL、三种回执拒绝、状态/Source/角色/轮次冲突、缺失准备、未完成Final、输出重排后重算SHA及作用域逃逸拒绝。独立脚本审核26个保留全局决定与156份状态，并以实际Flink2.0.0在三个输入前缀的流批参考核对52个决定/模式结果、类型与可空性。五组旧路径回归覆盖Worker27、真实历史Worker25非终态恢复、原生任务强杀、实际版本1任务和原关系图162/324对照，见 `test-results/global-change-stages-summary.json`。

本轮没有启动新预览。三个程序在组件harness中独立准备，仍由同一进程推进；真实强杀覆盖这个执行/协调进程。独立Compute进程准入、原始Source与RowOp的混合网络驱动、全局Ready/Barrier释放、持久部署/控制日志、公开Restore/SQL和Console均待接入。现有公开Worker27布局仍是多Source→单Compute，完整P0–P7未完成。范围和复现命令见 [多Stage全局SQL决定](global-change-stages.md)。

## 混合输入 Compute 执行器本轮验收

新增 `StageCompute`、`StageInputs` 和规范Placement，将无连接器程序与原始Source21/RowOp28通道组合为独立可恢复执行器。帧在克隆的接收器与混合门控上原子验证，数据及下游输出处理完成才ACK；分片过程固定当前输入，末片/Boundary关闭边界。发送失败会使Attempt失效，Ready/Barrier则始终保持到匹配的全局释放。已结束输入不重复请求Barrier；Stop提交后进入终态并拒绝数据。旧RemoteInput与新原始接收器共用严格Arrow解码，旧协议和准入保持原解释。

全局协调器现在仅在输出发布和全部回执成功后写入独立 `sql_change_stages_release/version1` 凭据，绑定精确决定SHA与轮次。其他进程必须审核凭据、完整决定及实际已发布输出才能导入令牌；凭据写入失败时不放行。已用真实子进程验证导入，旧凭据不代替本次恢复就绪回执。

395项Rust、Clippy、格式与四组架构检查通过。五个混合测试入口在内存/磁盘上使用三个执行器和实际TCP，覆盖分片、外连接/聚合变更、EOF/重复Barrier、Stop/新Attempt恢复、读前Stop、发送失败和错误帧原子性；保留12个决定、12份释放凭据及72份状态。全局专项扩展至11入口，继续覆盖10次SIGKILL，并审核26个决定、26份凭据与156份状态。固定Flink的24项新TCP决定/模式检查和52项保留全局参考检查匹配结果、类型与可空性；五组旧路径回归覆盖Worker27、历史Worker25、原生任务、实际版本1和关系图。汇总为 `test-results/mixed-stages-summary.json`。

本轮没有启动新预览或修改UI。三个Compute仍在同一进程harness中由真实TCP连接，未声明独立Compute进程部署完成。新初始零切面由Ready准备为Checkpoint1，需新Source驱动以floor1起步并支持Stop2先行；现有Worker27不能直接代替该生命周期。独立Worker准入、混合轮询、准备/释放RPC、恢复就绪、持久部署/控制日志及公开SQL/Restore/Console继续接入，完整P0–P7未完成，见 [混合输入Compute](mixed-stage-compute.md)。

## 仍需推进的要求

- P0：完整语法与 Flink 差分测试、跨版本状态演进、网络协议契约、全面内存和 CPU 预算验证。
- P1：继续补齐函数/转换重载、常量折叠（含 signed-zero）、字面量范围、精确 nullable 属性、独立 INTERVAL 值/通用时间算术、TIMESTAMP_LTZ 时区、表达式位置诊断、端到端契约生成与结果分页；已有窗口/Watermark 日时间隔、条件公共类型与固定版本表达式/排序对照。
- P2：更多状态/连接器故障注入、整链退役、无归属 pending/维护 scratch 与空间配额；已有在线磁盘状态、本地恢复、周期点保留/引用回收、快照故障视图与 Kafka Source/Sink 子集。
- P3：增量 INNER/CROSS 与外连接已使用单 Compute 保存双侧/嵌套状态并接入原始 Source 流水；跨 Compute 撤回、时间界限回收和状态分片仍需推进。关系窗口与无状态流式 WITH 已通过 Worker22 接入最小水位和窗口恢复，详见上节；已有独立进程、完整计划/Source-Compute 两种布局、资源预留、Arrow Forward Exchange、Credit 背压、租约、两阶段一致切面与流图自动重启；已有多输入领域门控、单通道网络接收端，以及完整单任务流式 UNION ALL 的初始/恢复位点向量；v21 已有多个 Source/一个 Compute、全局 epoch 与初始零切面和多任务持久日志；仍需 Hash/Broadcast、多分区 Compute、更多状态参与者及 abort/subsumption、更多布局的 SQL/控制日志、会话/回执长期归档、完整历史与 HA fencing。
- P4：已有单 Compute 批外部排序/SELECT DISTINCT、根查询分区并行 DISTINCT、磁盘状态聚合，以及 Forward/Hash 阻塞集合、多 Compute 分波计算/统一提交、单槽复用和固定输入重算。已有 SQL 自动路由与 DAG 依赖校验；已有本地/独立 Worker 有界关系树、外存 Join、持久树形跨 Worker Stage 和分区 Hash Join；仍需任意分布式 SQL DAG、广播选边/成本优化、嵌套 DISTINCT 的分布式重写与分布式全局归并、通用批图持久恢复、自适应调度与统一内存预算。其余未实现结构超出预算仍明确失败，见 [批排序](batch-sort.md) 与 [阻塞批 Stage](batch-stages.md)。
- P5：一致性快照加 CDC、历史保存点与状态 Schema 迁移、Key Group 重分布、异步状态和远程后端。
- P6 至 P7：高级 SQL、Statement Set 执行、Materialized Table、HA、Kubernetes、CEP、连接器、函数与语言生态。

## 下一步

继续推进多分区交换、多通道 Barrier、更多状态参与者，以及更多布局的 SQL/控制日志、会话/回执长期归档和完整事件历史，继续扩展 EXPLAIN 的完整计划属性，扩展 SQL 语法/函数/转换和版本对照，并补齐整链退役、无归属 pending 与维护 scratch 清理。在已有树形关系 IR、双输入算子、并发就绪队列与持久 Stage 部署上继续实现自动选边/成本优化、任意公共子表达式优化与分布式全局归并，并补齐关系 SQL/控制日志和产物回收；保留现有 HTTP、浏览器、独立进程故障、磁盘大状态、Kafka 事务与完整 SQL 脚本验收。


## 独立 Worker 多 Compute（Worker29）

通过显式 `--change-stages` 接入真实 Source、混合原始21/RowOp28输入和独立状态 Compute；根输出、全局切面与跨进程释放凭据使用 `sql_change_stages/version1`。原生 API 和 Console 展示实际五 Worker 部署、逐边指标、Savepoint、Stop 与显式恢复。首次读取前全图预算检查、独立心跳、租约退役和精确控制重试均接入既有 Worker 生命周期。

当前构建完成397项 Rust、原生 API、文件输入与真实 Console 验证；新增进程专项覆盖四个 Coordinator 提交阶段、Source/Compute 强杀、读前零 Stop 和丢失 release 回应。固定 Flink 2.0 的40项流/批切面对照通过，审核93个全局决定与558份状态产物；六项配置/真实旧 Worker 准入检查通过。最终回归和构建身份由 `test-results/worker-stages-summary.json` 绑定。

此布局不支持持久 Coordinator 日志、同 Job 启动恢复或自动重启；`--durable-jobs` 和非零重启次数明确拒绝。状态分区、扩缩容、共享流、Hash/Broadcast、Kafka/外部变更 Sink、多机器状态、窗口撤回、长期回收与其余 P0–P7 继续推进。详见 [Worker29](worker-stages.md)。SQL 仍是唯一 Flink 兼容面，REST 无兼容要求。


## 多 Stage 持久协调

[持久多 Stage](durable-change-stages.md) 已通过既有 DurableRuntime/Store 接入 Worker29，新增作业日志6和限定布局的SQL注册表5；原数据、计划和快照格式保持原解释。401项 Rust、11项进程/管理、三项真实历史/丢失决定检查和实际 Console Coordinator 重启链路通过。源码、构建、固定 Flink 对照、旧路径回归及预览的最终身份由 `test-results/durable-stages-summary.json` 绑定。

新布局可保留同 Job、原控制/SQL回执和重试预算，Worker替换后整图恢复；读取前Stop不推进Source。完整P0–P7、跨机器状态/HA、状态分区、更多连接器/变更Sink和回收继续推进。


## 多 Stage 准入与退役

[Worker30准入保护](admission-fencing.md) 已接入 Worker 签发票据、与退役原子协调的真实任务插入，以及完整恢复校验前的槽位/内存预留。迟到部署不能复活已退役的 Attempt；校验线程仍阻塞时保持 `done=false`，实际退出后才释放资源。独立心跳覆盖动态分配票据，过期不能被迟到心跳恢复。

专项进程、真实历史版本与 Console 重启流程已通过，最终构建、Rust、固定 Flink 切面对照和旧路径回归统一登记于 `test-results/admission-fencing-summary.json`。新目录默认作业7/SQL6；真实旧目录保持29/6/5，原Plan9、数据21/28及全局快照1不变。预览为8191，SQL仍是唯一Flink兼容面。

完整P0–P7仍未完成；下一阶段继续处理状态分区与扩缩容、更多流拓扑/连接器、跨机器存储/HA与长期回收，不将本次准入修复等同于完整分布式引擎。


## Key Group状态与重分配组件

[Key Group组件](keyed-stages.md) 已实现固定分片和可变归属、与SQL分组/连接一致的路由、状态前置Filter/Project、原始撤回账本及组绑定程序快照3。多Stage组件切面保存精确边历史、路由守恒、存活多重集和EOF，恢复可修改归属与内存/磁盘后端，固定组数变化和错组状态均拒绝。

单进程串行组件已通过逐前缀RowOp/结果对照和真实文件Source的进程强杀恢复，最终证据见 `test-results/keyed-stages-summary.json`。这不构成公开SQL多Worker并行或扩缩容交付；现有Worker30预览、准入和SQL配置保持原能力声明。后续继续接入每Owner执行、Hash/fanout Exchange、多实例Barrier、全局Source/状态/输出决定及Job/Console，完整P0–P7仍未完成。


## 独立 Owner 与 Hash Exchange 组件

[独立 Owner](owner-exchange.md) 将 Router 原始账本、各 Owner 的独占组状态与输出 Merge 分开执行。原生数据31复用字节额度、Arrow RowOp 与 InputGate，分离 Attempt 通道序号和持久组逻辑序号；Ready/Barrier/EOF 先全量入队再等待，输出转换不能被切面截断。组装的准备收据必须经过既有完整跨状态审核才能提交。

421 项 Rust 回归、7 项 Owner/通道专项和 6 组真实 OS 进程故障/重分配案例已通过。验收驱动冻结二进制，并用核对身份后的内核进程句柄强杀；覆盖聚合、FULL Join、前置 Filter/Project/UNION、更新跨键、NULL、EOF、3→5/2→7、内存/磁盘迁移和未提交输出回滚，校验 328 份不可变状态产物，并通过固定 Flink 2.0 的 40 项流/批切面对照。最终证据由 `test-results/owner-exchange-summary.json` 绑定。

该验收使用带 RowOp 的输入与本地控制外壳；真实 Source 位点、公开 Worker 准入与全局 SQL 提交、持久 Job/SQL 参数、EXPLAIN/Console 和公开 API 扩缩容仍需接入。原公开 Worker30 二进制/预览保持原能力，不将本组件通过等同于公开 SQL 并行或完整 P0–P7 完成。


## 分区 SQL 全局决定组件

[分区 SQL 全局决定](keyed-sql.md) 新增独立 `sql_keyed_change_stages1` 清单和释放凭据，将真实原始 Source、各 Stage 宿主和所有 Owner 绑定同一轮次。Round 持有实际并行度，Spec 保持 SQL、固定组和逻辑身份；完整审核 Router/Owner/Merge 收据、组状态与 Stage 边，再决定根变更日志。决定写盘、幂等外部发布及管理回调全部完成后才产生释放凭据；重新取得租约必须先协调最新决定。

425 项 Rust 回归通过，包含三个全局协议专项和一个 Kafka 逐分区历史状态测试。内存/磁盘共 10 组真实进程强杀恢复保留 34 个全局决定和 590 份状态产物；固定 Flink 2.0 的 68 项流/批切面对照通过。进程驱动覆盖读取后、准备后、决定写盘、输出发布及 Final，丢弃工作目录后 3→5 恢复，并在删除原始输入后以 7 个 Owner 打开终态。最终身份和证据见 `test-results/keyed-sql-summary.json`。

本轮 Source/Stage/Owner 编排仍在本地串行执行。公开 Worker 的 Source21/Owner31 数据流、逐通道 Barrier 传播、任务票据/预算/租约/退役、持久 Job/SQL 配置、EXPLAIN/Console 与公开 API 故障/扩缩容验收继续推进；前一轮独立 Owner TCP 证据单独保留。完整 P0–P7 未完成，原公开二进制与预览不变。
