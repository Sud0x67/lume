# Lume Console 与原生 API 设计

状态：设计。Lume Console 提供 Flink 风格的作业管理体验，并增加原生 SQL 工作台。它使用 Lume Native API，不对接或兼容 Flink REST API。

[Worker32](keyed-worker.md) 的执行图展示实际 Source、Route、独立 Owner、Merge 和 Hash RowOp Exchange，并关联真实 PID。恢复窗口可在该布局中指定并行度，使用原生 `POST /api/v1/jobs/restore` 的可选 `parallelism`；未指定时沿用最新决定的实际并行度。该布局保留全部恢复决定，页面不宣称支持周期回收、手动释放、持久作业或自动重启。

附加 `--durable-jobs` 后，[持久分区 SQL](durable-keyed.md) 开放持久 Job/SQL/控制身份和有限重启能力；Console 根据原生 capability 显示。原址重启、原 Job 历史、P3→P5 恢复及再次 Stop 已通过浏览器验收；周期回收和手动释放仍未开放。

当前工作台、物理/逻辑图、双 Worker 详情、Stop/恢复与结果视图也已通过 [CUMULATE 专项](cumulate.md) 的真实浏览器验收，整数 AVG 显示实际 BIGINT 类型；该功能沿用原生 SQL、Job 和 Operation 接口。

[日时间隔专项](intervals.md) 另使用真实历史双 Worker 验证新 SQL 前端：非法复合字段在提交前显示位置诊断，毫秒窗口的计划/结果和 Stop/恢复使用原接口完成，没有新增 Flink REST 契约。

[流式 UNION ALL](stream-union.md) 使用原生接口展示两个逻辑 Source、同一 Worker Task 及停止/恢复；恢复能力为 `streaming_input_vector`，界面显示“多输入流状态恢复”。

[跨 Worker 多 Source](multi-source-network.md) 的原生 Placement 携带规范 task_id；Console 按其绑定展示独立 Source/Compute PID 与逐边 Exchange；`multi_source_aligned` 显示“多 Source 一致切面”，前端仍只调用 Lume Native API。

[关系事件时间窗口](relational-time.md) 复用 Window 节点、真实水位与多 Source 切面展示；流式 WITH/CUMULATE 在三进程持久流水上已完成 Console 保存、停止、恢复及窄屏验收。

[本地变更 SQL](stream-changes.md) 使用原生 SQL/Job/Operation 接口完成外连接、保存点和恢复；Console 显示“关系变更状态恢复”和全部保留策略，并关闭当前未支持的释放入口。

[Worker25 变更 SQL](worker-changes.md) 沿用相同原生操作与恢复能力标识，Console 显示独立 Worker PID，并已完成持续流保存、两次停止/恢复与桌面/窄屏验收。

[变更 SQL 持久协调](durable-changes.md) 已验证原址 Coordinator 强杀/重启后的 Console 刷新、原保存点操作查询、继续恢复和停止，界面沿用原生 Job/Operation 与真实 Worker PID。

## 1 界面策略

自建 Web 前端，参考 Flink Dashboard 对集群、作业图、任务、背压和 Checkpoint 的组织方式。前端可采用 TypeScript 与 React，图布局与图表组件封装在页面适配层，具体依赖在实现时锁定版本。

不移植原版 Dashboard 的服务调用，也不维护 Flink 形状的 DTO。Flink 2.0 Dashboard 的源码仅作为交互与信息结构参照。[固定 Dashboard 源码](https://github.com/apache/flink/tree/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-runtime-web/web-dashboard)。

采用 Lume 名称与视觉标识。若复用上游具体代码或资源，按该资源许可证保留所需归属与 NOTICE；设计本身不要求复制 Flink 品牌资源。

## 2 页面与功能

| 页面 | 核心信息与操作 | 首次交付 |
| --- | --- | --- |
| 集群概览 | 作业数量、Worker、资源、告警与近期失败 | P1 基础，P3 扩展 |
| SQL 工作台 | 编辑、语法诊断、Catalog、EXPLAIN、提交、结果 | P1 |
| 作业列表 | 流批类型、状态、开始时间、持续时间、提交来源 | P1 |
| 作业详情 | DAG、算子、并行度、任务状态、最终错误 | P1 |
| 指标与背压 | 吞吐、输入输出量、忙碌时间、背压、事件时间进度 | P2 至 P3 |
| Checkpoint 与 Savepoint | 进行中与历史记录、耗时、大小、失败、触发与停止 | P2 至 P5 |
| Worker 与 Task | 资源、Task/Attempt、内存、网络与故障 | P3 |
| 批 Stage | DAG、阻塞边、Shuffle、Spill、重算与倾斜 | P4 |
| Catalog 与连接器 | 表 Schema、函数、连接器能力与诊断 | P2 至 P6 |
| 历史作业 | 终态计划、配置、日志索引与指标摘要 | P3 至 P6 |

Java JAR 上传、JVM 指标、Java Stack Trace 和 Java Flame Graph 不作为页面前提。后续展示 Rust 原生性能剖析时采用实际采样结果，不生成虚假的 JVM 数据。

## 3 SQL 工作台流程

```text
新建会话 → 选择 Catalog → 编辑 Flink SQL
 → 诊断或 EXPLAIN → 执行语句或脚本
 → 展示 Operation → 关联 Job → 跳转作业详情
```

EXPLAIN 展示逻辑计划、流批模式、物理算子、分区交换、输出变更与状态需求。普通提交不要求用户理解线程池或存储内部结构。

DDL 与 SET 更新会话；INSERT 提交作业；SELECT 产生可分页结果。会话、Operation 与 Job 是不同资源：关闭结果视图不自动取消后台 INSERT 作业，取消 Operation 是否影响作业由操作类型明确决定。

脚本按语句顺序执行并标注失败位置。DDL 和已提交作业不因后续语句失败而自动回滚。Statement Set 作为明确的多 INSERT 作业单元，未实现时提前诊断。

流 SELECT 显示变化行及其操作类型，也可以在结果量受限时显示物化视图。结果缓冲有容量、保留时间和拉取流控，不能因浏览器不再拉取而耗尽 Worker 内存；达到限制时明确暂停拉取或关闭查询，不静默丢行后仍展示完整结果。

## 4 流批作业详情

公共页签显示 SQL、DAG、状态、配置和错误。流作业突出吞吐、Watermark、状态和快照；批作业突出 Stage、Shuffle、Spill、进度和重试。

算子节点点击后展示 Subtask 与 Attempt。未部署的批 Stage 显示等待依赖，不显示为故障。重试产生独立 Attempt，不能把旧 Attempt 的失败覆盖为成功而丢失诊断信息。

指标区分未采集、不适用和真实零值。批作业没有周期性 Checkpoint 时显示不适用，并展示最终提交状态；未收到 Watermark 不能显示为零延迟。

批排序已有实际 SortProgress：阶段、行数、缓冲估算/预算、Spill 字节和段数、归并次数及活动段字节。Job 详情的 sort 可为空；旧 Worker 或终态重放没有这些历史指标时显示未采集。排序完成与作业外部提交成功分别判断，见 [批外部排序](batch-sort.md)。

可选阻塞批布局已有 Blocking Shuffle 图、两阶段进度、实际 Attempt、分区代数、失败记录与资源复用展示。恢复能力与快照控制分别公布：支持 Final 恢复不等于支持 Savepoint。当前限制见 [阻塞批 Stage](batch-stages.md)。

批 DISTINCT 复用该外部算子诊断，并显示“批外部去重”和唯一输出数；Job 详情的 distinct 标记区分这两类显示。非有限 DOUBLE 在原生 JSON 中使用明确字符串，详见 [批外存去重](batch-distinct.md)。

Catalog Schema 已有 computed 标记及“计算列”提示，执行图按核心算子归属把 ComputedColumns 放在 Source 与 Exchange 之间并显示真实 Source PID。参见 [计算列](computed-columns.md)。

## 5 操作语义

| 操作 | 用户看到的结果 |
| --- | --- |
| Cancel | 尽快终止，确认已接受后显示取消中，终态由服务更新 |
| Trigger Savepoint | 返回异步 Operation，完成后展示可用恢复点 |
| Stop with Savepoint | 保存一致性恢复点后停止，展示恢复点与最终状态 |
| Drain and Stop | 明示会关闭可排空窗口，需要用户主动选择 |
| Restore | 选择恢复点与兼容配置，校验通过后创建新的 Job |
| Rescale | 支持后开放；显示迁移进度与失败结果 |

页面按钮依据能力与作业状态启用。点击一次产生一个请求标识，重试复用幂等键；HTTP 接收请求不等于作业操作完成。客户端超时后查询原 Operation，不自动重复创建作业或快照。

当前控制操作已提供原生异步 Operation、幂等准入、响应丢失/页面刷新重试与实例保护；完成时机与持久化边界见 [控制 Operation](control-operations.md)。

当前单机快照页面已实现进行中、失败和需要恢复协调的尝试视图，以及保留策略与回收错误。具体协议、字段和未完成边界见 [恢复点生命周期](checkpoint-lifecycle.md)。

## 6 原生 API 资源

以下路径是 Lume 自有设计，不是 Flink REST 的映射或兼容子集。

| 路径 | 职责 |
| --- | --- |
| GET /api/v1/cluster | 集群概览与能力 |
| GET /api/v1/workers | Worker 列表 |
| POST /api/v1/sql/sessions | 创建 SQL 会话 |
| DELETE /api/v1/sql/sessions/{id} | 关闭会话，保留作业与原回执 |
| POST /api/v1/sql/sessions/{id}/statements | 执行 SQL，返回 Operation |
| POST /api/v1/sql/explain | 编译计划与诊断 |
| GET /api/v1/operations/{id} | 查询异步操作 |
| GET /api/v1/operations/{id}/results | 拉取结果批与后续游标 |
| GET /api/v1/jobs | 作业分页查询 |
| GET /api/v1/jobs/{id} | 作业详情 |
| GET /api/v1/jobs/{id}/graph | 执行图与状态 |
| GET /api/v1/jobs/{id}/metrics | 带采集时间的指标快照 |
| GET /api/v1/jobs/{id}/checkpoints | 快照记录 |
| POST /api/v1/jobs/{id}/actions | Cancel、Stop、Savepoint 等显式操作 |
| POST /api/v1/jobs/restore | 从恢复点创建新作业 |
| GET /api/v1/events | UI 事件订阅，使用 SSE |

API 由用例驱动，HTTP handler 只负责校验、DTO 转换与返回；不直接调用状态后端和执行线程。前端客户端从契约生成，接口版本与引擎内部状态编码独立演进。

`/api/v1` 是 Lume 自己的接口版本，与 Flink 2.0 的版本号无关。API 契约按 Lume 的向后兼容策略演进；SQL 方言升级不自动触发管理接口升级。Console、CLI 与第三方集成统一使用该原生契约。

SQL 兼容测试调用统一前端或 Lume 提交接口，不要求复用 Flink REST 测试客户端。Console 通过集群与作业能力决定可用操作：流作业展示 Watermark、背压与恢复点，批作业展示 Stage、Shuffle、Spill 与最终发布。原生 API 的演进以这些实际用例为依据。

列表使用稳定分页游标，结果包含采集时间与视图版本。时间采用明确的 UTC 表达，UI 按用户时区显示；大整数、Decimal 和 SQL 时间值采用不丢精度的编码。

操作请求支持请求 ID 与幂等键。错误使用原生结构化格式，包含 code、message、可选语句范围和关联诊断 ID。服务返回真实产品名 Lume，不冒充 Apache Flink。

## 7 查询视图与事件一致性

Coordinator 发出作业与 Task 事件，查询服务构建运行视图；终态作业归档计划、配置和错误。UI 读取视图，调度决策只读取权威控制状态，不能反向依赖可能延迟的 UI 投影。

首期轮询作业详情，后续 SSE 推送变化通知。事件含序列号，浏览器断线后可以重新拉取快照；SSE 不是可靠作业日志，也不承担提交确认职责。指标视图可最终一致，操作提交后的权威状态与查询版本通过 Operation 关联。

日志按 Job、Task、Attempt 和时间范围检索；敏感连接器属性经过脱敏再进入 UI。Worker 地址与对象存储地址不直接成为浏览器任意访问入口。

## 8 首期 UI 验收

1. 从工作台提交兼容语法的有界 SQL，作业列表和 DAG 显示真实执行状态。
2. 点击节点能查看算子与基本统计，错误能回到 SQL 对应位置。
3. 流批模式分别显示正确完成语义，批作业正常退出后可查看结果摘要。
4. Cancel 显示异步过程与最终状态，重复请求不创建重复操作。
5. 刷新页面、网络断开再恢复后能重新获得作业状态。
6. 前端依赖仅指向 Lume API，不包含 Flink REST DTO 或路由适配包。


当前 `--pipeline` 提供同一作业内的 Source/Compute 双 Worker 图、PID/角色和字节额度指标。默认 v3 的 checkpoint_scope 为 source_compute_aligned，启用 Checkpoint/Savepoint、保存并停止与显式恢复；旧 `--pipeline-version 2` 按真实能力禁用非终态快照与恢复。默认完整计划布局继续使用 local_single_task。协议与边界见 [流水执行](pipeline-runtime.md) 和 [一致切面](aligned-checkpoints.md)。执行图页还显示真实自动重启预算、原进程、恢复路径和 readiness，见 [自动重启](automatic-restart.md)。

## 当前批图持久恢复

`--batch-stages` 的作业详情增加可选 `batch_recovery`，显示持久修订、代数、Stage 预算及 Coordinator 恢复次数。服务重启后沿用原 Job ID，终态结果可直接查询；旧 Task PID 和详细报告未持久化，不伪造部署历史。图日志用于启动恢复，显式 Restore 仍是 Final。SQL 会话与 Operation/幂等键未持久化，详见 [批图持久恢复](batch-coordinator-recovery.md)。

## 当前完整计划/v3 的持久管理

开启 `--durable-jobs` 后，Cluster 返回 `capabilities.durable_jobs=true`，作业详情的 `durable_recovery` 展示修订、阶段、Coordinator 恢复次数、原策略/已用次数、Stop/Cancel 与最新决定。终态和重启记录可跨服务实例查询；控制响应声明 persistent/origin_instance_id/request_instance_id，原控制票据可通过已登记 key 核对，详见 [持久控制](durable-controls.md)。同模式还有 `capabilities.durable_sql`，会话与脚本 Operation/key 可跨实例恢复。工作台保留原会话与未确认提交票据，刷新不自动提交，见 [SQL 持久恢复](sql-journal.md)。启动恢复与执行前置切面见 [持久作业管理](coordinator-recovery.md)。

## Hash 批分区诊断

可选 `--batch-partitions N --batch-hash-key ...` 使用 v8 Worker 与批图 v2，Job 详情增加 hash_shuffle，显示生产分区的实际行数/字节/帧及路由版本。consumer_tasks 当前为 1，Console 明确显示单消费者，回收后的统计为历史记录。该诊断不意味着多个 Compute、广播或多输入流 Checkpoint，详见 [Hash 分区集合](hash-partition-sets.md)。

当前 [SQL 会话关闭与空闲过期](sql-session-lifecycle.md) 已接入 Console、CLI 和原生 API，包括编辑器保留、独立作业生命周期及关闭后的原票据核对。其他页面与协议仍按各专项的实际进度交付。

[根据部署布局生成 EXPLAIN](physical-explain.md) 已完成限定实现：运行时只读规划、逻辑/物理图、端口与 Schema、CLI/Console 和不可变解释回执；不读取输入或预留任务，仍需继续补齐完整计划属性与 SQL 覆盖。

当前非最新 Savepoint/Stop 的显式释放已提供应用维护端口、本地/活跃 Worker 协调、持久幂等回执以及 CLI/Console。原生 `POST /api/v1/checkpoints/dispose` 完成后返回回执，未修改 Flink SQL 或引入 Flink REST 兼容；最新决定与整链退役边界见 [手动保存点释放](savepoint-disposal.md)。


[输入门控](input-gate.md) 已集成进 v3：逐批记录游标与快照命令校验、540 种领域交错和实际 Flink 水位对照，以及真实错误帧的失败/空恢复点视图均已验收。多输入 SQL 部署、全局 epoch 与 Source 位点向量后续已接入独立 [v21](multi-source-network.md)，该原有 v3 专项本身不证明多 Source 部署。

[关系窗口批 Stage](batch-relational-time.md) 复用实际关系 Stage、PID、并行去重、结果与恢复点视图。Worker23/profile7 是内部准入能力，Console 继续仅调用 Lume Native API，不引入 Flink REST 适配。

[流式 Join](stream-join.md) 复用真实 Join 执行详情、两侧/输出计数、Source/Compute PID 和 Stop/恢复操作。CheckpointInfo 继续报告原始 Source 总数，内部 Join 派生游标仅用于恢复契约。


[Worker29 多 Stage](worker-stages.md) 沿用原生 SQL、Job 和 Operation 接口，新增实际多 Compute 图、Arrow/RowOp 边与 `multi_stage_change_aligned` 恢复标识。新布局当前保留全部决定，禁用释放入口；它不提供持久 Coordinator 日志或自动作业重启。


后续 [多 Stage 持久协调](durable-change-stages.md) 通过同一原生接口开放可选持久Job、Operation/key、SQLSession/脚本key和自动重启。Console已验证同址Coordinator强杀/重启、原Savepoint查询、刷新、原点恢复和再次停止；未引入Flink REST兼容。
