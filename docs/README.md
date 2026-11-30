# Lume 文档索引

本目录按主题索引全部设计、实施与验收文档；实现进度与逐轮证据见 [progress.md](progress.md)，完整验证见 [verification.md](verification.md)，性能基线见 [performance.md](performance.md)，路线图见 [implementation-plan.md](implementation-plan.md)。

## 总览与计划

- [architecture.md](architecture.md) — Lume 流批一体架构设计
- [implementation-plan.md](implementation-plan.md) — Lume 实施路线与验收标准
- [performance.md](performance.md) — 本地性能基线
- [physical-explain.md](physical-explain.md) — 根据部署布局生成 EXPLAIN
- [progress.md](progress.md) — Lume 实现进度与本地验收
- [sql-compatibility.md](sql-compatibility.md) — Lume 的 Flink SQL 兼容与执行设计
- [verification.md](verification.md) — 本地完整验证

## SQL 前端与语义

- [batch-relational-time.md](batch-relational-time.md) — 关系窗口的分布式批 Stage
- [broadcast-join.md](broadcast-join.md) — 有界批 Broadcast Join
- [computed-columns.md](computed-columns.md) — 计算列、物理列与事件时间
- [cte.md](cte.md) — 有界批 WITH / CTE
- [cumulate.md](cumulate.md) — CUMULATE 累计窗口与整数 AVG
- [intervals.md](intervals.md) — SQL 日时间隔
- [parallel-join.md](parallel-join.md) — 分区并行 Hash Join
- [relational-batch.md](relational-batch.md) — 有界关系输入与批 Join
- [relational-time.md](relational-time.md) — 关系输入的事件时间、流式 WITH 与窗口
- [retractable-join.md](retractable-join.md) — 可撤回 Join 状态核
- [shared-cte.md](shared-cte.md) — 有界批共享 CTE 与多消费者 DAG
- [sql-expression-types.md](sql-expression-types.md) — SQL 表达式类型、转换与 Flink 2.0 对照
- [sql-journal.md](sql-journal.md) — SQL 会话与脚本提交的持久恢复
- [sql-session-lifecycle.md](sql-session-lifecycle.md) — SQL 会话关闭、空闲过期与持久回执
- [stream-join.md](stream-join.md) — 增量流式 INNER / CROSS JOIN
- [stream-union.md](stream-union.md) — 流式 UNION ALL 与多输入位点
- [union.md](union.md) — 有界批 UNION
- [using-join.md](using-join.md) — 有界批 JOIN USING 与 NATURAL JOIN

## 流式运行时与一致性

- [aligned-checkpoints.md](aligned-checkpoints.md) — 两阶段 Forward 图的 Checkpoint、Savepoint 与恢复
- [automatic-batch.md](automatic-batch.md) — SQL 并行度、自动路由与批 DAG
- [automatic-restart.md](automatic-restart.md) — 活跃 Coordinator 下的有界自动重启
- [change-graph.md](change-graph.md) — 带 RowOp 的关系执行图
- [change-stages.md](change-stages.md) — 变更 Stage 与 RowOp 通道组件
- [change-task.md](change-task.md) — 本地变更关系任务
- [checkpoint-lifecycle.md](checkpoint-lifecycle.md) — 本地恢复点生命周期与回收
- [durable-change-stages.md](durable-change-stages.md) — 多 Compute 流作业的持久协调
- [file-sink-staging.md](file-sink-staging.md) — 文件 Sink 暂存归属与崩溃清理
- [global-change-stages.md](global-change-stages.md) — 多 Stage 全局 SQL 决定组件
- [input-gate.md](input-gate.md) — 多输入门控与 v3 接收端
- [kafka-sink.md](kafka-sink.md) — Kafka Sink 的提交与恢复
- [kafka.md](kafka.md) — Kafka Source、Sink 与本地恢复
- [keyed-disposal.md](keyed-disposal.md) — 分区 SQL 决定的周期保留与手动释放
- [keyed-kafka.md](keyed-kafka.md) — 分区状态 SQL 的 Kafka Source
- [mixed-stage-compute.md](mixed-stage-compute.md) — 混合输入 Compute 执行器
- [pipeline-runtime.md](pipeline-runtime.md) — 作业内跨 Worker：Source → Arrow Exchange → Compute
- [retractable-aggregate.md](retractable-aggregate.md) — 可撤回聚合状态核
- [savepoint-disposal.md](savepoint-disposal.md) — 手动保存点释放
- [state-backends.md](state-backends.md) — 在线状态后端与磁盘快照
- [stream-changes.md](stream-changes.md) — 本地流式外连接与私有聚合 SQL

## 分布式与批执行

- [admission-fencing.md](admission-fencing.md) — 多 Stage 任务的准入与退役
- [batch-coordinator-recovery.md](batch-coordinator-recovery.md) — 批作业的 Coordinator 持久恢复
- [batch-distinct.md](batch-distinct.md) — 批 SELECT DISTINCT 与外存去重
- [batch-sort.md](batch-sort.md) — 批 ORDER BY 与外部排序
- [batch-stages.md](batch-stages.md) — 阻塞 Shuffle 与批 Stage
- [cluster-runtime.md](cluster-runtime.md) — 独立 Coordinator 与 Worker：部署协议 v1
- [coordinator-recovery.md](coordinator-recovery.md) — 作业跨 Coordinator 的持久恢复
- [durable-changes.md](durable-changes.md) — 变更关系 SQL 的持久协调
- [durable-controls.md](durable-controls.md) — 控制操作的跨 Coordinator 持久化
- [durable-keyed.md](durable-keyed.md) — 分区 SQL 的持久作业管理
- [hash-partition-sets.md](hash-partition-sets.md) — Hash 分区集合与批执行
- [keyed-sql.md](keyed-sql.md) — 分区 SQL 全局决定与恢复
- [keyed-stages.md](keyed-stages.md) — Key Group 状态路由与重新分配
- [keyed-worker.md](keyed-worker.md) — Worker32 分区状态 SQL
- [multi-source-network.md](multi-source-network.md) — 跨 Worker 多 Source 流执行
- [network-changes.md](network-changes.md) — 独立 Source 与关系变更 Compute
- [owner-exchange.md](owner-exchange.md) — 独立 Owner 与 Hash Exchange
- [parallel-batch.md](parallel-batch.md) — 多分区批计算与统一提交
- [parallel-distinct.md](parallel-distinct.md) — 分区并行批 DISTINCT
- [worker-changes.md](worker-changes.md) — 独立 Worker 的变更关系 SQL
- [worker-relational.md](worker-relational.md) — 独立 Worker 的有界关系计划
- [worker-stages.md](worker-stages.md) — 独立 Worker 的关系变更 Stage

## Console 与控制面

- [console-and-api.md](console-and-api.md) — Lume Console 与原生 API 设计
- [control-operations.md](control-operations.md) — 原生控制 Operation 与幂等请求

## 其他

- [README.md](README.md) — Lume 文档索引
- [relational-dag.md](relational-dag.md) — 跨 Worker 的树形关系批 DAG

## 固定基线与对照数据

- [flink-baseline.json](flink-baseline.json) — Flink 2.0.0 固定基线与差分套件登记
