# 分区并行批 DISTINCT

有界批查询的根 `SELECT DISTINCT` 与根 `UNION DISTINCT` 已支持按完整投影行分区，使用 2..32 个独立去重任务。每个分区使用已有外存去重内核，最终由一个 Finalize 执行全局 ORDER BY、LIMIT 和输出提交。SQL 沿用 Flink 2.0 语法，管理与 Worker 协议均为 Lume 原生协议。

## 语义与执行图

```mermaid
flowchart LR
    S[固定 Source 或关系 DAG] --> K[过滤 聚合 HAVING 窗口 投影 类型转换]
    K --> X[完整行 Hash Exchange]
    X --> D0[Partition Distinct 0]
    X --> D1[Partition Distinct 1 至 P-1]
    D0 --> G[Gather]
    D1 --> G
    G --> F[全局 ORDER BY LIMIT 与唯一输出提交]
```

相同完整行只进入一个分区，因此各分区的唯一结果互不重复，Gather 无需再次建立全局去重集合。分区键必须是最终投影后的整行：`SELECT DISTINCT k % 3` 不能按原始 k 去重。过滤、聚合、HAVING 和窗口先完成，再产生去重输入。ORDER BY 和 LIMIT 保留在唯一 Finalize，不能下推 LIMIT 截断尚未去重的输入。

路由使用独立的 `DistinctPartitioning` v1，按类型化 Value key 的长度与字节做稳定 FNV-1a；已有 Join Hash v1 不变。空元组可路由；NULL、Decimal、Unicode、时间及浮点位表示与已有去重内核保持一致。固定 Schema 的 Decimal 在 Arrow 边界统一 scale。未声明 ORDER BY 时不承诺输出顺序；NaN 不同 payload 的跨引擎等价性仍无承诺。

平面批 DISTINCT 在规划时包装为关系输入核，从而使用同一 Stage 调度、资源准入和恢复机制。已有 Join、UNION 和共享 CTE 图可以接入该尾部，Hash/Broadcast Join 的选择保持原配置。聚合与窗口所在的输入核仍由其原有执行方式完成，此次未将它们自动改成分布式聚合。

## 运行

分别启动 Worker，随后启动批 Coordinator：

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082
./target/debug/lume worker --rpc-address 127.0.0.1:8083
./target/debug/lume start --batch-stages --batch-retries 2 \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --web-address 127.0.0.1:8101 --data-dir .lume/distinct
./target/debug/lume sql --endpoint http://127.0.0.1:8101 \
  --file examples/parallel-distinct-batch.sql
```

示例使用 `parallelism.default=4`、4 MiB Task 配置，7 条输入先按 `n % 3` 去重，再倒序 LIMIT 2，结果为 2、1。单 Worker 单槽也可依次完成 4 或 32 个分区，调度不要求一次持有整张图的资源。多个槽可并行运行就绪分区。

新鲜准入的根 DISTINCT、批模式、并行度大于 1 和阻塞关系 Stage 布局共同触发该执行方式；缺少 v17 能力时在作业及 Task 准入前拒绝。P=1、本地和完整计划 Worker 仍使用已有单核去重，嵌套 DISTINCT 仍在所属私有核内执行。

## 版本与恢复

| 契约 | 本次处理 |
| --- | --- |
| Worker | v17，必须声明 profile=6、artifact=6、DAG=6、计划版本 2/3/4 和最大分区 32 |
| 私有封存产物 | v6；包含独立布局指纹、Schema、完整 Source cut、父 Attempt 和校验 |
| 批持久日志 | v10，显式 `parallel_distinct=true`；保留 Hash/Broadcast 选择、预算与原图 |
| 逻辑计划 | 继续使用完整的 Plan v2/v3/v4，不将并行策略写进旧版本计划字段 |
| 最终 Checkpoint | 继续使用 CPF6/CPF7/CPF8 和 cut1/cut2/cut3，保存原逻辑计划 |

只对明确支持新能力的 Worker 部署新图。旧协议和旧日志的图不被静默改成并行 DISTINCT；v17 的 profile 字段使旧解码器拒绝简单修改版本号的请求。旧日志不允许出现新策略字段，即使值为 null。

读取 Exchange 时，除文件校验外还逐行验证其所属分区；重新计算有效校验和后互换 member 也会拒绝。损坏产物按父 Attempt 血缘回退；原输入文件列表或 Kafka 分区停止位点不扩大。已封存的去重任务在 Worker 失联后可以采用，无需重跑已成功分区。

Coordinator 重启沿用持久日志中的布局与原重试预算。Final 之前的私有任务不发布用户结果、文件或 Checkpoint；Final 的持久提交决定优先于普通重试预算。Final 决定已保存后，恢复只协调原 Sink，Source 和全部私有分区可以不存在。CPF6/7/8 的终态格式未变，实际升级前可执行文件也能重放对应的终态计划，但会拒绝新 v10 调度日志。

资源预留与排序缓冲是受控估算，并非进程 RSS 硬上限。排序临时段与可重用 Shuffle 分开管理；磁盘统一配额、通用产物 GC 和跨机器 Shuffle 存储仍待实现。

## Console 与验收

Console 展示 Distinct Exchange、带分区编号的 Partition Distinct、Gather 和 Finalize，以及真实 PID、Attempt、行数和连线。Job 的 `sort` 当前仅上报 Finalize 的全局排序，页面标为“批最终排序”；尚未上报每个私有去重任务的 Spill 计数，不将全局排序统计当成去重统计。

EXPLAIN 现已接入部署布局，能在准入前显示实际规划的分区 Stage 图，并保留逻辑图；该过程不读取或固定输入、不预留任务。详见 [物理 EXPLAIN](physical-explain.md)。

```bash
cargo test --workspace
python3 scripts/check_architecture.py
npm --prefix web/lume-console run build
LUME_PDIST_BROWSER=1 python3 scripts/parallel_distinct_acceptance.py
# 有固定参考产物时，可加 LUME_PDIST_REUSE_REFERENCE=1，校验出处后复用。
python3 scripts/flink_parallel_distinct_acceptance.py
LUME_PDIST_PARALLEL=4 python3 scripts/flink_parallel_distinct_acceptance.py
LUME_KAFKA_PARALLEL_DISTINCT=1 python3 scripts/kafka_acceptance.py
```

已完成的限定验收包括：

- Rust 内核验证所有开放案例的 Hash/Broadcast 布局、终态无分区重放、路由篡改、宽 Decimal、窗口聚合先于去重，以及 4 MiB 配置下四个去重分区的真实 Spill。
- 12 项真实进程场景：正常输出、损坏重算、非空去重产物采用、Coordinator 重启、Final 决定/提交完成时 Worker 强杀、单槽 P4/P32、CLI 示例、外存执行、两个并发去重任务取消与旧 Worker 准入拒绝。正常场景另验证错误 profile 无副作用、旧程序拒绝 v10 日志而接受 CPF6 终态、历史与两次恢复，以及真实浏览器的图、结果、指标与窄屏。
- 固定 Flink 2.0.0 的 41 个案例在本地、完整 Worker、串行 Stage、Hash P4 和 Broadcast P4 分别检查。每种布局 40 个执行结果匹配，1 个参考执行差异单独登记：共享 CTE 的两个 CROSS JOIN 消费者再 DISTINCT，Flink 校验成功后在 `FlinkExpandConversionRule` 触发越界异常；Lume 按明确期望输出 1、2。该项只计校验与显式结果检查，不能计为 Flink 执行匹配。
- 真实 Kafka 原有 15 项加 3 项新场景：共享输入经 UNION 去重，20 条/两个分区只读取一次，四个去重任务产生 20 条唯一结果；重算不纳入后来数据，Final 决定/提交完成时强杀 Worker，删除私有产物后用新 Coordinator/Worker 重放两次，`read_committed` 中 ID 1..20 各一次。

本次也修正新 SQL 的基础可空性推导：COUNT 非空；空输入全局 SUM/MIN/MAX/AVG 可空；已形成的非空分组结合参数可空性推导；严格函数与 COALESCE 按对应规则传播。旧序列化计划显式保存的 nullable 不重算。完整函数重载、精确可空性和全部 Flink SQL 仍需逐项补齐。

证据见 `test-results/parallel-distinct-summary.json`。本功能不代表流式多输入执行、嵌套 DISTINCT 的分布式重写、分布式全局归并、成本优化或完整 P0 至 P7 已完成。
