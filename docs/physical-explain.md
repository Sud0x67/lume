# 根据部署布局生成 EXPLAIN

Lume 的 EXPLAIN 已通过运行时端口生成物理执行图，并保留编译所得的逻辑图。SQL、原生 HTTP、CLI 和 Console 使用同一解释用例；规划不启动作业、不读取或固定 Source，不申请槽位，也不生成执行恢复点。

## 计划与执行的边界

应用层新增 `ExplainedPlan` 和 `ExecutionExplanation`。解释结果持有独立的诊断节点、交换边、Schema、逻辑算子归属、分区、并发上限和每任务预算；不把展示节点覆盖到可部署的 `PhysicalPlan.nodes` 中。

`ExecutionRuntime::explain_execution` 是只读端口。运行适配器先使用与提交相同的布局/能力校验，再复用核心拓扑构造解释图：

| 运行布局 | 解释图 |
| --- | --- |
| 本地、完整 Worker | 一个 Query Kernel，包含所属逻辑算子和输出 Schema |
| Source/Compute 流水，含持久布局 | 核心 `ExecutionGraph::source_compute` 的两个任务及 Forward 流水边 |
| Forward 阻塞批、Hash 单消费者 | Source/Blocking Shuffle 与 Compute/Finalize；Hash All 明示单个消费者读取全部成员 |
| SQL 或显式原生批分区并发 | 核心 `BatchDag::partitioned` 的 Source、各 Partition Compute、唯一 Finalize |
| 关系批、Hash/Broadcast Join、UNION、共享 CTE | 与调度相同的 `RelBatchPlan::build_layout` |
| 根并行 DISTINCT | 完整行 Exchange、每个 Partition Distinct、Gather、唯一 Finalize |

解释边包含生产者、消费者、输入端口、Forward/Hash Member/Partition Member/Hash All、分区、Schema 和是否阻塞。图校验检查节点与边身份、输入端口、Schema、重复连接、分区、环、唯一输出边界、最终 Schema 和逻辑算子引用。

静态说明另列出已支持的流聚合状态、增量 DISTINCT 集合、窗口的时间列/大小/滑动/偏移和定时器需求，以及 Source Watermark 表达式。它们是计划要求，不是已采集的位点、水位、状态字节或执行指标。完整的关系 Traits、成本、统计量与状态保留推导仍需继续实现。

能力校验基于当前缓存的 Worker 能力；不会为 EXPLAIN 刷新 Source 位点或部署任务。没有空闲槽位时仍可以解释计划。实际提交会重新校验并调度，不能将规划成功当作输入存在、资源已经保留或未来执行必然成功。内存数值是任务预算，不是进程 RSS 上限。

## 入口

本地 CLI 使用本地运行布局校验；远端 CLI 使用指定 Coordinator 的布局：

```bash
./target/debug/lume explain --file examples/orders-stream.sql
./target/debug/lume explain --endpoint http://127.0.0.1:8101 \
  --file examples/parallel-distinct-batch.sql
# 可使用远端已有 Catalog 的副本；需要同时指定 endpoint。
./target/debug/lume explain --endpoint http://127.0.0.1:8101 \
  --session <session-id> --file query.sql
```

原生 `POST /api/v1/sql/explain` 接受 `sql` 与可选 `session_id`。它在会话副本上按顺序处理脚本的 DDL、SET 和查询；不会把副本中的 Catalog 或配置写回会话。读取已有会话仍遵守关闭、空闲租约和过期规则。

SQL 语句 `EXPLAIN SELECT ...` 使用同一物理规划端口。脚本本身的 DDL/SET 按原会话语义生效，EXPLAIN 只生成一项回执；后续语句失败时保留已完成的解释结果与错误位置，不回滚此前 DDL。运行 `EXPLAIN` 与点击“执行计划”都不会创建 Job。

HTTP 的 `plans[].nodes` 或 SQL 回执的 `graph.nodes` 是物理节点，`logical_nodes` 保留逻辑图；`plan_kind=physical` 明示新结果。`execution.version=1` 持有布局、预算、并发、交换边和静态说明。旧回执仍返回原逻辑图，不伪造新的物理规划信息。

Console 默认展示物理计划，支持切换“逻辑计划”；显示真实分区、交换端口、阻塞/流水、预算和说明。没有部署位置的规划节点标记“未部署”，不填充 PID，也不将多个分区标为单任务并行度 1。直接运行 SQL EXPLAIN 或核对原 SQL 回执时也能显示该图。

## 不可变回执与版本

新结果为独立的应用类型 `StatementResult::ExecutionExplain`，不改变历史 `Explain(PhysicalPlan)` 回执的含义。新的诊断 DTO 单独编码，包含完整的版本化计划，支持 Plan v2/v3/v4 的关系、UNION、共享 CTE 和宽 Decimal。

持久 SQL 注册表在含新解释回执时写 v3；没有该类回执时仍写 v2。v1/v2 继续按原规则读取，但含新解释结果的内容不能通过重标旧版本号被接受。完整执行 WirePlan、Worker 协议、批日志和 Checkpoint 没有为 EXPLAIN 升级。

v3 原子保存最初生成的逻辑和物理解释结果。关闭会话、丢失响应、Coordinator 重启、当前部署布局变化后，同一会话/key/原 SQL 返回原回执，不重新规划，也不执行其中查询。实际历史可执行文件会拒绝未知 v3 注册表，避免误读。API 的只读解释端点不写入 SQL 回执注册表。

诊断 DTO 位于外层 `explain_wire`；应用层和核心不依赖 serde、HTTP、Worker DTO 或 Arrow。诊断模块没有执行端口，不可作为 Task 部署入口。

## 本地验收

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
python3 scripts/check_architecture.py
npm --prefix web/lume-console run build
LUME_EXPLAIN_BROWSER=1 python3 scripts/explain_acceptance.py
python3 scripts/acceptance.py
python3 scripts/sql_journal_acceptance.py
python3 scripts/sql_session_acceptance.py
python3 scripts/browser_acceptance.py
```

新增 5 项 Rust 测试后，全工作区 243 项通过；新测试覆盖缺失输入的单核规划、核心流水/分区图、端口/Schema/环/分区等拒绝、完整复合计划和宽 Decimal 往返、未知诊断版本、v3 回执与有效校验的旧版本重标拒绝。

19 项真实服务场景包括 11 种布局的 API、SQL 与 CLI 结果对照，并实际运行相同查询核对拓扑；另有 3 种布局的并行度拒绝、不可连接 Kafka 地址不访问、流窗口/Watermark/状态规划及实际输出、真实旧 Worker 能力拒绝、两个槽位均占满时不增加任务，以及关闭会话后重启并切换布局仍返回原 v3 部分失败回执、历史程序拒绝 v3。不存在的文件在 EXPLAIN 后仍不存在，执行前才创建；读取边界未提前固定。

另有 1 项真实浏览器检查物理/逻辑切换、四分区连线、直接 SQL EXPLAIN、不创建作业和窄屏；常规浏览器 12 项通过、31 项专用环境场景跳过。原 SQL 注册表 12 项与会话生命周期 13 项实际进程回归通过。最终证据见 `test-results/explain-summary.json`。

本功能不代表任意 SQL、分布式全局归并、流式多输入或完整 P0 至 P7 已完成，也不提供 Flink REST 或 Flink 优化器文本兼容。
