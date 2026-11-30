# Lume

Rust 流批一体计算引擎，目标兼容 Flink 2.0 SQL 语法，提供原生 Lume Console。SQL、类型与关系计划由 Lume 持有，HTTP 和计算实现位于适配层；不兼容 Flink REST API。

> 本地完整验证（2026-11-05）：`scripts/verify_all.py` 一次运行通过全部 51 条套件记录、0 失败
> （静态检查、72 个标准验收套件、26 组真实 Kafka、18 个 Flink 2.0.0 差分、默认浏览器套件），
> 证据与边界见 [本地完整验证](docs/verification.md)。交付标签 `v0.1.0-verified`。
> 文档索引见 [docs/README.md](docs/README.md)，变更记录见 [CHANGELOG.md](CHANGELOG.md)，
> 许可证为 [Apache-2.0](LICENSE)。常用命令：`make help`、`make verify-static`、`make verify-all`。

可选 [Worker32 分区状态 SQL](docs/keyed-worker.md) 已接入真实 Source、独立 Owner、Hash RowOp 通道和全局提交，支持保存后调整并行度恢复，并提供原生 API 与 Console。使用 `start --keyed-stages --key-groups 8`；增加 `--durable-jobs` 可启用 [持久作业管理](docs/durable-keyed.md)、同 Job 的 Coordinator 启动恢复及有限次数自动重启。[Kafka 分区切面](docs/keyed-kafka.md) 已通过 raw33 和全局决定 v2 接入，核对 Source 与下游宿主的完整位点回执；文件/datagen 保留原 v1 格式。最新 [分区决定维护](docs/keyed-disposal.md) 已开放周期保留与手动释放：周期决定按保留窗口退役并登记严格墓碑，非最新 Savepoint/Stop 决定可通过 `lume checkpoint dispose --from <路径>` 或原生 API 幂等释放，恢复链以墓碑区分维护间隙与损坏。当前限 Plan9 无时间变更关系与共享本地存储；完整 SQL/P0–P7 继续实现。

多 Stage 新部署默认使用 [Worker30准入保护](docs/admission-fencing.md)：退役撤销迟到部署，恢复校验预留真实任务资源，Coordinator重启仍保持原Job。新目录使用作业7/SQL6，旧目录保持原协议；新预览为 [8191](http://127.0.0.1:8191)。完整目标与当前边界见进度记录。

目前已有单机 SQL、计算列与派生事件时间、流批窗口、Arrow、文件与 Kafka Source/Sink、在线磁盘状态、批外部排序/去重、原生 API 与 Console，支持 Checkpoint、Savepoint 和显式恢复，以及有次数限制的流作业自动重启；新增可选持久准入、初始切面与跨 Coordinator 同 Job 恢复。可选阻塞批布局已有 Forward/Hash 集合物化、可选多分区 Compute 与统一 Finalize、SQL 并行度/自动路由、核心 DAG 校验、Stage 调度、单槽复用、固定输入重算与 Coordinator 重启后同 Job 的持久恢复。该模式的控制 Operation/key、SQL 会话与脚本提交身份也可跨实例核对。多 Compute 流状态与跨 Compute 变更通道、更多布局的持久会话、整链退役与空间配额、任意批 DAG、自动选边/成本优化与完整 SQL 等仍需继续实现，详见 [当前进度与未完成项](docs/progress.md)。

## 本地启动

需要 Rust 工具链、C/C++ 编译工具、make、Node.js 22 和 npm。librdkafka 原生依赖从随 crate 提供的源码构建。在项目根目录执行；首次使用当前环境的 Rust 时先运行 `source "$HOME/.cargo/env"`。

```bash
cargo build --locked
npm --prefix web/lume-console ci
npm --prefix web/lume-console run build
./target/debug/lume start --local --web-address 127.0.0.1:8081
```

打开 [Lume Console](http://127.0.0.1:8081)，默认示例会生成有限订单事件，可直接查看执行计划与查询结果。未指定 number-of-rows 的 datagen Source 持续运行，使用界面取消或 Ctrl+C 停止。

支持独立 Worker 进程：`lume worker --rpc-address 127.0.0.1:8082`，再用 `lume start --worker http://127.0.0.1:8082` 启动 Coordinator。可重复 --worker 配置多个节点，默认每个作业是一个完整单任务计划；共享存储、资源预留与故障边界见 [部署协议](docs/cluster-runtime.md)。

配置两个不同 Worker 并添加 `start --pipeline`，可将同一 SQL 作业拆为跨 Worker 的 Source → Arrow Exchange → Compute。该布局默认 v3，已有字节额度背压、两阶段 Checkpoint/Savepoint 和显式恢复，见 [流水执行](docs/pipeline-runtime.md) 与 [一致切面](docs/aligned-checkpoints.md)。

v3 接收端已接入 [输入门控](docs/input-gate.md)，核对逐批行数、位点、Barrier 和快照命令；多通道领域模型也已验证水位/Idle 与交错切面。多个 Source 与一个 Compute 已通过独立 v21 接入全局 epoch、显式与持久恢复，见 [跨 Worker 多 Source](docs/multi-source-network.md)；完整单任务的 [流式 UNION ALL](docs/stream-union.md) 已有独立读取器位点向量和恢复。

可增加备用 Worker，并通过 `start --restart-attempts 3 --restart-delay-ms 1000` 开启流作业 I/O 故障自动重启。它保留同一 Job、使用新 Attempt，从最新持久化决定恢复；没有恢复点时明确失败。未开启持久作业管理时，流布局的 Coordinator 重启后仍需显式恢复，见 [自动重启](docs/automatic-restart.md)。添加 `--durable-jobs` 后，完整计划/v3 图保存准入、初始切面、Stop/Cancel、原预算和历史，使用原数据目录重启即可自动恢复同一 Job，见 [持久作业管理](docs/coordinator-recovery.md)。

批作业可用 `start --batch-stages --worker <地址> --batch-retries 2` 启用 Source → Blocking Shuffle → Compute：先封存输入、释放资源，再运行计算。一个 Worker 的一个槽即可顺序执行；分区完好时仅重试 Compute，分区缺失或损坏则从固定输入重算。该布局持久保存作业准入、分区和预算，使用原 `--data-dir` 重启 Coordinator 后自动恢复同一 Job。完整启动、SQL 示例和最终提交恢复边界见 [阻塞批 Stage](docs/batch-stages.md)。

## 运行 SQL

以下示例从项目根目录运行，使用同一份三条订单数据，流批最终结果均为用户 1 的 30.00 与用户 2 的 7.00。

```bash
./target/debug/lume sql --file examples/orders-stream.sql
./target/debug/lume sql --file examples/orders-batch.sql
./target/debug/lume explain --file examples/orders-stream.sql

# 同一多输入关系分别以流/批执行，最终均为 10 行。
./target/debug/lume sql --file examples/union-stream.sql
./target/debug/lume sql --file examples/union-all-batch.sql

# 同一累计窗口分别使用流/批执行；有限输入结束后均产生 6 行。
./target/debug/lume sql --file examples/cumulate.sql
./target/debug/lume sql --file examples/cumulate-batch.sql

# 小数秒、复合日时间隔与负偏移；流批均得到 7 行。
./target/debug/lume sql --file examples/intervals.sql
./target/debug/lume sql --file examples/intervals-batch.sql

# 提交到已启动的本地引擎，返回 Operation 与 Job ID。
./target/debug/lume sql --endpoint http://127.0.0.1:8081 --file examples/continuous.sql
```

金额和 BIGINT 在 HTTP JSON 中按字符串编码，避免浏览器精度损失。脚本中的 SET、DDL 按顺序更新会话；没有实现的执行设置和能力明确报错。

[CUMULATE 累计窗口](docs/cumulate.md) 已支持流批、原始 TVF 与聚合、偏移和命名参数，接入完整 Worker、v3 流水和阻塞/并行批恢复。新 SQL 的整数 AVG 保留整数类型与固定 Flink 2.0 求和/截断行为；历史冻结计划维持原解释。流式外连接、多个状态参与者、TIMESTAMP_LTZ 与完整 SQL 仍需继续实现。

[SQL 日时间隔](docs/intervals.md) 已支持窗口与 Watermark 中的小数秒、DAY TO SECOND 等复合限定符、精度和双层正负号。前端精确归一化为既有毫秒计划，真实历史 Worker/CLI 可继续执行与恢复，不增加执行协议版本；独立 INTERVAL 值与通用时间算术仍需实现。

本地和独立 Worker 完整单任务布局已支持有界批 Join 和派生查询：`lume sql --file examples/join-batch.sql`。Console 使用 `start --local` 启动后可执行同一脚本并查看双输入图、Join/Spill 指标及 Final 恢复；Worker 运行入口、版本与恢复边界见 [独立 Worker 关系执行](docs/worker-relational.md)；`--batch-stages` 已开放独立阶段资源受限并发与持久 [跨 Worker 关系 DAG](docs/relational-dag.md)；另有 [分区并行 Hash Join](docs/parallel-join.md)，用 SQL `parallelism.default` 驱动两侧 Exchange、多个 Join 和统一 Finalize。显式 `--batch-broadcast` 已支持包含非等值 RIGHT/FULL 的 [Broadcast Join](docs/broadcast-join.md)。有界批 [UNION/UNION ALL](docs/union.md) 已接入同一关系树与唯一 Finalize。完整单任务的 [流式 UNION ALL](docs/stream-union.md) 使用 Plan6/CPF9/Worker20，支持独立 Source 位点、周期点、Stop/恢复与可选 --durable-jobs；多 Source 网络流水另使用 v21 和持久作业日志 v3，见 [网络执行](docs/multi-source-network.md)；批复合关系的全计划日志仍有限制。

[关系事件时间窗口与流式 WITH](docs/relational-time.md) 已支持无状态 CTE/派生投影保留时间属性，并把 UNION ALL 接入 TUMBLE/HOP/CUMULATE。流模式可在多个 Source/一个 Compute 上保存和恢复窗口状态；批模式当前使用本地或完整 Worker，Plan7/Worker22 和 CPF10/11 显式隔离新契约。

```bash
./target/debug/lume sql --file examples/relational-window-stream.sql
./target/debug/lume sql --file examples/relational-window-batch.sql
```

[关系窗口批 Stage](docs/batch-relational-time.md) 已将相同窗口语义接入阻塞关系 DAG、共享 CTE 和可选并行 DISTINCT。通过 `start --batch-stages` 启动服务后，可提交 `examples/relational-window-stages.sql`，准入使用独立 Worker23/profile7，恢复边界与验收见专项文档。

[增量流式 INNER/CROSS JOIN](docs/stream-join.md) 已接入本地、完整 Worker 与多 Source 流水，支持两侧状态、重复键、嵌套及 Stop/恢复。新契约为 Plan8/Worker24/CPF12；示例 `examples/stream-join.sql` 与批对应脚本均得到 100 对。外连接撤回、多状态 Compute 与完整 SQL 仍需继续实现。

[可撤回 Join 状态核](docs/retractable-join.md) 已完成二输入外连接的补 NULL 撤回、重复记录关联与跨内存/磁盘恢复，并通过固定 Flink 的逐前缀对照；外连接 SQL 提交与作业快照接入仍在推进。

[可撤回聚合状态核](docs/retractable-aggregate.md) 已完成 DISTINCT/极值删除、HAVING 变化与跨后端组件恢复。新 SQL 的 Decimal AVG 舍入也已修正；`examples/decimal-avg.sql` 可在当前预览运行。当前验收汇总为 `test-results/retract-aggregate-summary.json`，外连接的统一 SQL 作业接入继续推进。

[带 RowOp 的关系执行图](docs/change-graph.md) 已组合嵌套 Join、私有聚合、UNION 和过滤，支持逻辑 Source/算子的一次完整切面及跨后端恢复。当前组件验收见 `test-results/change-graph-summary.json`；生产任务、外部位点与 Sink 提交接入继续推进。

[本地变更关系任务](docs/change-task.md) 已通过 Rust API 连接真实文件/datagen、关系图切面与原生 RowOp 日志；六类进程强杀后验证完整物理输出和重复 Final 恢复。当前不增加 SQL/Worker 的外连接准入，验收与未完成范围见专项文档。

[本地流式外连接与私有聚合 SQL](docs/stream-changes.md) 已通过 Plan9 与 sql_change_task/version2 接入 CLI、原生 HTTP 和 Console：`lume sql --file examples/stream-outer-join.sql`。新预览为 [8131](http://127.0.0.1:8131)，支持 Savepoint、保存并停止和恢复；新路径使用内部类型化变更日志，外部变更 Sink、Worker/Kafka/网络及长期回收继续推进。

[独立 Worker 变更 SQL](docs/worker-changes.md) 已通过 Worker25 接入默认完整计划布局，支持外连接、私有聚合、Savepoint/Stop/恢复和 Worker 故障后的有界自动重启。新预览为 [8141](http://127.0.0.1:8141)，两个独立 Worker 使用对应验收构建；后续持久协调和流水进展见下文，Kafka 和长期回收继续推进。验收汇总为 `test-results/worker-changes-summary.json`。

[变更 SQL 持久协调](docs/durable-changes.md) 已通过 Worker26 与 v4 作业/SQL 日志接入 `--durable-jobs`，Coordinator 重启后保留原 Job、控制意图和 SQL 会话/提交身份。新预览为 [8151](http://127.0.0.1:8151)，具备两个独立 Worker；外连接流 SQL 和单 Source 批聚合可通过 CLI 提交。验收汇总为 `test-results/durable-changes-summary.json`。

[独立 Source 与变更 Compute](docs/network-changes.md) 已通过 Worker27、原始 Arrow 通道和持久日志 v5 接入 `--pipeline --durable-jobs`。新预览为 [8161](http://127.0.0.1:8161)，具备三个独立 Worker，支持外连接与私有聚合的保存、停止、恢复和进程故障恢复；撤回目前在单个 Compute 内传播。验收汇总为 `test-results/network-changes-summary.json`，完整 P0–P7 继续推进。

## 保存点与恢复

服务默认将恢复点写到 `.lume/checkpoints`，可用 `start --data-dir <目录>` 指定根目录。默认保留最近 3 个周期 Checkpoint，可用 `--checkpoint-retain <数量>` 配置；手动保存点默认持续保留，可显式释放非最新 Savepoint/Stop，见 [手动保存点释放](docs/savepoint-disposal.md)。具备恢复上下文的文件输出使用本链专属暂存目录，恢复时清理未被决定引用的崩溃遗留，见 [文件 Sink 暂存](docs/file-sink-staging.md)。Console 的作业详情提供“恢复点”页签，可保存并停止，再从最新恢复点继续；作业列表也可以输入已保存的路径恢复。

```bash
./target/debug/lume sql --endpoint http://127.0.0.1:8081 --file examples/checkpointed-stream.sql
./target/debug/lume job status <job-id>
./target/debug/lume job savepoint <job-id>
./target/debug/lume job stop <job-id>

# 通过服务恢复，或省略 endpoint 在本地直接恢复。
./target/debug/lume job restore --from /absolute/path/checkpoint-00000000000000000001.json --endpoint http://127.0.0.1:8081
./target/debug/lume job restore --from /absolute/path/checkpoint-00000000000000000001.json
```

Savepoint/Stop/Cancel 与远程 Restore 返回独立 Operation；使用 --wait 等待完成，或通过 `lume operation status <id>` 查询。命令会输出用于安全重试的请求 key 与实例 ID，具体见 [控制操作](docs/control-operations.md)。完成的路径也可从作业详情查看。当前支持单任务与 v3 Source/Compute 两阶段恢复，同一恢复链需先停止原作业，只允许从最新恢复点继续；默认布局重启后需显式恢复；`--durable-jobs` 可重建同 Job 与控制 Operation，见 [持久控制](docs/durable-controls.md)。具体边界见 [进度文档](docs/progress.md)。

## 验证

交付前的完整本地验证由 `scripts/verify_all.py` 分层驱动（static / standard / kafka / flink /
browser），逐套件记录到 `test-results/verify-all.jsonl`，并汇总为
`test-results/verify-all-summary.json`；矩阵、依赖与验收脚本修复记录见
[本地完整验证](docs/verification.md)。

```bash
python3 scripts/verify_all.py --list   # 查看矩阵
python3 scripts/verify_all.py          # 全部层（需要 Docker、Java 21/Maven、Playwright）
python3 scripts/verify_all.py --tier smoke  # 快速核心回归（约 10 分钟）
python3 scripts/verify_all.py --tier static --tier standard

# 本地性能基线（release 构建；写入 test-results/perf-baseline.json）
make bench
```

下面保留各专项脚本的直接运行方式：

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
python3 scripts/check_architecture.py
python3 scripts/acceptance.py
python3 scripts/recovery_acceptance.py
python3 scripts/disk_state_acceptance.py
python3 scripts/retention_acceptance.py
python3 scripts/control_acceptance.py
python3 scripts/durable_controls_acceptance.py
python3 scripts/durable_controls_browser.py
python3 scripts/sql_journal_acceptance.py
python3 scripts/sql_journal_browser.py
python3 scripts/cluster_acceptance.py
python3 scripts/pipeline_acceptance.py
python3 scripts/barrier_acceptance.py
python3 scripts/input_gate_acceptance.py
python3 scripts/flink_input_gate_acceptance.py
python3 scripts/cumulate_acceptance.py
python3 scripts/flink_cumulate_acceptance.py
LUME_KAFKA_CUMULATE=1 python3 scripts/kafka_acceptance.py
python3 scripts/cumulate_browser.py
python3 scripts/interval_acceptance.py
python3 scripts/flink_interval_acceptance.py
LUME_KAFKA_CUMULATE=1 LUME_KAFKA_INTERVAL=1 python3 scripts/kafka_acceptance.py
python3 scripts/interval_browser.py
python3 scripts/stream_union_acceptance.py
python3 scripts/multi_source_network_acceptance.py
python3 scripts/network_checkpoint_compatibility.py
python3 scripts/network_control_recovery.py
python3 scripts/relational_time_acceptance.py
python3 scripts/flink_relational_time_acceptance.py
LUME_KAFKA_REL_TIME=1 python3 scripts/kafka_acceptance.py
python3 scripts/relational_time_browser.py
python3 scripts/batch_relational_time_acceptance.py
python3 scripts/flink_batch_relational_time_acceptance.py
LUME_KAFKA_BATCH_REL_TIME=1 python3 scripts/kafka_acceptance.py
python3 scripts/batch_relational_time_browser.py
python3 scripts/stream_join_acceptance.py
python3 scripts/flink_stream_join_acceptance.py
LUME_KAFKA_STREAM_JOIN=1 python3 scripts/kafka_acceptance.py
python3 scripts/stream_join_browser.py
python3 scripts/flink_stream_union_acceptance.py
LUME_KAFKA_STREAM_UNION=1 python3 scripts/kafka_acceptance.py
python3 scripts/stream_union_browser.py
LUME_MULTI_SOURCE_BROWSER=1 python3 scripts/stream_union_browser.py
python3 scripts/restart_acceptance.py
python3 scripts/sort_acceptance.py
python3 scripts/batch_acceptance.py
python3 scripts/batch_coordinator_acceptance.py
python3 scripts/hash_shuffle_acceptance.py
python3 scripts/parallel_batch_acceptance.py
python3 scripts/automatic_batch_acceptance.py
python3 scripts/join_acceptance.py
python3 scripts/worker_join_acceptance.py
python3 scripts/relational_batch_acceptance.py
python3 scripts/parallel_join_acceptance.py
python3 scripts/broadcast_join_acceptance.py
LUME_JOIN_BROADCAST=1 LUME_JOIN_PARALLEL=4 python3 scripts/flink_join_acceptance.py
LUME_KAFKA_JOIN_BROADCAST=1 LUME_KAFKA_JOIN_PARALLEL=4 python3 scripts/kafka_acceptance.py
LUME_KAFKA_DISPOSAL=1 python3 scripts/kafka_acceptance.py
LUME_JOIN_PARALLEL=4 python3 scripts/flink_join_acceptance.py
LUME_KAFKA_JOIN_PARALLEL=4 python3 scripts/kafka_acceptance.py
python3 scripts/concurrent_relational_acceptance.py
LUME_JOIN_STAGES=1 python3 scripts/flink_join_acceptance.py
LUME_KAFKA_JOIN_STAGES=1 python3 scripts/kafka_acceptance.py
LUME_JOIN_REMOTE=1 python3 scripts/flink_join_acceptance.py
LUME_KAFKA_JOIN=1 python3 scripts/kafka_acceptance.py
python3 scripts/flink_join_acceptance.py
python3 scripts/coordinator_acceptance.py
python3 scripts/distinct_acceptance.py
python3 scripts/computed_acceptance.py
python3 scripts/browser_acceptance.py
python3 scripts/file_staging_acceptance.py
LUME_DISPOSAL_FAULTS=1 python3 scripts/disposal_acceptance.py
python3 scripts/disposal_browser.py
python3 scripts/keyed_disposal_acceptance.py

# 可选：真实 Flink 2.0.0 对照，需要 Java 17/21、Maven 和首次依赖下载。
python3 scripts/flink_expression_acceptance.py
python3 scripts/flink_sort_acceptance.py
python3 scripts/flink_distinct_acceptance.py
python3 scripts/flink_computed_acceptance.py

# 真实 Kafka 验收需要 Docker；会创建并清理隔离 broker。
cargo build --locked --workspace --bins --examples
python3 scripts/kafka_acceptance.py
LUME_KAFKA_PIPELINE=1 python3 scripts/kafka_acceptance.py
LUME_KAFKA_PIPELINE=1 LUME_KAFKA_RESTART=1 python3 scripts/kafka_acceptance.py
LUME_KAFKA_PIPELINE=1 LUME_KAFKA_COORDINATOR=1 python3 scripts/kafka_acceptance.py
LUME_KAFKA_BATCH=1 python3 scripts/kafka_acceptance.py
LUME_KAFKA_BATCH=1 LUME_KAFKA_HASH=1 python3 scripts/kafka_acceptance.py
LUME_KAFKA_BATCH=1 LUME_KAFKA_HASH=1 LUME_KAFKA_PARALLEL=1 python3 scripts/kafka_acceptance.py
LUME_KAFKA_BATCH=1 LUME_KAFKA_HASH=1 LUME_KAFKA_PARALLEL=1 LUME_KAFKA_AUTO=1 python3 scripts/kafka_acceptance.py
LUME_KAFKA_PIPELINE=1 LUME_KAFKA_COMPUTED=1 python3 scripts/kafka_acceptance.py

# 浏览器测试连接已启动的服务。
cd web/lume-console
npx playwright test
```

上述验收脚本会启动并关闭自己的随机端口服务；恢复验收还会实际强制终止并重启引擎。浏览器测试首次使用时可执行 `npx playwright install chromium` 安装测试浏览器。截图和 HTTP 验收报告输出到项目根目录的 test-results。

## 设计

- [完整计划/v3 作业持久恢复](docs/coordinator-recovery.md)
- [批作业 Coordinator 持久恢复](docs/batch-coordinator-recovery.md)
- [整体架构与流批执行](docs/architecture.md)
- [变更 Stage 与 RowOp 组件](docs/change-stages.md)
- [多 Stage 全局 SQL 决定组件](docs/global-change-stages.md)
- [混合输入 Compute 执行器](docs/mixed-stage-compute.md)
- [跨 Worker 多 Source 实施](docs/multi-source-network.md)
- [SQL 兼容与完整示例](docs/sql-compatibility.md)
- [表达式类型与固定 Flink 版本对照](docs/sql-expression-types.md)
- [Console 与原生 API](docs/console-and-api.md)
- [Kafka Source、流批边界与恢复](docs/kafka.md)
- [Kafka Sink 事务输出与配置示例](docs/kafka-sink.md)
- [在线状态后端与磁盘快照](docs/state-backends.md)
- [恢复点生命周期、保留与回收](docs/checkpoint-lifecycle.md)
- [手动保存点释放与持久回执](docs/savepoint-disposal.md)
- [文件 Sink 暂存归属与崩溃清理](docs/file-sink-staging.md)
- [原生控制 Operation、幂等请求与重试](docs/control-operations.md)
- [控制操作的跨 Coordinator 持久化](docs/durable-controls.md)
- [SQL 会话与脚本提交的持久恢复](docs/sql-journal.md)
- [独立 Coordinator/Worker 与部署协议](docs/cluster-runtime.md)
- [跨 Worker Arrow Exchange、字节额度与流水执行](docs/pipeline-runtime.md)
- [两阶段 Barrier、Checkpoint 与恢复](docs/aligned-checkpoints.md)
- [流作业自动重启、次数与故障验收](docs/automatic-restart.md)
- [批 ORDER BY、外部排序与有序结果对照](docs/batch-sort.md)
- [阻塞 Shuffle、批 Stage 调度与分区重算](docs/batch-stages.md)
- [批 SELECT DISTINCT、外存去重与 Flink 对照](docs/batch-distinct.md)
- [计算列、物理列、派生 Watermark 与恢复](docs/computed-columns.md)
- [实施路线与验收](docs/implementation-plan.md)
- [本地性能基线](docs/performance.md)
- [Flink 2.0 固定基线](docs/flink-baseline.json)

Hash 批集合使用 `--batch-stages --batch-partitions 4 --batch-hash-key bucket`，单消费者读取全部分区；启动、SQL 示例、恢复及边界见 [Hash 分区集合](docs/hash-partition-sets.md)。

增加 `--batch-parallelism 2` 后，Hash 集合由独立分区任务分波并行计算，再由一个 Finalize 完成全局操作与输出提交；完整命令、语义分解和持久结果恢复见 [多分区批计算](docs/parallel-batch.md)。

批布局也可仅用 SQL `SET 'parallelism.default'='4'` 自动推导路由和任务图，无需手填键；启动方式与完整示例见 [SQL 自动批并行与 DAG](docs/automatic-batch.md)。

有界批集合运算示例：`./target/debug/lume sql --file examples/union-batch.sql`。真实故障、固定 Flink 2.0 与 Kafka 验收命令见 [UNION](docs/union.md)。

有界批 [WITH / CTE](docs/cte.md) 已支持声明顺序、嵌套作用域、列名列表与现有关系执行/恢复：`./target/debug/lume sql --file examples/cte-batch.sql`。重复绑定已支持 [共享生产者与 DAG](docs/shared-cte.md)，无状态流式 CTE 另见 [关系事件时间](docs/relational-time.md)，共享流生产者与状态分支仍待实现。

共享执行示例：`./target/debug/lume sql --file examples/shared-cte-batch.sql`。重复引用复用一次生产结果，跨 Worker 需要 v16；数据重复性仍按 UNION ALL/JOIN 等 SQL 语义保留。

有界批 [USING / NATURAL Join](docs/using-join.md) 已开放：`./target/debug/lume sql --file examples/using-join-batch.sql`。合并键与限定原始列分开绑定，复用已有 Worker 与恢复格式。

[SQL 会话生命周期](docs/sql-session-lifecycle.md) 已支持 `lume session status/close`、可配置空闲过期和 Console 关闭/新建；关闭会话后已提交作业继续运行，原 SQL 回执仍可核对。

有界批根查询已支持 [完整行分区并行 DISTINCT](docs/parallel-distinct.md)：`./target/debug/lume sql --endpoint http://127.0.0.1:8101 --file examples/parallel-distinct-batch.sql`。需要 v17 Worker 与批 Stage 布局，最终排序、LIMIT 和输出只在统一 Finalize 执行。

[物理 EXPLAIN](docs/physical-explain.md) 现可依据部署布局查看任务、分区和交换：`./target/debug/lume explain --endpoint http://127.0.0.1:8101 --file examples/parallel-distinct-batch.sql`。Console 支持逻辑/物理切换，规划不读取输入、不创建作业。


[独立 Worker 关系变更 Stage](docs/worker-stages.md) 通过显式 `--change-stages` 将原始 Source、私有聚合、外连接与根聚合部署到独立 Worker，Compute 之间直接传输 RowOp。示例为 `examples/stream-change-stages.sql`；默认布局支持全局 Savepoint、Stop 与显式恢复；持久协调和自动重启后续见下一专项，状态分区仍需实现。SQL 是唯一 Flink 兼容面，Console 和 REST 使用 Lume 原生协议。


[多 Stage 持久协调](docs/durable-change-stages.md) 后续通过 `--change-stages --durable-jobs` 开放作业日志6/SQL注册表5、同Job Coordinator重启恢复与有界整图自动重启。新预览为 [8181](http://127.0.0.1:8181)；Worker29、Arrow21/RowOp28和全局SQL快照1保持原契约，状态分区、跨机器状态/HA和完整SQL仍需实现。
