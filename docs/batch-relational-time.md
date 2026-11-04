# 关系窗口的分布式批 Stage

状态：实现，验收记录见文末。SQL 仍以 Flink 2.0.0 为基线，REST 使用 Lume 原生 API。完整 P0–P7 尚未完成。

## 运行方式

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 1
./target/debug/lume worker --rpc-address 127.0.0.1:8083 --slots 1
./target/debug/lume start --batch-stages --batch-retries 2 \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --data-dir .lume/batch-window --web-address 127.0.0.1:8101
./target/debug/lume explain --endpoint http://127.0.0.1:8101 --file examples/relational-window-stages.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8101 --file examples/relational-window-stages.sql
```

示例使用两个有界测试 Source，各产生 20 行。两个来源各有两个 10 秒窗口，COUNT=10，SUM 分别为 55 和 155，共四行。流模式对应 `examples/relational-window-stream.sql`，共享同一关系和窗口语义。

支持关系输入之上的 TUMBLE、HOP、CUMULATE，包含投影、过滤、UNION ALL、批共享 CTE 及已支持的有界 Join。批窗口使用普通 TIMESTAMP(0..3)，无需 Watermark；窗口聚合仍要求按 window_start、window_end 分组。SQL `parallelism.default` 为 1..32，`--batch-broadcast` 沿用显式 Join 布局策略。

## 计划与执行

核心 `RelBatchPlan` 校验窗口根的输入为关系 Schema 加三个非空毫秒时间字段，但 DAG 边只传递原始关系行。虚拟窗口字段在计算时生成，不能写入上游物化端口冒充 Source 字段。

普通窗口根在最终计算阶段进行窗口分配、过滤、聚合和输出。根 DISTINCT 在窗口计算后增加独立 Kernel → 全行 Hash Exchange → Partition Distinct → Gather，再由唯一 Finalize 排序、截断和提交。前置 Join 可并行，窗口状态仍由一个计算任务持有；并行去重不表示已实现窗口状态分片。

无状态分支和 Source 先封存私有产物，调度器按依赖及 Worker 槽位启动后继。一个 Worker 的一个槽可以顺序完成。批共享 CTE 保持一个生产者和多个消费者，原始输入行数按物理 Source 计数，不因引用次数增加。

## 版本与恢复

| 契约 | 版本 | 作用 |
| --- | --- | --- |
| SQL 关系窗口计划 | Plan7 | 复用已验证的窗口规格及树/共享输入注册表 |
| 批 Stage 准入 | Worker23 / profile7 | 显式 action、逻辑并行度、Hash/Broadcast 与并行 DISTINCT 策略 |
| 私有物化与指纹 | 7 | 区分窗口图，核对输入端口、Schema、Source 切面及布局 |
| 持久批图日志 | 11 | 保存原计划、已接受产物、部署身份、重试预算和布局 |
| 最终决定 | CPF11 | 沿用既有有界关系窗口的 Final 格式 |

Worker22 仅声明完整任务/流式窗口能力，不会被当作支持批窗口 Stage。新 Worker 的 v12–v22 路由和旧 profile 不变。新准入在打开 Source 和增加任务计数前拒绝版本、profile、并行度、Plan、恢复动作和端口错误。

已封存但未上报的结果可被采用；损坏产物触发依赖重算。Source 初始切面先持久化，文件清单和 Kafka 起止位点在重算时固定，新到输入不进入原批作业。

Finalize 记录提交决定后才能发布外部输出。决定或提交回执丢失时，只协调原决定，即使重试预算为零也不重跑输入。Final 恢复不依赖 Source 或私有关系产物。Coordinator 重启保留同一 Job、原预算和原布局；启动时先将新批图日志分发给关系日志读取器，未知版本不能被忽略。

## 本地验收

```bash
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/batch_relational_time_acceptance.py
python3 scripts/flink_batch_relational_time_acceptance.py
LUME_KAFKA_BATCH_REL_TIME=1 python3 scripts/kafka_acceptance.py
python3 scripts/batch_relational_time_browser.py
```

固定 Flink 案例包括既有 17 项时间投影/UNION/三类窗口，加 6 项批 Join、共享 Join、原始窗口去重、聚合去重、HAVING/ORDER/LIMIT 和空时间输入。单槽、Hash、Broadcast 三布局分别核对列名、类型、nullable 和结果多重集。参考输出绑定 Java 源码、类文件、依赖 JAR 与输入数据摘要。

真实进程验证单槽、多 Worker、三种窗口、共享/非共享计数、输入不扩边界的损坏重算、未上报结果采用、Coordinator SIGKILL、零预算的最终决定/提交故障、重复 Final 恢复、旧 Worker 能力拒绝和旧 Coordinator 的日志版本拒绝。Kafka 单独验证两 Source/四分区的固定边界和 read_committed 精确输出。Console 显示真实 Stage/PID、结果与窄屏图。

具体通过范围、构建摘要和日志由 `test-results/batch-rel-time-summary.json` 汇总，不据此宣称完整 SQL、分片流窗口、HA 或跨机器存储已经完成。
