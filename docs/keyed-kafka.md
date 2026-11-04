# 分区状态 SQL 的 Kafka Source

在 Worker32 的 `--keyed-stages` 布局中，Kafka JSON Source 现在通过 raw33 接入独立 Source、Stage 宿主和 Key Group Owner。添加 `--durable-jobs` 后使用已有作业8/SQL7的持久管理，支持同 Job 的 Coordinator 启动恢复、有限次数自动重启，以及显式修改并行度恢复。SQL 方言保持固定 Flink 2.0.0；REST、Worker 和数据协议均为 Lume 原生。

本轮覆盖 Plan9 的无时间变更关系，不能据此宣称完整 SQL 或 P0–P7 已完成。原文件/datagen 的 raw21 和全局决定 v1 保留原编码。

## 运行

先按 [持久分区 SQL](durable-keyed.md) 启动四个 Worker 与 Coordinator。使用同一批新构建的 Worker；原始 raw21-only Worker32 可以继续执行文件作业，但不能准入 Kafka 作业。Kafka 准入检查整个 Worker 池的能力，先于资源票据和输入打开。

创建 `lume_a`、`lume_b` 两个 Kafka topic，写入 JSON，例如 `{"id":1}`。运行 [示例脚本](../examples/keyed-kafka.sql)：

```bash
./target/debug/lume sql --endpoint http://127.0.0.1:8211 \
  --file examples/keyed-kafka.sql
```

示例 Broker 为 `127.0.0.1:9092`，按实际地址修改 SQL。默认持续订阅；增加 `'scan.bounded.mode'='latest-offset'` 会固定该 Source 的分区集合与终止 offset，并在到达边界后结束。两侧均有界时，该流作业在最终提交后成功退出。阻塞批模式继续使用其独立批布局，不由 `--keyed-stages` 自动承载。

该示例要求上述远程分区布局。执行计划也使用 `lume explain --endpoint http://127.0.0.1:8211 --file examples/keyed-kafka.sql`；不带 endpoint 的本地完整任务仍明确拒绝该 Kafka 变更关系。

Console 可以展示实际 Source/宿主/Owner、Kafka 分区下一读取位点和固定终止位点，执行 Savepoint、保存并停止及指定并行度恢复。恢复读的是已保存位置，不重新应用 `latest-offset` 选取起点。

## 位点与一致性

每个 SQL 原始输入叶子当前由一个 Source 任务读取其全部 Kafka 分区。SQL 并行度控制状态 Owner，尚未实现 Kafka Split 在多个 Source 实例间分配。分区向量按 partition 排序，保存 cluster、topic、next offset、可选 stop offset，以及读取器已有的分区时间进度。当前 Plan9 不开放事件时间/窗口，回执中的关系时间属性为空。

SQL 行数与 Kafka offset 分别计数。事务控制记录、已中止事务和空闲读取都可能推进 offset 而不产生 SQL 行；raw33 的 Progress 也会传递位点。分片数据批只有在批尾完整交付后才能接受新的位点，重放不重复推进输入门控。

全局决定 v2 在每个 Stage 宿主的准备结果中增加 `source_cuts`，记录它实际收到的原始 Source 切面。没有原始 Source 输入的宿主也必须回报空向量。提交与恢复逐项核对它和 Source 自己的准备结果，包括全分区 offset、逻辑行数和 EOF；总行数相同不能替代位点一致。

恢复已结束的 Source 时，先送达并确认 End，再处理新快照命令，确保排队的 Stop 不会将 EOF 倒退为活跃状态。另一侧仍活跃时，已结束侧保持原有固定分区和终止位置。

## 契约与历史兼容

| 契约 | 文件/datagen | 含 Kafka 的作业 |
| --- | --- | --- |
| Worker 准入与任务 | Worker32 | Worker32，加能力协商 |
| 原始数据 | raw21 | raw33，按通道严格校验版本 |
| 宿主与 Owner 数据 | RowOp28 / Hash31 | 保持 RowOp28 / Hash31 |
| 全局决定 payload | version1 | version2，必须具备宿主切面回执 |
| 部署扩展 | 省略 `source_protocol` | 显式 `source_protocol:33` |
| 持久作业和 SQL 日志 | 作业8 / SQL7 | 保持作业8 / SQL7 |

Kafka Worker 要求 `raw_data_protocols` 包含33、`kafka_partition_cuts:2`、`snapshot_versions` 包含2。旧的单值 `snapshot_version:1` 保留用于基础文件能力；不能据此推断 Kafka 支持。外部 manifest 与 release 容器保持 version1，内部决定的 version2 是新的执行契约，旧读取器拒绝它。

没有回执的 Kafka 决定 v1 仅允许离线读取元数据供诊断，不能准入新恢复、Worker 导入或释放。带回执但自称 v1 的决定直接拒绝。已有经过验收的文件 v1 决定继续恢复，未增加空字段改变其摘要。

Source 预留在原始通道预算之外增加读取器预算和8 MiB，用于并存的输入行、Arrow 批、librdkafka 队列和解码开销。这是准入预算，不能作为完整进程 RSS 的性能承诺。

## 本地验收与范围

真实 Broker 验收脚本为 `scripts/keyed_kafka_acceptance.py`：有界 read_committed/事务空洞、无行 offset 推进、动态增加分区、P3→P5 恢复、同 Job Coordinator/Worker 强杀恢复、latest 起点冻结，以及有界/无界输入混合的部分 EOF 恢复。生产者记录真实 delivery offset 与事务可见性，用每个已提交切面筛选实际输入，再核对物理 RowOp、多重集与公开位点。

`scripts/keyed_kafka_witness.py` 对真实快照的副本重算 envelope 摘要，核对 Source/宿主向量篡改、缺失、重复、版本混用，以及旧 v1 只读语义。`scripts/keyed_kafka_interop.py` 使用冻结的历史 Worker 验证文件正例与 Kafka 的准入前拒绝。Console 验收和固定 Flink 对照分别由 `scripts/keyed_kafka_browser.py` 与 `scripts/keyed_kafka_flink.py` 执行，最终证据由 `test-results/keyed-kafka-summary.json` 汇总。

本轮本地记录：441 项 Rust、严格 Clippy 和架构检查通过；5 组 Broker 链路、7 组回执检查、2 组历史 Worker 互操作和1组 Console 流程通过。19 个已释放决定的357份状态产物完成校验，并与固定 Flink 2.0.0 做了38次流/批切面对照。验收构建为 `a28e593df52a58c911c8b507ab341cce1cd592aab30fb4bbae0ffa8f311b4c66`；测试自有进程、资源预留与 Broker 已退出/清理，历史预览和历史验收结果保持独立。

外部变更 Sink、通用 Upsert/CDC、Kafka Source 并行 Split、时间/窗口、topic 删除重建、跨机器状态/HA、快照长期回收与自动成本规划继续实现。内部变更日志提交不代表外部系统已获得端到端 Exactly Once。
