# Hash 分区集合与批执行

已有 `--batch-stages` 在单 Forward 分区之外新增可选的 Hash 分区集合。一个 Source 固定原输入后生产 2 至 32 个分区，封存完整集合并释放槽，再由一个 Compute 消费全部分区，执行原 SQL 的聚合、排序和 Sink 提交。

本页描述默认 `--batch-parallelism 1` 的多分区数据格式、路由和单消费者执行。增加 `--batch-parallelism 2` 可启用 [多 Compute 与统一 Finalize](parallel-batch.md)。两种模式都没有多生产者输入、Broadcast 或流式多通道 Barrier。SQL `parallelism.default` 的执行支持仍为 1，不能把分区数量当作计算并行度。

## 启动

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082 \
  --slots 1 --memory-bytes 16777216
./target/debug/lume start --batch-stages --batch-partitions 4 \
  --batch-hash-key bucket --batch-retries 2 \
  --worker http://127.0.0.1:8082 --web-address 127.0.0.1:8102 \
  --data-dir .lume/hash-preview
./target/debug/lume sql --endpoint http://127.0.0.1:8102 \
  --file examples/hash-partitions.sql
```

`--batch-partitions 1` 且不指定 key 时沿用原 v5 Forward。Hash 模式同时指定分区数量与 `--batch-hash-key`；多个键用逗号分隔。键按 Source 逻辑 Schema 绑定，支持被当前计划保留的计算列；不存在或重复的键在作业准入前拒绝。部署仅选择支持 v8 和该计划计算列能力的 Worker。

本页只使用 Lume 原生 CLI、API 和 Worker 协议，Flink 兼容面仍为 SQL。Hash 算法不是 Flink 内部分区算法的兼容承诺。

## 语义与稳定路由

领域层的 `HashPartitioning` 固定版本、分区数量和有序键列索引，无 Arrow、HTTP 或存储依赖。路由 v1 使用 FNV-1a 64 位，前缀为 UTF-8 `lume-hash-v1`；对每个 `Value::key()` 编码，先加入长度的 8 字节小端整数，再加入编码的 UTF-8 字节，最终按分区数量取模。

该规则沿用当前分组身份，保留 NULL、类型标签、字符串字节长度、Decimal scale 及浮点位模式；不另外声明不同于当前计算内核的相等关系。分布式 Join、数值键规范化或新路由算法需独立版本与兼容规则，不能静默改变 v1。

相同键进入同一分区，每条输入只进入一个分区；重复记录保留。空分区也有合法封存文件。默认 Compute 按分区序号读取整个集合，因此 SQL 结果不依赖“每分区局部计算”假设。最终 ORDER BY、DISTINCT、LIMIT 和聚合仍由原完整 Compute 执行。

## 写入、读取和预算

首期使用两个有界阶段完成物化：复用已有 Source 边界协议生成临时 Forward 文件，再顺序读取该文件、按键路由 Arrow 批。第二遍不重新访问 Source，也不重新选择 Kafka 位点或文件清单；代价是额外一次磁盘读写和临时空间，尚未做直接单遍写入优化。

Source 的批预算使用 Task 设置的三分之一；路由保留输入批、当前分区复制与受限 IPC 缓冲，逐分区编码，最多 32 个 4 KiB 写缓冲。单 IPC 帧仍为 256 KiB，元数据为 64 KiB；集合元数据限制为 2 MiB。超限批或单行明确失败。这些边界不等于全进程 RSS 硬限制，统一内存管理仍需完善。

共享 `shuffle_io` 编码器保留原 LUMESHF1 数据帧，不改变旧 Forward 数据字节结构。各分区先写 pending 文件、同步并封存；全部成功后才发布 `set-<attempt>.json`。通用校验信封仍为 v1，集合 payload 使用独立版本 2，包含 Job、Attempt、Schema、路由、原 Source 结束位置、固定边界校验以及每个成员的名字、行数、帧数、字节和 SHA-256。

Compute 只读取协调器接受的生产 Attempt。集合校验拒绝外来身份、不同计划/Schema/路由、缺失或重复成员、行数溢出及总输入数不匹配。每次只打开一个分区，消费前校验整个文件，消费时继续验证帧顺序、边界、校验、Schema 与结束行数。

Final 保存原 Source 的完整结束位置，不把分区内游标当作恢复位点。当前仍不支持批中间 Checkpoint、Savepoint 或 Stop；最终提交协议沿用原实现。

## 调度、恢复与版本

Native Worker v8 承载 Hash 批部署及分区诊断；v5 保持 Forward-only。v6 retirement、v1/v3 控制、WirePlan v1 和 Checkpoint v4 不变。资源查询只读，不续租或 ACK。

批图当前写入 v3，校验覆盖原 Graph、Hash 规格与可选分区执行事实；显式读取旧 v1/v2，保留旧图原布局，首次修改升级，不改造旧作业的路由。新作业保存已绑定的列索引、分区数量和版本。重启 Coordinator 时更换 CLI 参数不会改变原作业的配置或重试上限。

| 故障 | 处理 |
| --- | --- |
| 分区集合尚未封存 | 不部署消费者，按原固定输入重新生产 |
| Compute 失败且集合仍完整 | 复用整个原集合，使用新 Compute Attempt |
| 任一分区丢失或损坏 | 使整个生产集合失效，按原输入边界重新生产 |
| 原输入同时丢失或变化 | 重算失败，不发布不完整结果 |
| Final 已持久化 | 协调原提交，不重新生产或计算 |
| Cancel | 终止当前 Stage 并清理集合；已决定 Final 仍先协调 |

成功和取消沿用有写锁保护的 Shuffle 回收，覆盖新集合、成员文件和临时 Forward 产物。失败产物保留用于诊断；默认单消费者重试仍读取完整集合；多 Compute 模式能保留健康中间结果并独立补算。空间配额与手动释放尚未实现。

Console 的 Hash 分区表展示实际生产统计、路由版本与消费者数量；回收后保留的字节数是历史记录。详细分区统计仍驻留当前 Coordinator，终态重启后不会伪造这些统计；持久日志保留配置及原 Job/结果。

## 验收

```bash
cargo test --workspace
python3 scripts/hash_shuffle_acceptance.py
LUME_KAFKA_BATCH=1 LUME_KAFKA_HASH=1 python3 scripts/kafka_acceptance.py
```

Rust 测试覆盖路由 golden vectors、NULL/Unicode/Decimal/重复记录、空分区、固定边界、损坏/路由冲突、取消后不封存、v1 批图迁移及配置校验。真实单槽 Worker 套件使用 8192 条宽记录、4 MiB Task 设置和超过该设置的数据集合，验证精确分组与 Decimal 总和、文件后来新增不进入本批、分区丢失/损坏重算、Coordinator 原配置恢复、实际 Worker Final 故障、取消及原 Source 丢失。另验证旧 Worker 能力缺失时不准入作业、真实 Console，以及文档 CLI/SQL 示例（8192 行、8 个精确分组），共 9 组。

Kafka 扩展在原 Forward 套件之外使用四路 Hash：固定两分区输入 0..10、重算期间新增消息排除、实际 Worker 在决定/提交后 SIGKILL，Final 重放后检查恰好 20 条唯一 read_committed 输出。该证据范围仍为单消费者。

报告：`test-results/hash-shuffle-acceptance.json`、`test-results/kafka-hash-acceptance.json`；截图：`test-results/console-hash-shuffle.png`。多 Compute 子任务与中间结果/全局提交见 [并行批计算](parallel-batch.md)；通用 DAG 及多输入对齐仍需继续实现。
