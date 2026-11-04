# Kafka Sink 的提交与恢复

当前 Kafka Sink 支持单机追加 JSON 输出，默认 at-least-once；显式 exactly-once 使用本地持久日志和 Kafka 事务提交标记。恢复依赖原恢复链、待提交日志和 broker 元数据保留，消费端须使用 read_committed。该能力不包含 Upsert、CDC、多 Worker 或多 Sink 原子提交。

## SQL 与运行入口

```sql
SET 'execution.runtime-mode' = 'batch';

CREATE TABLE output (id BIGINT) WITH (
    'connector' = 'kafka',
    'topic' = 'lume-output',
    'properties.bootstrap.servers' = 'localhost:9092',
    'format' = 'json',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = 'lume-example',
    'lume.kafka.commit-marker-topic' = 'lume-commits'
);

INSERT INTO output SELECT id FROM (VALUES (1), (2), (3)) AS t(id);
```

本地 broker 需预先创建输出主题和单分区的提交标记主题：

```bash
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lume-output --partitions 2 --replication-factor 1
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic lume-commits --partitions 1 --replication-factor 1 --config cleanup.policy=compact
lume sql --file <SQL文件>
```

输出主题使用 cleanup.policy=delete，标记主题必须是 compact，不能包含 delete，且不能与输出主题相同。引擎读取配置并校验，不自动修改主题。需要对应的主题配置查询、读写和事务权限。

流模式还需设置 execution.checkpointing.interval，并通过启用持久化恢复目录的 CLI 或服务运行。批模式在最终提交时发布，不要求周期性 Checkpoint。默认 at-least-once 无需事务前缀和标记主题；Checkpoint 和最终成功前会检查发送 ACK，失败重放允许重复。none 模式尚未开放。

`sink.delivery-guarantee` 与 `sink.transactional-id-prefix` 沿用参考连接器名称；`lume.kafka.commit-marker-topic` 是 Lume 原生扩展。Java 连接器协议与状态不兼容，没有该扩展的 exactly-once 配置会明确报错。更新聚合不能直接写入当前追加 Sink，应使用最终窗口结果或批模式。

完整 Kafka 流批脚本见 examples/kafka-orders-stream.sql 和 kafka-orders-batch.sql；Source 边界、格式与时间限制见 [Kafka Source](kafka.md)。

## 持久提交协议

每条恢复链生成并持久化随机 Identity，固定 broker cluster ID、输出与标记主题、输出分区集合和事务 ID。标记日志包含 Identity 的 genesis 指纹，防止恢复时把删除后重建的空标记主题当作“尚未提交”。

1. 算子结果序列化为 JSON，写入当前 Epoch 的本地暂存日志；此时尚不向 Kafka 写出数据。
2. 在一致性切面关闭并 fsync 日志，生成不可变日志、SHA-256、大小与记录数。
3. 持久化完整快照和提交决定，包含日志句柄、Source 位置、状态与时间进度。
4. 在 Kafka 开始事务，将日志数据发送到固定输出分区，并写入相同事务的 Epoch 提交标记。
5. 收齐发送 ACK 后提交 Kafka 事务；成功后才对应用服务报告 Checkpoint 完成。
6. 开始下一个日志 Epoch，复用当前事务生产者，不反复初始化和扫描标记日志。

每个 Epoch 的标记包含恢复链、Epoch、日志校验和及记录数的指纹。Kafka JSON 的整数和 Decimal 使用数字编码，保留 BIGINT 与 Decimal 精度；不将它们转成浮点数或字符串。时间按当前支持的 Timestamp 文本编码。输出无 Key，按固定分区集合轮询分配。

## 不确定提交的恢复

客户端的 init_transactions 会隔离旧生产者，并中止其遗留的开放事务；它不提供旧事务的直接续写能力。[rdkafka 事务接口](https://docs.rs/rdkafka/0.39.0/rdkafka/producer/trait.Producer.html#tymethod.init_transactions)。Lume 采用以下恢复过程：

```text
获得恢复链写入锁
 → 校验 broker、主题配置与分区
 → 初始化相同事务 ID，隔离旧实例
 → 固定标记日志读取边界，以 read_committed 读取
 → 检查 genesis 与当前 Epoch 的指纹
    ├─ 已提交且指纹相同：确认原决定，不重发数据
    ├─ 确认没有标记：校验本地日志，再用新事务完成原决定
    └─ 标记冲突、genesis 丢失或边界无法确认：失败，保留恢复材料
 → 恢复 Source、状态与时间，继续执行
```

一次空轮询或低于固定读取边界的 EOF 不能证明标记不存在。读取被其他开放事务阻塞或超过预算时返回未解决错误，不能猜测后重发。已确认提交的日志可以缺失，恢复不需要再次读取它；尚未提交的日志缺失、大小变化或校验失败则拒绝恢复。

| 强制终止位置 | 恢复行为 | read_committed 结果 |
| --- | --- | --- |
| 决定已持久化，Kafka 尚未写入 | 从日志发布原 Epoch | 每条记录一次 |
| 数据和标记已发送，事务尚未提交 | 隔离并中止旧事务，重发完整日志 | 旧事务不可见，新事务一次 |
| Kafka 已提交，完成确认丢失 | 识别已有标记，跳过发送 | 不产生额外行 |
| 未提交日志被损坏 | 校验失败 | 不发布损坏日志 |
| 标记主题被删除并重建 | genesis 校验失败 | 不重复发布已可见行 |

终态快照也执行相同的提交协调，不能因为作业已处理完输入就跳过外部提交。

## 边界与后续工作

- 当前每个作业只有一个 Sink writer 和一条恢复链，运行于完整单任务或 v3 Source/Compute 两阶段布局，均依赖共享本地恢复目录。OS 文件锁限制并发写入；分布式 fencing、重分区与跨 Sink 原子可见性仍未实现。
- 当前恢复点 payload v4 保存原生后端配置、可选外部状态文件和 File/Kafka 提交句柄；v1–v3 通过显式迁移读取，计划与兼容配置仍使用冻结的 Wire DTO。
- 需要保留恢复目录和标记主题。标记记录属于引擎协议，不能被其他写入者覆盖或删除；输出数据的保留期限仍由 broker 管理。当前不验证输出 Topic ID，不支持删除后重建输出主题的恢复。
- 单条输出 JSON 上限 1 MiB，单 Epoch 日志上限 256 MiB；标记扫描上限 100 万条或 64 MiB，超限明确失败。生产者队列配置为 2 MiB，统一 Worker 内存预算仍需完善。
- 已有随周期恢复点保留策略执行的本地无引用日志回收；已有 [非最新手动点释放](savepoint-disposal.md) 和 [文件 Sink 专属暂存清理](file-sink-staging.md)；旧版无归属 pending、标记索引、更多连接器配置、TLS/SASL、gzip/Zstd、Key/Upsert 仍需推进；Coordinator 持久恢复仅限 [已开放布局](coordinator-recovery.md)；不将单机事务验收外推为这些能力已完成。

## 验收

`python3 scripts/kafka_acceptance.py` 使用固定官方 broker 镜像，真实 SIGKILL 三个提交阶段的进程，再通过独立 Lume 服务恢复。每个案例检查 40 条唯一可见记录和精确金额总和，并重放终态快照验证幂等；另检查日志损坏、已提交日志缺失、错误保留策略与标记主题重建。报告为 test-results/kafka-acceptance.json。

`LUME_KAFKA_PIPELINE=1 python3 scripts/kafka_acceptance.py` 将恢复与后续 SQL 验证运行在真实 Source/Compute 双 Worker 图上，报告为 test-results/kafka-barrier-acceptance.json。三个 SIGKILL 切点由同一本地内核故障发生器生成；不将其称为多输入或自动恢复验收。
