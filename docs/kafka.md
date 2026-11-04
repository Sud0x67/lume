# Kafka Source、Sink 与本地恢复

当前实现支持 Kafka Source、追加 JSON Sink、分区 offset 恢复，以及基于本地日志和提交标记的 Kafka 事务输出。可以运行于单任务布局或单 Source/Compute 双 Worker 图，后者通过 v3 Barrier 显式恢复，见 [一致切面](aligned-checkpoints.md)。[Kafka Sink 提交与恢复](kafka-sink.md) 说明 exactly-once 的配置、保证与边界。Upsert/CDC、分区到多个 Source Task 的分配和多 Sink 原子提交尚未实现。

[Worker32 分区 SQL](keyed-kafka.md) 的 Kafka Source 使用独立 raw33 和全局决定 v2，支持多 Source/Stage/Owner 切面、位点回执及持久恢复；该布局的外部变更 Sink 尚未开放，不能直接套用本文追加 Sink 的保证。

## 参考与实现

配置参考 Flink Kafka Connector `v4.0.0`，固定提交 `681e686a4c9865301de0652e7fc7388f662f5a65`；其 POM 使用 Flink 2.0.0。[连接器配置源码](https://github.com/apache/flink-connector-kafka/blob/681e686a4c9865301de0652e7fc7388f662f5a65/flink-connector-kafka/src/main/java/org/apache/flink/streaming/connectors/kafka/table/KafkaConnectorOptions.java)、[版本声明](https://github.com/apache/flink-connector-kafka/blob/681e686a4c9865301de0652e7fc7388f662f5a65/pom.xml)。尚未完成与 Java 连接器的差分验证。

Rust 适配器使用 rdkafka 0.39.0 与 librdkafka 2.12.1，依赖版本记录于 Cargo.lock。原生库从随 crate 提供的源码编译，需要 C/C++ 编译工具与 make；当前构建不启用 TLS、SASL、gzip 和 Zstd 支持。JSON 单记录上限为 1 MiB，客户端预取队列按 2 MiB 配置；统一 Worker 内存预算仍需扩展到连接器缓存。

应用层解析并校验 SQL 属性，不依赖 Kafka 客户端。引擎适配器负责元数据、分区赋值、拉取和 JSON 解码。HTTP 与 Console 通过应用用例查询作业和恢复点，不直接调用 Kafka。

## 支持的 SQL 属性

| 属性 | 当前契约 |
| --- | --- |
| connector | kafka |
| topic | 一个明确的主题名 |
| properties.bootstrap.servers | 必填 broker 地址 |
| format | json；不接收 CDC 与 tombstone |
| scan.startup.mode | earliest-offset、latest-offset、group-offsets、specific-offsets；默认 group-offsets |
| properties.group.id | group-offsets 必填；初次运行可读取已有 group offset |
| properties.auto.offset.reset | earliest、latest、none；缺失或过期 group offset 的回退，默认 none |
| scan.startup.specific-offsets | partition:0,offset:42;partition:1,offset:300 |
| scan.bounded.mode | unbounded、latest-offset、specific-offsets；默认 unbounded |
| scan.bounded.specific-offsets | 与起点相同的分区格式，结束 offset 不包含在输入中 |
| properties.isolation.level | read_committed 或 read_uncommitted，默认 read_uncommitted |
| scan.topic-partition-discovery.interval | 默认 5 min；0 关闭发现；仅无界输入持续发现新分区 |
| sink.delivery-guarantee | at-least-once（默认）、exactly-once |
| sink.transactional-id-prefix | exactly-once 必填的事务前缀 |
| lume.kafka.commit-marker-topic | exactly-once 必填的 Lume 扩展，单分区、compact 保留的提交标记主题 |

当前 specific-offsets 要求覆盖主题的所有初始分区，尚不支持 Flink 的部分分区边界行为。timestamp 启动、按 group/timestamp 结束、正则与多主题、Metadata 列、key/value format、外部 group offset 提交和其他客户端属性尚未开放；提交前明确报错。不会接受后忽略属性。

Lume 显式分配本任务的所有分区，不使用 broker group rebalance 分配本地 Task。关闭客户端自动提交和自动保存 offset；已有恢复点优先于 startup/group 设置。当前不会将恢复点提交回 broker group，重新提交一个全新作业也不会自动继承旧 Lume 恢复链。

## 流与批运行

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '5 s';

CREATE TABLE orders (
    id BIGINT,
    amount DECIMAL(18, 2),
    ts TIMESTAMP(3),
    WATERMARK FOR ts AS ts - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.isolation.level' = 'read_committed',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

SELECT window_start, window_end, SUM(amount)
FROM TABLE(TUMBLE(TABLE orders, DESCRIPTOR(ts), INTERVAL '1' MINUTE))
GROUP BY window_start, window_end;
```

通过 `lume sql --endpoint http://127.0.0.1:8081 --file <SQL文件>` 或 Console 提交。运行期间没有新消息时保持运行，仍可 Checkpoint、Savepoint、Stop 和 Cancel，不因一次空轮询关闭窗口。

运行批作业时将模式改为 batch，并在 Source WITH 中增加 `'scan.bounded.mode' = 'latest-offset'`。Source 初始化时固定分区与各分区结束位置，读取 `[start, stop)` 后发出 EOF，再提交最终结果。无界 Kafka 输入不能在 batch 模式提交，LIMIT 也不改变输入的有界性。指定 latest 起点和 latest 终点通常得到空区间，不等于读取历史数据。

## 恢复与事件时间

快照 v4 保存 Kafka 分区进度、原生后端配置、内联或外部算子状态及 File/Kafka 提交句柄。v1–v3 经显式迁移读取，保留 Decimal 的 i128 精度；领域计划与兼容配置仍使用冻结的 v1 Wire DTO。磁盘状态详见 [状态后端](state-backends.md)。

恢复先补完已决定的文件或 Kafka 提交，再检查输入 broker、保留范围和分区，使用保存的 offset 显式赋值。不能将恢复改为 latest 或在 offset 过期时自动跳过。无界输入继续发现新分区并从保留的最早位置读取；有界输入保持原分区集合与结束边界。

Source Watermark 取未完成分区事件时间进度的最小值。没有事件时间进度的活跃分区会阻塞水位；当前尚不支持自动 idle-timeout 排除分区。保存并停止保留未关闭窗口，恢复后继续推进；Cancel 不提供新的恢复切面。

恢复依赖原主题及待重放记录仍存在。当前没有校验 Kafka Topic ID，因此删除并重建同名主题不属于可恢复契约；相同 cluster ID、名称与保留 offset 不能证明主题身份相同。日志压缩造成历史事件缺失也不自动恢复为原始事件流。

文件输出沿用 prepare、持久化决定、幂等发布协议。Console 恢复点区分已处理记录数与真实分区 offset，结束位置按排他边界展示。Print 输出仍允许重放重复。

## 本地验收

```bash
cargo build --locked --workspace --bins --examples
npm --prefix web/lume-console run build
python3 scripts/kafka_acceptance.py
```

脚本需要 Docker，创建并清理自己的随机端口 broker、Lume 进程和临时数据，不使用现有容器。broker 为固定镜像 `apache/kafka:3.9.1@sha256:4ceccc577f03f51f6af8dbfda55194d0d892f4fa7913ffbded567ce3895622ed`。[Apache Kafka Docker 说明](https://kafka.apache.org/39/getting-started/docker/)。

验收涵盖双分区批边界、空输入、latest 起点恢复、新分区发现、文件输出、事务隔离、分区 Watermark 与窗口恢复、空闲控制和 Console；还会在 Kafka Sink 的决定、开放事务和已提交阶段真实 SIGKILL，检查恢复、终态幂等、日志损坏和标记丢失。报告写入 test-results/kafka-acceptance.json，截图为 console-kafka-offsets.png。
