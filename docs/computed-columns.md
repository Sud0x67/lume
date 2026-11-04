# 计算列、物理列与事件时间

Lume 已执行 Flink 2.0 风格的 `column AS expression`。列类型在 DDL 阶段推导，Source 解码物理列后生成逻辑行，查询、窗口和状态使用这些逻辑列。计算列是虚拟列，数据中同名字段不能覆盖表达式结果；写入表时只写物理列。

```sql
CREATE TABLE orders (
  event_time AS CAST(raw_time AS TIMESTAMP(3)),
  id BIGINT,
  price DECIMAL(18,2),
  qty BIGINT,
  amount AS price * qty,
  raw_time STRING,
  WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH ('connector'='filesystem','format'='json','path'='/absolute/orders.json');
```

输入只提供 `id/price/qty/raw_time`。计算列可以先于它引用的物理列声明，但不能引用其他计算列，包括前向、后向、自引用和循环引用。这个限制来自真实固定 Flink 2.0.0 对照，不能将可拓扑求值的扩展当作兼容行为。聚合、未知引用、非法 Watermark 类型和计算列主键在执行前拒绝；PRIMARY KEY 仍只能声明在符合约束的物理列上。

仅开放现有确定性标量表达式；PROCTIME、元数据列、子查询、UDF 和完整函数集仍待实现。时间精度目前最多毫秒。类型和基础 NULL 传播已有推导，部分标量重载的 nullable 仍采用保守值，不宣称完整 Flink nullable 等价。

## 从物理输入到逻辑输入

```text
JSON / CSV / Parquet / datagen / Kafka
 → 按物理 Schema 解码
 → 计算需要执行的虚拟列
 → 逻辑 Arrow 批
 → Forward Exchange 或阻塞 Shuffle
 → Filter / Window / Aggregate / Project / Sink
```

JSON 忽略与计算列同名的输入属性。CSV 的位置和列数只包含物理列，计算列插在 DDL 的任何位置都不占一个 CSV 字段；Parquet 同样按物理字段名读取。只有计算列的 datagen/JSON 表可以生成逻辑常量列，零物理列的 Arrow 批保留实际行数。

编译器保留 Catalog 中的完整表定义，并为执行计划裁剪未使用的计算列及重绑输入索引。WHERE、GROUP BY、HAVING 和窗口描述符的依赖均参与分析，SELECT * 保留全部列。物理列目前整体保留，尚无完整的物理列投影下推。

流表声明 Watermark 时保留时间算子需要的完整计算输入；本地对照已验证，带 Watermark 的流计划可能执行未投影的无效 CAST，而批计划可以裁剪它。测试分别记录提交前拒绝、运行失败和成功结果，不将 Flink 的运行失败混成语法错误。该行为见固定案例 `unused_window_column`。

Source 投影按 Task 预算检查物理批、逻辑行和结果批，过度展开明确报 ResourceExhausted。流水 Source 使用原有的半 Task 编码预算。它没有实现任意单批自适应拆分，也不是进程 RSS 硬限制；解析、标量求值瞬时对象和框架开销仍需统一资源管理。

## Watermark 与恢复

Kafka 在计算出派生时间列后才更新该分区的最大事件时间、next offset 和输出逻辑批。分区最小进度决定 Watermark，不会把原始字符串列当作时间，或因另一分区走得更快而提前关闭窗口。

流式安全切面、Source 物理偏移、文件清单、Kafka 边界、派生 Watermark 进度、聚合状态和 Sink 决定沿用现有协议。文件恢复先跳过已经处理的物理行，再对剩余行求值；Source/Compute 图只在 Source 求值，Compute 不重复求值已经传输的逻辑批。

冻结的 WirePlan v1 和 Checkpoint v4 已有计算列表达式字段，本次使用其原有定义，没有新增这些格式的字段或版本含义。恢复校验表达式推导出的 Schema 与保存的 Schema 一致。只允许沿用恢复点中的定义，不提供修改表达式后的状态迁移。

原生 v5 info 新增可选 `computed_columns` 能力声明。缺失该声明的 Worker 仍可执行原有作业；含 Source 计算列的任务仅选择支持该能力的节点，流水布局需要两个支持节点。显式恢复也先检查能力。部署、数据与控制 DTO 保持原版本。

## 写入与 Console

```sql
CREATE TABLE output (
  id BIGINT,
  amount DECIMAL(38,2),
  audit AS CAST(id AS STRING)
) WITH ('connector'='filesystem','format'='parquet','path'='/absolute/output');

INSERT INTO output SELECT id, amount FROM orders;
```

INSERT 默认目标是 `id/amount` 两个物理列，`audit` 不占目标位置、不写入文件或 Kafka。以后按这个表读取时重新计算它。显式 INSERT 目标列列表仍是已有未实现项。

Catalog 的原生 Schema 增加 computed 标记，Console 显示“计算列”。执行图在 Source 与 Exchange 之间显示 ComputedColumns，并使用核心 ExecutionGraph 的算子归属分配实际 Source PID；不把它标成 Compute Worker 执行。

## 运行与验证

```bash
./target/debug/lume sql --file examples/computed-orders.sql
python3 scripts/computed_acceptance.py
python3 scripts/flink_computed_acceptance.py
LUME_KAFKA_PIPELINE=1 LUME_KAFKA_COMPUTED=1 python3 scripts/kafka_acceptance.py
```

示例输出用户 1 的 60.00、用户 2 的 14.00；把运行模式改为 batch，可比较同一输入的最终结果。

本地验收包含五种布局下的九组流批运行、CSV 物理列映射、虚拟 Sink 字段、派生窗口、Final 重放、实际进程在部分决定后 SIGKILL、双 Worker 从 v4 恢复、缺失能力的提交前拒绝与混合集群选择。部分恢复点为物理偏移 1024/1600，最终物理输出精确 160 个窗口、1600 条事件；另有预算、JSON/Parquet、物理列前向引用和无效定义的 Rust 测试。

固定 Flink 2.0.0 的 38 项模式/案例检查覆盖成功值/类型、非法定义及运行失败。测试所用文件连接器、CSV/JSON 格式依赖固定到 2.0.0，只用于 Java 对照程序；Rust 生产引擎不依赖 JVM。语法参考 [Flink 计算列说明](https://nightlies.apache.org/flink/flink-docs-release-2.0/docs/dev/table/sql/create/#computed-columns)，行为以固定案例和实际 2.0.0 JAR 为准。

真实双 Worker Kafka 扩展验证慢分区门控、Stop/Restore 后派生时间与 Decimal 状态，以及事务 Sink 只发布物理字段；报告与原 15 项 Kafka 检查合计 17 项。现有多输入对齐、持久 Coordinator、状态 Schema 演进和高级时间语义仍未完成。
