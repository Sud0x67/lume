# Lume 的 Flink SQL 兼容与执行设计

状态：设计。兼容基线为 Flink `release-2.0.0`，提交 `cc017da9ae12ea58d473d730a84d39440ef928a3`。Lume 不兼容 Flink REST、SQL Gateway 客户端协议或 Java 运行接口。

SQL 兼容首先保证用户能使用熟悉的 Flink 语法；每项开放执行的能力，还必须有正确的类型、关系和时间语义。不能通过解析后改写为另一种查询来宣称兼容。

兼容边界以 SQL 文本为准。同一语句可以经 Lume CLI、Console 或 Native API 提交，使用相同的前端与语义校验。REST 路径、请求结构、Operation、结果分页和错误编码均由 Lume 定义，不计入 Flink 兼容覆盖率。新增语法不要求新增 Flink REST 适配；解析成功而暂不能执行的语法返回明确的能力诊断。

[Worker32 分区状态 SQL](keyed-worker.md) 将已支持的 Plan9 变更关系接入独立 Source/Owner 任务与 Hash 通道；并行度、布局能力和恢复覆盖分别登记。增加执行布局不扩大 SQL 语法覆盖声明，也不承诺所有已支持 SQL 都能使用该布局。

## 1 语法来源与前端边界

语法基于 [Flink 2.0 Parser 配置](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-table/flink-sql-parser/src/main/codegen/config.fmpp)、[扩展产生式](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-table/flink-sql-parser/src/main/codegen/includes/parserImpls.ftl) 及其解析器测试。基础查询语法还依赖该版本使用的 Calcite 规则，不能只移植 Flink 扩展文件。

Rust 前端拆成词法、表达式解析、查询解析、DDL 和会话语句解析。AST 保留原文范围、限定名、字面量精度和类型参数。Binder 将 AST 转为 Lume 自有关系 IR，之后的核心不依赖 AST 或解析器库。

复杂语句优先用明确的语法树表示。禁止用正则提取 CREATE TABLE 或通过替换字符串转换 Watermark、窗口和类型。

兼容测试输入包括注释、引号、反引号、保留字、多段标识符、嵌套查询、分号与字符串中的分号。脚本切分使用 Lexer，不使用 `split(';')`。

## 2 兼容登记方式

每个能力至少记录：

```text
feature_id
reference_commit 与 connector_version
grammar_rule 与 test_cases
parse_status validate_status plan_status execute_status
streaming_support batch_support
result_mode 与 required_capabilities
known_difference 与 target_milestone
```

状态取 planned、implemented、verified、unsupported。下面的阶段编号表示目标；当前子集和测试证据见 [实现进度](progress.md) 与 compatibility/features.json，不能据此推断全量兼容。

语法已识别但执行未实现时，返回如 `UnsupportedFeature` 的原生结构化错误，包含语句范围、能力名和原因。错误文本无需逐字复刻 Flink。

当前已有本地与独立 Worker 完整单任务布局的有界批 Join 与派生查询；两个布局分别通过同一 16 组实际 Flink 2.0.0 对照，覆盖结果、逻辑类型、可空性和指定排序。有界批 [USING/NATURAL](using-join.md) 已执行并通过 66 组固定版本对照；树形跨 Worker 批 Stage 已开放，见 [关系批 DAG](relational-dag.md)；[分区并行 Hash Join](parallel-join.md) 已开放，显式 [Broadcast Join](broadcast-join.md) 另有 25 组实际固定版本对照；流式 [INNER/CROSS JOIN](stream-join.md) 已开放独立增量执行，外连接后续开放范围见 [变更 SQL](stream-changes.md)；批边界见 [批 Join](relational-batch.md) 与 [Worker 关系执行](worker-relational.md)。

有界批 UNION ALL、UNION 和 UNION DISTINCT 已接入本地、完整 Worker 及持久关系 Stage；公共类型转换保留分支 DISTINCT/LIMIT，全局去重、排序和最终发布由所属查询核完成。固定版本的 24 组结果/类型/可空性/列名对照及支持范围见 [UNION](union.md)。流式无状态 [UNION ALL 与派生输入](stream-union.md) 已开放本地/完整 Worker 与持久完整任务，具有独立 Source 位点和 CPF9 恢复；跨 Worker 多 Source 拓扑另使用 [v21](multi-source-network.md)；流式 UNION DISTINCT 和状态私有分支仍未开放，增量内连接见 [流式 Join](stream-join.md)。

有界批 WITH / CTE 已完成 44 组固定版本的接受/拒绝、结果、类型、可空性和列名对照。作用域按声明顺序捕获，支持嵌套遮蔽并校验未使用项；重复绑定现已支持 [共享 DAG](shared-cte.md)，流式无状态 CTE 与时间属性另见 [关系窗口](relational-time.md)，共享流生产者和状态分支仍未开放；基础作用域见 [CTE](cte.md)。

[变更关系 SQL](stream-changes.md) 后续已开放流式外连接与私有聚合的本地执行，并通过 [Worker25](worker-changes.md) 接入完整单任务布局；28 项固定 Flink 对照在两种执行位置分别验收。完整 Worker 的持久协调随后通过 Worker26 接入；Source/Compute 流水随后通过 Worker27 接入，见 [独立 Source 与变更 Compute](network-changes.md)。Kafka 与外部变更 Sink 等能力继续推进。

Plan9 流作业的 [持久协调](durable-changes.md) 后续已通过 Worker26 接入，新增 14 项固定版本流式对照。持久日志升级与 SQL 方言版本分别演进，不增加 Flink REST 兼容面。

## 3 SQL 能力矩阵

| 能力 | 目标阶段 | 需要验证的内容 |
| --- | --- | --- |
| 注释、标识符、字面量、基础表达式 | P0 至 P1 | 引号、优先级、精度和空值 |
| CREATE TABLE、TEMPORARY TABLE、WITH 属性 | P1 | 字段类型、连接器属性与生命周期 |
| WATERMARK、计算列、PRIMARY KEY NOT ENFORCED | P1 至 P2 | 时间血缘、唯一键声明和约束校验 |
| SELECT、WHERE、GROUP BY、HAVING、聚合 | P1 至 P2 | 重复行、NULL、撤回和输出主键 |
| INSERT INTO SELECT、EXPLAIN | P1 | Sink 能力、计划可执行性 |
| SET、RESET、SHOW、DESCRIBE、USE | P1 至 P2 | 会话隔离、可修改属性和生效时机 |
| TUMBLE | P1 | 时间类型、窗口边界、输出模式 |
| HOP、CUMULATE | P4 至 P6 | 已有窗口子集；继续补齐时间类型、关系参数与完整对照 |
| SESSION | P6 | 窗口合并、迟到与恢复行为，尚未开放执行 |
| CTE、子查询、集合运算、DISTINCT | P2 至 P6 | 去相关、重复计数、变更传播 |
| ORDER BY、LIMIT、有界 Top N | P1 至 P4 | 排序、资源和全局结果 |
| JOIN、Interval Join、Temporal Join | P4 至 P6 | 双边更新、时间、状态生命周期 |
| 流式 Top N、去重、OVER | P6 | 排名变化、撤回与状态规模 |
| ALTER、DROP、VIEW、Catalog DDL | P2 至 P6 | 元数据版本、正在运行作业的影响 |
| EXECUTE STATEMENT SET BEGIN END | P3 至 P6 | 多 Sink、子图共享与作业归属 |
| CREATE MATERIALIZED TABLE、ALTER 刷新操作 | P5 至 P6 | Freshness、刷新策略与生命周期 |
| MATCH_RECOGNIZE、复杂类型和高级函数 | P6 至 P7 | 对应语法与独立执行算子 |
| CREATE FUNCTION 等函数声明 | P6 至 P7 | 语法可兼容，Java 类执行需单独适配 |
| Hive dialect、历史版本扩展 | 独立登记 | 不默认为 Flink 默认方言的一部分 |

完整 Flink SQL 语法兼容是持续目标。首期先覆盖端到端闭环，再逐项关闭差异，不将矩阵中尚未完成的条目标记为支持。

当前 VALUES、CASE 与 COALESCE 按所有候选值推导公共类型，并在计划中加入显式转换；NULLIF 保留首参数返回类型。无类型 NULL 不约束公共类型，全为无类型 NULL 时拒绝。小数字面量保留书写精度，整数按值区分 INT/BIGINT。当前已有固定 Flink 2.0.0 的 130 组流批表达式对照：129 组匹配，1 组空流聚合差异单独登记。详细规则、可执行示例、参考程序及未完成边界见 [表达式类型与版本对照](sql-expression-types.md)。完整语法与执行差分尚未完成。

批 SELECT DISTINCT 已支持分段归并、相邻完整行去重及去重后 LIMIT，四种布局使用同一内核。另有 38 项固定 Flink 2.0 模式/案例对照，覆盖投影和聚合后的唯一结果、排序、NULL 与浮点特殊值；流排序限制及各案例模式单独记录，见 [批外存去重](batch-distinct.md)。

计算列现已支持物理列引用、类型推导、源端生成逻辑行与物理 Sink 投影。固定 Flink 2.0 对照明确禁止计算列互相引用，允许引用后面声明的物理列，并区分带 Watermark 的流式求值与可裁剪批计划。详见 [计算列与事件时间](computed-columns.md)。

[CUMULATE](cumulate.md) 已支持流批原始 TVF/聚合、正负偏移、直接/包裹调用与命名参数，并接入分布式准入与恢复。36 个固定版本案例在七种布局形成 404 项检查，含 12 项明确登记的命名调用参考规划器异常，不宣称全部参考执行匹配。新 SQL 的 AVG(INT/BIGINT) 已采用整数返回、64 位求和环绕与向零截断，历史冻结 AVG 计划保持原 DOUBLE 解释；这不代表全部算术和重载已兼容。TIMESTAMP_LTZ、处理时间、流式任意派生表参数与 SESSION 仍未完成。

[日时间隔字面量](intervals.md) 已在窗口和 Watermark 中支持小数秒、复合限定符、精度与正负号，72 个固定案例在七种布局有 864 项直接对照。解析适配器校验后归一化为既有毫秒，不增加计划或恢复版本。独立 INTERVAL 值、YEAR/MONTH/WEEK 和通用时间算术不在本轮支持范围。

## 4 配置与连接器

### 4.1 常用设置

支持范围内沿用 Flink 名称：

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
SET 'table.local-time-zone' = 'Asia/Shanghai';
-- 持久批布局支持 2..32；其他运行布局保持各自能力检查。
-- SET 'parallelism.default' = '4';
```

时区配置以固定基线的类型语义为准，例如 TIMESTAMP_LTZ 的转换和显示；TIMESTAMP 不应被任意解释成带时区时间。[Flink 表配置说明](https://nightlies.apache.org/flink/flink-docs-release-2.0/docs/dev/table/config/)。

CLI 若提供执行模式，先写入初始会话配置，SQL 中的 SET 在规划后续语句时生效，Console 显示每个作业提交时实际配置的快照。全量 Flink 配置不在承诺范围内；未知执行属性提交前报错。

原生 Auto 模式仅在 Lume 扩展配置中启用，不改变普通 Flink SQL 脚本的默认行为。

批布局的 `parallelism.default` 已接入实际分区任务和自动路由；Source 和全局 Finalize 仍各一个任务。该设置的当前执行范围、持久版本和拒绝条件见 [SQL 批并行](automatic-batch.md)。

### 4.2 连接器与格式属性

`WITH ('connector' = 'kafka', ...)` 的语法兼容，不代表任意 Java 连接器自动可用。每个 Rust 连接器登记实现名、支持属性、默认值、Source 有界性、输入变更、Sink 变更与投递保证。

Kafka 的配置参考已固定为支持 Flink 2.0.0 的 Connector v4.0.0。当前支持单主题 JSON Source、分区 offset、流式与有界读取，以及追加 Sink 和本地可恢复事务输出，具体限制见 [Kafka](kafka.md) 与 [Sink 协议](kafka-sink.md)。exactly-once 需要 Lume 的标记主题扩展，尚未完成 Java 连接器差分验证。

Source、Format 和 Sink 分别检查能力。例如 Debezium JSON 需要解释更新和删除；普通 JSON 追加流不能被当作 CDC。文件 Sink 的结果发布方式也须按实际存储验收，不能忽略对象存储缺少原子目录重命名的问题。

## 5 流 SQL 示例

以下示例使用当前 Kafka Source 与调试 Print Sink 子集。需先运行可访问的 broker 并创建 orders 主题；订单输入为普通追加 JSON 事件。

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
SET 'table.local-time-zone' = 'Asia/Shanghai';

CREATE TABLE orders (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(18, 2),
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'orders',
    'properties.bootstrap.servers' = 'localhost:9092',
    'properties.group.id' = 'lume-orders',
    'scan.startup.mode' = 'earliest-offset',
    'format' = 'json'
);

CREATE TABLE revenue (
    user_id BIGINT,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    total_amount DECIMAL(38, 2)
) WITH (
    'connector' = 'print'
);

INSERT INTO revenue
SELECT user_id, window_start, window_end, SUM(amount)
FROM TABLE(
    TUMBLE(TABLE orders, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
GROUP BY user_id, window_start, window_end;
```

Watermark 推进到窗口可关闭的边界后输出最终结果。墙上时钟到达窗口结束时间，不代表输入事件时间已经推进；没有新事件或结束信号时，窗口可能继续等待。

Print 为调试输出，恢复时可能重复。生产根据结果模式选择事务 Kafka、可恢复文件发布或 Upsert Sink，并单独声明投递保证。

## 6 批 SQL 示例

核心 SELECT 与流示例相同，输入改为固定 Parquet 文件集，输出改为 Parquet：

```sql
SET 'execution.runtime-mode' = 'batch';
SET 'table.local-time-zone' = 'Asia/Shanghai';

CREATE TABLE orders (
    order_id BIGINT,
    user_id BIGINT,
    amount DECIMAL(18, 2),
    event_time TIMESTAMP(3)
) WITH (
    'connector' = 'filesystem',
    'path' = 'file:///data/orders-snapshot/',
    'format' = 'parquet'
);

CREATE TABLE revenue (
    user_id BIGINT,
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    total_amount DECIMAL(38, 2)
) WITH (
    'connector' = 'filesystem',
    'path' = 'file:///data/revenue-run-001/',
    'format' = 'parquet'
);

INSERT INTO revenue
SELECT user_id, window_start, window_end, SUM(amount)
FROM TABLE(
    TUMBLE(TABLE orders, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
GROUP BY user_id, window_start, window_end;
```

固定文件清单、版本和读取边界记录在 JobSpec 中，重试沿用。分布式执行要求文件对 Worker 可访问，客户端的 `file://` 目录不会自动上传到所有节点。批窗口按窗口键计算最终结果，正常耗尽输入后提交并完成。

## 7 提交前的执行校验

| 查询或条件 | 处理方式 |
| --- | --- |
| Batch 使用无界 Source | 拒绝，给出 Source 名称 |
| 无界输入全局 ORDER BY 且无可完成语义 | 拒绝，不能等待一个不存在的最终全序 |
| 更新聚合写 append-only Sink | 拒绝，或显式采用支持的窗口与最终输出 |
| Upsert 输出缺少稳定主键 | 选择完整 Retract 协议，或拒绝该 Sink |
| 无界双流 Join 没有可回收状态的约束 | INNER/CROSS 与外连接已开放单 Compute 的持续增长状态，内存超限失败，可配置磁盘；时间界限回收和状态分片待实现 |
| 不支持撤回的 UDAF 接收删除或更新 | 拒绝，或选择已实现的重算算法 |
| 要求 Exactly Once 但连接器无法恢复提交 | 拒绝，不能自动降级 |
| 有限 CDC 事件用于批关系查询 | 先按主键物化；首期未实现时明确拒绝 |
| 声明了 PRIMARY KEY NOT ENFORCED | 使用其关系约束，但不能虚构运行时唯一性检查 |

## 8 对照与回归测试

解析测试比较固定 Flink 基线对语句的接受与拒绝，验证 AST 结构和原文范围。执行测试比较支持范围内的输出类型、值和变更协议，不要求生成相同物理计划。

覆盖 NULL 三值逻辑、Decimal 推导与溢出、CAST、时间精度、时区、窗口、重复行、撤回、更新、空输入及多 Sink。流输出先物化再与批结果比较；无 ORDER BY 时按多重集比较。

对依赖运行时的错误，分别记录语法合法与能力未实现，不能把“合法但当前不支持”混进语法不兼容统计。兼容报告分别展示语法覆盖率和可执行覆盖率，按固定测试集统计，避免使用没有分母的“兼容百分比”。

共享 CTE 另有 24 组固定版本对照，包含全局列需求、零列基数、嵌套共享、生产者去重/聚合/截断，以及 SUM(INT) 返回 INT、32 位环绕与空结果 NULL 的修正。旧未降级 SUM 内核的类型解释保留；其他整数/标识符边界仍不代表全量兼容。

根批 DISTINCT 和 UNION DISTINCT 现已支持 [2..32 分区去重](parallel-distinct.md)，复用 SQL 语法；新增固定版本 41 项检查，其中 40 项执行匹配、1 项参考规划器异常单独登记。此物理能力不扩展为全量 SQL 兼容。

[根据部署布局生成 EXPLAIN](physical-explain.md) 已完成限定实现：运行时只读规划、逻辑/物理图、端口与 Schema、CLI/Console 和不可变解释回执；不读取输入或预留任务，仍需继续补齐完整计划属性与 SQL 覆盖。
