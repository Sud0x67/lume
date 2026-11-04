# 批 SELECT DISTINCT 与外存去重

批 `SELECT DISTINCT` 已采用有界排序段和最终归并去重。它不再将全部唯一行的字符串 key 常驻内存；唯一结果超过 Task 内存设置时，可以将完整结果写入 Sink。没有 Sink 的 SELECT 仍受结果预览预算限制，需要 LIMIT 或配置 Sink。

该算子用于本地、完整计划 Worker、Source/Compute 流水以及阻塞批 Stage 布局中的单个 Compute。它使用原有 SQL 与 PhysicalPlan 的 distinct 字段，不增加语法，也不改变冻结的 WirePlan 和 Checkpoint 格式。

## 执行顺序

```text
Source → WHERE / 聚合 / HAVING → 投影与类型转换
 → 有界排序段 → 多路归并 → 相邻完整行去重
 → LIMIT → Sink prepare → 持久 Final 决定 → commit
```

先按用户 ORDER BY 求键，再为尚未参与排序的输出列补充内部排序键，使完整重复行在各个段和最终归并中相邻。最终只保留一条前序行进行比较；NULL 与 NULL 属于同一重复组。已投影和转换的值决定唯一性，例如字符串 `1.0` 与 `1.00` 转成同一 DECIMAL 后只输出一行。GROUP BY/HAVING 的最终投影也可以再 DISTINCT。

LIMIT 按已输出的唯一行计数，不按原输入或排序记录计数。未指定 ORDER BY 时不承诺结果顺序；补充内部键也不使用户 ORDER BY 的同键行获得跨实现稳定顺序。需要确定前 N 行时，应显式给出足以区分它们的排序键。

当前在最终归并时去重，初始段与中间归并仍保存重复记录。因此它的内存使用不随唯一数增长，但大量重复数据仍可能写入较多临时段。局部去重、外部 Hash、自适应算法仍待实现；根查询现已支持完整行分区的 [并行 DISTINCT](parallel-distinct.md)。

## 示例与预算

```sql
SET 'execution.runtime-mode' = 'batch';
SET 'lume.memory.limit' = '4194304';

CREATE TABLE events (k BIGINT, tag BIGINT, pad STRING) WITH (
  'connector' = 'filesystem',
  'path' = '/absolute/events.csv',
  'format' = 'csv',
  'csv.ignore-first-line' = 'true'
);
CREATE TABLE unique_events (k BIGINT, tag BIGINT, pad STRING) WITH (
  'connector' = 'filesystem', 'path' = '/absolute/unique-output', 'format' = 'json'
);
INSERT INTO unique_events
SELECT DISTINCT * FROM events ORDER BY k DESC, tag LIMIT 100;
```

复用 [批排序](batch-sort.md) 的缓冲估算、单条记录/帧预算、四路和分层归并、校验及清理规则。追加列键会占用记录预算；超大单行仍明确失败。前序行、归并 Reader、结果块、Arrow、连接器与预览均有额外开销，不能将排序缓冲预算或 Worker 预留当作进程 RSS 硬上限。临时段尚无统一磁盘配额。

`SELECT DISTINCT` 与 `COUNT(DISTINCT expr)` 是不同的算子。后者继续由聚合状态处理；大分组或大去重集合需使用已支持的磁盘状态后端，不能用 SELECT DISTINCT 的完成推断聚合状态已实现自动 Spill。

DOUBLE 的值、正负零和特殊值在排序段/Wire/Checkpoint 中保留表示。原生 API 和文件 JSON 对 NaN、正负无穷分别使用字符串 `NaN`、`inf`、`-inf`，与真正 NULL 区分；文件 JSON Source 可以按 DOUBLE Schema 读回。有限值仍为 JSON 数字。Kafka JSON Sink 的数值契约独立，非有限数继续明确拒绝。不同 NaN payload 的跨引擎等价性尚未验证，不作该承诺。

## 故障与恢复

排序段是当前 Attempt 的可丢弃工作数据。读到的记录按长度、Schema 与 SHA-256 校验；不能因一条记录是重复项而跳过其校验。取消、正常退出和失败释放自己的段；崩溃遗留段由取得恢复链写锁的后续执行或默认根启动维护回收，继承排序的自定义根限制。

批运行时只发布 Final 恢复点，拒绝在途 Checkpoint/Savepoint 和非终态批恢复，避免生成遗漏未归并记录的快照。旧 v4 终态数据仍可重放，恢复先协调原 Sink 输出，不重新扫描 Source，也不要求保留排序段。批 Stage 布局在 Final 之前可以复用封存分区重试 Compute，见 [阻塞批 Stage](batch-stages.md)。

流 DISTINCT 继续使用原有有预算的增量去重集合及 v4 快照；没有将外部批段混入流状态。更新聚合的 DISTINCT、无界外部排序与流式多输入去重仍未实现；有界批根查询已有 [分区并行去重](parallel-distinct.md)。Print 等无事务副作用仍可能在重试时重复，文件与事务 Kafka 按各自提交协议保证输出。

## 可观测性与验收

Job 详情新增 `distinct` 标记。现有 `sort` 诊断用于该外部算子，输入行数表示接收的投影记录，输出行数表示已发出的唯一行，应用 LIMIT 后也随之截断；它不是总唯一基数估计。Console 显示“批外部去重”、实际输入/输出、缓冲峰值、Spill 和归并。统计是进程内最新观察值，终态恢复不伪造历史 Spill 计数。

```bash
cargo test --workspace
python3 scripts/distinct_acceptance.py
python3 scripts/flink_distinct_acceptance.py
```

原生验收使用 24576 条宽 Unicode 记录、8192 条唯一结果：原始 CSV 超过 16 MiB，唯一字符串本身也超过 4 MiB Task 设置。四种布局验证完整物理输出、0/37 条 LIMIT、非有限 JSON 读回及 Source 消失后的 Final 重放；Worker 为单槽，完整/阻塞布局 16 MiB，流水布局 32 MiB 以容纳通道预留。额外覆盖实际 Compute Worker 在写出段后 SIGKILL、健康分区复用、排序/归并/提交阶段进程故障、段损坏/缺失和真实取消。

固定 Flink 2.0.0 对照共 38 个模式/案例项，覆盖投影、聚合、NULL、Decimal、Unicode、时间、Boolean、DOUBLE、ORDER BY 和 LIMIT。批查询按要求比较有序行；流查询物化变更后比较多重集。Flink 流模式对普通非时间字段的无 LIMIT 排序存在执行限制，测试集为这些投影另建无排序流查询，文件中明确区分 SQL 和模式；不将 Lume 已有的有限流普通排序扩展宣称为 Flink 对应流计划支持。
