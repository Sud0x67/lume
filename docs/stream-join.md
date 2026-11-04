# 增量流式 INNER / CROSS JOIN

状态：已实现并通过限定范围的本地验收，具体证据由 `test-results/stream-join-summary.json` 汇总。SQL 以固定 Flink 2.0.0 为基线，REST 使用 Lume Native API。完整 P0–P7 尚未完成。

后续 [本地变更 SQL](stream-changes.md) 已用独立 Plan9/profile 开放本地外连接与私有聚合；本页记录 Plan8/Worker24/CPF12 的增量内连接范围。

## 流批运行

```bash
./target/debug/lume sql --file examples/stream-join.sql
./target/debug/lume sql --file examples/stream-join-batch.sql

# 已启动的持久流式多 Source 预览。
./target/debug/lume explain --endpoint http://127.0.0.1:8091 --file examples/stream-join.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/stream-join.sql
```

示例两个有界 datagen Source 各产生 id=1..20，以 id%4 连接，每个键两侧各五行，共 100 对。流、批使用相同 SQL 关系与输入，只改变执行模式。也可从 Console 提交同一脚本。

使用多个 Worker 时，Coordinator 增加 `--pipeline` 可将独立 Source 与有状态 Compute 分开；增加 `--durable-jobs --restart-attempts 3 --restart-delay-ms 50` 后支持同 Job 的持久恢复。当前 Source 位点与不可变状态文件仍通过共享本地存储访问，不代表已经支持跨机器存储或 HA。

## 支持范围与语义

支持追加输入的普通 INNER JOIN、CROSS JOIN、非等值和残余条件、复合键、USING/NATURAL 内连接，以及这些 Join 与无状态 CTE、派生投影/过滤、UNION ALL 的组合和嵌套。根查询可投影、过滤或使用现有增量聚合；更新聚合继续要求支持相应变更的输出端。

一侧新行到达时保存该行，并与另一侧已经保存的匹配行逐一组合。重复行保留重数，不按唯一键覆盖；等值键包含 NULL 时不产生匹配。一个输入 EOF 后仍保留其历史状态，另一输入可以继续匹配。普通 Join 不按 Watermark 或轮询超时删除数据；没有隐式 TTL。

当前不支持上游撤回/更新输入、LEFT/RIGHT/FULL 流连接、Interval/Temporal Join、状态分片或共享流生产者。私有分支仍为无状态追加核；根 DISTINCT、ORDER、LIMIT 与 Join 上的事件时间窗口未开放。Double 状态值目前要求有限数，时间值为现有毫秒 TIMESTAMP 子集。

有限追加输入消费结束后，Join 的结果多重集应与相同批关系一致。空流式 Join 不因 EOF 额外输出全局 COUNT=0；对应批 COUNT 仍输出 0。这条动态关系规则由新 Plan8 实施，历史计划保持冻结解释。

结果标签在查询客户端边界唯一化，如 k,k0；私有子查询的重复列仍参与歧义检查，不通过重命名将歧义变成合法绑定。

## 领域与适配器

```mermaid
flowchart LR
    A[Source A 原始逻辑行] --> X[v21 有界 Arrow Exchange]
    B[Source B 原始逻辑行] --> Y[v21 有界 Arrow Exchange]
    X --> T[带 Source 身份的输入]
    Y --> T
    T --> G[单 Compute 增量关系图]
    G <--> K[两侧分页 Keyed State]
    G --> R[根投影 过滤或聚合]
    R --> S[结果与 Sink]
    K --> C[不可变状态快照]
    T --> C
    R --> C
    C --> D[先记录决定 再提交 Sink]
```

框架无关的 `JoinFlow` 持有确定的后序节点、类型端口和读取器身份。Source 仅计算原有计算列并传输原始逻辑行；私有 Map、Union、Join 与根状态由 Compute 持有。应用层完成 SQL 命名空间、类型和列需求，不把 Arrow、RPC 或 redb 类型放入领域模型。

引擎使用分页 KeyValueState 保存每个 Join 两侧的行。能证明键编码符合 SQL 比较时使用键查找，其他条件使用有界分页扫描并完整计算残余谓词；不一次性构造笛卡尔积。每次只交付有限输出，分批扫描也定期返回任务循环，使取消仍可被观察。

内存、Source 读取、状态页、单项状态值和输出工作分别限制预算；内存状态超限明确失败，可配置磁盘后端处理超过任务逻辑内存预算的状态。预算不是进程 RSS 上限。当前没有 Join 状态自动回收、磁盘空间配额或成本优化。

新查询的 INT 运算在绑定后显式降低为已有 BIGINT 算术与取模，再安全缩回 32 位，避免把回绕解释成强制转换错误；仅比较操作中的 Double 零值归一化为同一 SQL 值，并避免使用旧 bitwise Hash 路由的错误等价证明。这些表达式可由历史 Worker 的已有算子执行；历史序列化表达式与没有版本标记的计算列声明继续使用原解释。BIGINT 溢出、通用浮点/NaN 及完整计算列语义仍是后续范围。

## 一致切面与恢复

源位点前进不等于所有 Join 结果已经交付。例如一批右输入可能产生几千条匹配；接收完整原始批后，Compute 必须先处理完该批所有派生工作和待交付输出，才能接受 Checkpoint/Stop。周期点与手动请求均等待此边界，不把未处理的匹配遗漏在快照之外。

| 契约 | 版本 | 内容 |
| --- | --- | --- |
| 流式 Join 计划 | Plan8 | 显式关系树、根查询核与严格类型检查 |
| Worker 准入 | 24 | 声明 incremental_joins、Plan8/CPF12；可为完整任务或多 Source 图 |
| 传输与 Barrier | v21 | 保持既有帧、信用额度、绑定、序号与全局 epoch |
| 恢复载荷 | CPF12 | 原始 Source 向量、Join 状态引用/计数、根聚合/结果及 Sink 决定 |
| Join 状态 | 1 | 确定节点两侧计数、各 Join 输出计数和不可变 KeyValueState 文件 |

CPF12 的 Source 向量采用原始行身份，每叶 delivered 必须等于原始读取行数；旧 CPF9/10 的投影/过滤计数规则不变。内部合并游标表示已交付的 Join 行数，可以大于原始输入数。对外 CheckpointInfo.source_offset 和运行指标 input_rows 仍报告原始 Source 总数；Join 详情单独报告两侧和输出数量。

恢复检查模式、拓扑、计数、类型端口、NULL、Decimal 精度/Scale、状态文件摘要与行身份。源和可推导节点的基数用于交叉检查状态计数。重算不能依靠 Arrow 的宽松数组构造把错误值变成 NULL。

内存和磁盘状态均先导出不可变文件，再准备 Sink；提交决定记录后才能发布外部效果。状态文件由恢复点保留/释放逻辑保护。恢复非终态时导入 Join 与根状态，再继续原位点；终态重放只协调已记录的提交。

完整任务与多 Source 图继续使用原持久作业日志 v2/v3，以内嵌 Plan8/CPF12 隔离新能力。旧 Worker 不声明 v24 时在准入前拒绝，旧 CLI 不能降版本读取新状态。Stop/Cancel 决定未上报时的 Coordinator 重启仅部署无 Source 图的协调任务。

## 本地验收

```bash
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/flink_stream_join_acceptance.py
python3 scripts/stream_join_acceptance.py
LUME_KAFKA_STREAM_JOIN=1 python3 scripts/kafka_acceptance.py
python3 scripts/stream_join_browser.py
# 需要文档中的 8091 / 8111 / 8101 预览服务
python3 scripts/stream_join_cli_acceptance.py
# 校验本轮报告、构建摘要、固定 Flink 依赖与当前预览进程
python3 scripts/stream_join_summary.py
```

固定 Flink 的 21 个案例覆盖重复/NULL、非等值、CROSS、残余条件、不同数值类型、空输入、UNION、嵌套、USING/NATURAL、共享逻辑 CTE 的独立读取、宽 Decimal、Timestamp、聚合、signed zero 和私有 INT 回绕。五种布局共 147 项类型、nullable、标签和结果多重集对照。

真实进程验证五布局内存/磁盘 Stop/恢复和重复 Final、11 类正确摘要的畸形恢复载荷、内存超限无已提交输出、超过 4 MiB 的磁盘状态、Source/Compute/Coordinator SIGKILL、Stop/Cancel 决定仅协调、实际旧程序拒绝和历史 Worker 执行新查询表达式。常规恢复精确得到 1,800 对，磁盘场景为 40,000 对。

Kafka 原有 15 项加三个新场景验证两个 Source/四个分区的位点与重复键重数：20 原始行产生 26 对；恢复追加后精确提交 144 对；Coordinator 决定阶段强杀并停机追加后为 196 对。再次恢复并停止不会重复提交。Console 验证真实三进程图、两侧/输出统计、保存并停止、恢复后的完整匹配前缀及窄屏显示。

上述是增量内连接的交付范围，不关闭外连接撤回、多状态 Compute、窗口链、HA、跨机器存储或完整 Flink SQL。
