# 可撤回聚合状态核

本阶段补齐可撤回 Join 的下游聚合。组件接收带 RowOp 的关系变化，维护分组、参数多重集与可见结果，并支持跨内存/磁盘恢复。流式外连接的 SQL 计划、任务关系端口及统一 CPF 仍待接入；当前作业入口的能力范围见 [流式 Join](stream-join.md)。

## 关系语义

支持 COUNT、SUM、AVG、MIN/MAX，及各自的 DISTINCT 参数；同时处理分组、WHERE、HAVING、CASE 和现有标量表达式。Insert/UpdateAfter 增加一条完整输入行，Delete/UpdateBefore 消耗一个相同实例。重复行和重复参数分别保留重数。

参数值重数从一降为零时才移除 DISTINCT 成员。MIN/MAX 从仍存活的参数值中重新选择极值。NULL 参数不加入值索引，COUNT(*) 则将每条行计入；完整行索引用于拒绝同组内实际不存在的删除。

| 可见结果变化 | RowOp |
| --- | --- |
| 不可见 → 可见 | Insert |
| 结果值发生变化 | UpdateBefore、UpdateAfter |
| 可见 → 不可见 | Delete |
| 结果相同 | 不发变化 |

删除分组最后一条行后，该分组消失。全局聚合在接收过数据后可继续保留零行状态：COUNT 为 0，SUM/AVG/MIN/MAX 为 NULL，再应用 HAVING。组件初始化时不自行发出零行全局结果；有限批的 EOF 行为仍由调用者处理。

## 类型与数值

应用层负责分组表达式检查；输入、参数和输出通过严格类型边界。新 SQL 的 INT SUM/整数 AVG 继续使用既有表达式降低规则。组件的 BIGINT SUM 使用有符号 64 位回绕，精确整数与 Decimal 中间值使用有界 BigInt，Decimal AVG 按声明 Scale 舍入。Double 要求有限值；值索引采用确定顺序计算，其复杂消去、极大重数和 IEEE 舍入差异仍需更多固定 Flink 对照。

本轮实际 Flink 2.0.0 对照发现旧 Decimal AVG 截断末位，例如 `AVG(-0.50,0.00,0.00)` 得到 -0.166666，而参考结果为 -0.166667。新查询将 Decimal AVG 降低为已有精确 Decimal 除法算子中的 SUM/COUNT，保留 DISTINCT 和空输入的 NULL 传播。历史保存计划中的未降低 AVG 保持原解释；实际历史 Worker 已执行新查询，结果与本地一致。未扩展旧计划或旧状态的格式。

## 有界执行与状态

状态由三个命名空间组成：分组头、完整行重数、每个聚合调用的非 NULL 参数重数。分组头保存代表行、行数和最近可见结果。相同聚合调用共用一份参数索引。

每个输入变化先更新重数，再分页扫描被触及分组的参数值计算结果。每次 next 最多进行 128 步，调用者在 None 且尚未 idle 时继续轮询；输出队列最多两条变化。单次输入完整排空之前不接受下一条输入或导出快照。状态、页、单行及已解析聚合值均限制预算；失败尝试不能继续交付或保存部分状态。

当前算法优先形成完整的可撤回语义。每次变化需要访问被触及组中各调用的不同参数值，不是所有聚合的常数时间累加器；后续可在同一契约下增加计数缓存和有序极值索引。它不将整组、整个 DISTINCT 集或全部结果载入内存。内存超限明确失败，redb 后端可保存超过状态内存预算的逻辑数据；该预算不等于进程 RSS 上限。

## 组件恢复

RetractAggregateSnapshot 当前使用独立版本 2，尚未进入生产作业 CPF。版本 1 的完整行键先按旧规则验证，再在工作状态中迁移到精确表示编码，保留原不可变文件；实际迁移证据见 [带 RowOp 的关系执行图](change-graph.md)。快照绑定输入/输出 Schema、分组、WHERE、HAVING 与投影描述，包含处理/交付游标、存活行数、分组数及不可变状态文件摘要。

恢复验证所有命名空间、类型、键编码和归属；从完整行多重集核算成员重数、分组基数，并重算可见结果。仅重新计算文件摘要、伪造成员数、遗漏索引或更改缓存结果都不能通过校验。内存和磁盘可以交替恢复；完整关联核对可能需要二次扫描，过程分页且可取消。

两个组件在 Rust 验收中组合运行：外连接匹配变化撤回补 NULL 行，再交给分组聚合；每个完整输入之后分别导出并恢复两个状态核。这是组件组合证据，统一 Source 位点、Join/聚合状态和 Sink 决定仍需接入新的作业快照版本。

## 本地验收

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
python3 scripts/check_architecture.py
cargo build -p lume-engine --example retract_aggregate_oracle
python3 scripts/retract_aggregate_acceptance.py
python3 scripts/retract_aggregate_sql_acceptance.py
```

11 项专项测试覆盖逐前缀批关系、重复与 NULL、DISTINCT/极值删除、全局空关系、HAVING 可见性、正确摘要下的畸形状态、取消、完整行删除检查、超预算磁盘状态、Join 组合恢复，以及新 SQL 舍入与历史计划解释。

九组序列共 96 个前缀，分别与实际固定 Flink 2.0.0 的批结果、类型、nullable 和标签对照；两种初始后端共 192 次交替恢复。包含 INT/BIGINT 边界、Decimal 舍入、Float、字符串极值、WHERE、CASE、HAVING 和空关系。SQL 另验证本地与实际历史 Worker 的 12 个流/批 Decimal AVG 案例，以及三个布局中部分 Join/聚合状态的 Stop/恢复和终态重放。`examples/decimal-avg.sql` 在本地及 8091/8101/8111 三种预览均得到 -0.166667、3。

证据见 `test-results/retract-aggregate-summary.json`。外连接端到端 SQL、任务级 RowOp 传递、新 Plan/Worker/CPF、Kafka/Console 故障链路、窗口撤回、状态分片与完整 P0–P7 继续推进。

后续 [带 RowOp 的关系执行图](change-graph.md) 已组合这些状态核并交叉核对 Source 与各边的切面；生产任务和 Sink 决定仍待接入。
