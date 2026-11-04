# Key Group 状态路由与重新分配

状态：执行组件已实现，限定范围的单元与真实进程验收通过；最终证据见 `test-results/keyed-stages-summary.json`。尚未接入公开 SQL 作业的多 Worker 并行执行或扩缩容，完整 P0–P7 继续推进。

## 固定分片和可变归属

状态先按固定数量的 Key Group 分片，再分配给当前执行实例。对同一冻结规格，修改实例数只改变组的归属，不改变键所在的组。

```text
typed SQL key → versioned hash → key group → current owner
                                固定         可重新分配
```

`KeyGroupLayout` 持有路由版本、固定组数和当前实例数，要求 `1 <= parallelism <= groups <= 32768`。归属为 `floor(group * parallelism / groups)`；逆向范围采用整数边界计算，支持组数不能被实例数整除的情况。所有组恰有一个归属，实例范围不重叠且覆盖全部组。

该分离方式参考固定 [Flink 2.0 KeyGroupRangeAssignment](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-runtime/src/main/java/org/apache/flink/runtime/state/KeyGroupRangeAssignment.java)。Lume 使用独立的 `lume-key-group-v1` 哈希域和类型化编码；不复刻 Java hashCode，不兼容 Flink 二进制状态或其分区编号。

新路由归一化 SQL 相等的正负浮点零，拒绝当前状态执行器不支持的非有限 DOUBLE。键值数量、类型标记与长度均参与哈希，NULL 可作为分组键。Join 两侧只采用类型相同的等值键，保持相同路由。原批 Hash/DISTINCT 的冻结哈希不变。

## 有状态程序的切分

`KeyedChangeStage` 从现有规范 Stage 编译，不接收调用端任意指定的算子归属。带分组的 Aggregate 使用 GROUP BY 表达式；带可提取等值键的 Join 按双方键分配。全局聚合、非等值/CROSS Join 和无状态汇集仍使用单实例程序，保持原语义。

重分配前先执行到状态算子输入的纯 Filter/Project；UNION 分支可合并到同一状态输入。这样不会为了计算分区键，提前求值原本应被过滤的表达式。状态程序保留原有 Aggregate/Join 及其后续 Map。

原始输入保留独立的多重集账本。删除或 UpdateBefore 先从账本核对并选择原始载荷，再执行过滤、投影和路由，避免 Filter 隐藏无效撤回，也避免丢失正负零等表示差异。UpdateBefore/UpdateAfter 分别按其键路由，键变更会进入不同组。

组内继续运行实际的可撤回 Join、聚合和程序执行器。原始输入、组内输入、状态算子和 Stage 输出都有各自的账本与计数；没有用对最终结果重新聚合来代替增量执行。

## 切面与恢复

新增格式分别为：

| 对象 | 格式 |
| --- | --- |
| Key Group 程序 | 程序快照3；摘要绑定父规格和组 ID |
| 单 Stage 路由切面 | `keyed_change_stage/version1` |
| 多 Stage 组件切面 | `keyed_change_stages/version1` |
| 进程验收外壳 | `keyed_stages_process_fixture/version1`，仅用于验收 |

旧程序1/2、SQL 全局切面1、Plan9 与 Worker30 均保持原契约。新格式不是旧 SQL Savepoint 的隐式扩展。旧组件与新组件使用不同入口和摘要域，不能仅修改版本标签互相恢复。

快照只在所有前序变更和 Stage 间传输排空后导出。它记录原始端口序号、EOF、接收与过滤历史、每组路由历史、组内程序状态和输出历史。恢复时核对：

1. 冻结图、Stage、固定组数与路由版本一致。
2. 组 ID 有序唯一，原归属符合快照保存的实例数。
3. 每组程序摘要绑定正确的组，不能交换其他组的有效状态。
4. 接收变更数等于路由变更与过滤变更之和；已删除全部记录的组也不能凭空丢失历史。
5. 从原始账本重新求值前置变换，得到的存活多重集与各组实际输入账本一致。
6. Stage 间的计数、EOF、存活多重集与精确 RowOp 历史对齐。
7. 所有状态文件的大小、摘要、排序、条目编码及算子内部一致性通过现有导入校验。

恢复可变更当前实例数和内存/磁盘后端，按新布局重新计算归属。固定组数或冻结程序改变时拒绝恢复；这些变更需要单独的迁移协议。已 EOF 的输入不会因为新组在另一侧出现而被错误重新打开，UNION 的合并输入要等其所有来源结束后才结束。

## 资源与执行边界

Stage 预算分配给原始账本及各组程序；分组程序按需打开，但为整个固定组集合保守校验预算。账本、分页、Hash 状态、表达式和待处理数据继续遵守各自预算。预算不足时明确失败；发生输入或执行错误后，必须从有效切面恢复，不能把部分工作保存为成功切面。

当前组件在单进程内串行驱动各组，实例归属是已验证的执行布局信息，尚不代表并行线程或独立 Worker。每组目前持有独立的程序与工作状态；大量组的内存/缓存和文件开销仍需通过共享后端视图及部署级资源管理优化。这里没有新增全进程 RSS 硬限制的承诺。

公开 SQL 的 `parallelism.default`、Worker 准入、部署图、Console 能力和保存点入口均保持原有支持范围。已有 [8191预览](http://127.0.0.1:8191) 继续运行上轮已验收构建，未将组件能力显示为公开 SQL 并行能力。

## 验收

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
python3 scripts/check_architecture.py
cargo build --locked -p lume-engine --example keyed_stages_process
python3 scripts/keyed_stages_acceptance.py
python3 scripts/keyed_stages_flink.py
python3 scripts/keyed_stages_summary.py
```

先完成 Cargo 构建，再运行进程验收。验收将程序复制为本轮独立、带摘要的可执行文件，避免其他 Cargo 构建替换正在验收的文件路径。

Rust 专项逐输入前缀比较单程序与分组 Stage 的物理 RowOp 和物化结果，覆盖外连接、私有聚合、UNION、过滤、计算键、跨键更新、正负零、NULL、全局聚合和非等值单实例路径。运行中进行3→5→2→7的归属变更和内存/磁盘后端切换，另检查单侧 EOF 后新组出现、错组状态、缺失空组历史、历史改写、取消与预算拒绝。

真实进程专项使用文件 Source、真实读取器快照和未交付行缓冲，分别在未保存工作、导出但未发布切面、发布切面和 EOF 终态强杀进程。重启丢弃损坏的工作缓存，从不可变切面恢复并修改归属；输出前缀、完整物理变更日志和最终物化结果均核对。EOF 后删除输入文件仍能重放终态。验收外壳只服务组件测试，不冒充已经接入的 SQL 作业提交协议。

固定 Flink 2.0.0 对照覆盖这些进程实际运行的两种查询，分别执行流和批模式，对比物化结果、逻辑类型、列名与可空性。此范围不代表完整 SQL 兼容。

## 后续接入

[独立 Owner 与 Hash Exchange](owner-exchange.md) 已继续补齐每实例组执行、原生数据31、有界额度和本地多进程切面。公开的分布式并行流作业还需要将其接入实际 Worker 部署、Source 位点与全部组状态的全局决定、根输出汇集和恢复提交，以及 Worker30准入/退役与部署预算。还需将这些事实接入持久 Job、SQL 配置、EXPLAIN 和 Console。完成这些链路及真实多 Worker 故障验收前，组件通过不计为公开扩缩容交付。
