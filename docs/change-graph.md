# 带 RowOp 的关系执行图

本阶段将可撤回 Join、聚合与无状态关系组合成一个执行图，形成统一的输入事件边界与组件切面。它还没有接入生产作业的新 Plan/Worker/CPF、Arrow RowOp 帧或 Sink 提交决定；流式外连接 SQL 仍保持准入限制。后续任务继续见 [实施计划](implementation-plan.md)。

后续 [本地变更任务](change-task.md) 已将此组件接到实际文件/datagen 位点与原生 Sink 提交；本页保留图组件本身的协议和验收边界。SQL/Worker 的新版本集成继续推进。

## 关系与端口

RowOp 与 Change 已归入无框架依赖的领域层，应用层保留原 Rust 路径的公开重导出。ChangeGraph 从已绑定的关系计划生成稳定后序节点，包括 Source、Map、UNION ALL、INNER/LEFT/RIGHT/FULL/CROSS Join 和聚合。Map 包含投影与过滤；聚合前的 WHERE 单独形成 Map，使每条边的输入和输出变化可核对。私有聚合输出可继续进入 Join 或另一个聚合。

Source 端口携带完整逻辑 Schema、描述、稳定路径、初始 Source 分组和 Append/Retract 模式。相同逻辑 Source 可以独立消费，分别记录序号与 EOF。Upsert 需要先形成明确的撤回记录；共享生产者需要独立的扇出与消费确认机制，当前明确拒绝。

图验证节点次序、单父节点、类型端口、列选择、表达式、Source 分组和资源约束。旧流式计划的验证与格式继续独立执行；组件编译器能够处理变化关系，不代表旧 SQL 准入已自动放开。

## 事件推进

输入由端口号、严格递增的序号和一条 Change 组成。Source 行账本先验证完整行的存在性与重数，过滤和投影不能隐藏非法删除。Append 端口只接收 Insert；Retract 端口接受四种 RowOp。

```mermaid
flowchart LR
    E[端口 序号 Change] --> L[完整 Source 行账本]
    L --> W[有界深度优先工作栈]
    W --> M[投影 过滤 UNION]
    W --> J[可撤回 Join]
    W --> A[可撤回聚合]
    M --> W
    J --> W
    A --> W
    W --> O[根关系 Change]
```

当前输入引发的下游工作全部排空后，才能接收下一输入、标记 EOF 或导出快照。组件分页扫描需要让出执行机会时，next 返回 None，但 idle 仍为 false；调用者继续轮询。取消和异常封闭当前尝试，不能把已应用一半的变化作为新切面。

一侧 EOF 不删除历史 Join 状态，另一侧可以继续匹配。端口 EOF 可以在相同序号重复确认，结束后不再接收数据。全局聚合初始化时不主动发零行结果；真实输入被撤回为空后可保留 COUNT=0 的动态结果。有限批的初始空关系/EOF 规则由执行模式适配器处理。

## 完整行表示与正负零

Source 账本与聚合完整行索引保留原始数值表示。+0 与 -0 可分别转成不同字符串，不能在表示敏感的投影之前合并。撤回优先找到原始表示相同的记录；仅在没有精确记录时，数值等价的零可以选择一个存活实例，并继续传递该实例的真实行。

Join 同样优先选择精确的撤回记录。等值 Join 键、分组与 DISTINCT 参数仍按其 SQL 数值相等规则处理零；当前端口余额摘要也采用 SQL 数值等价编码。完整行账本则保留两种表示，恢复会重新执行无状态变换，核对实际投影结果。

聚合组件快照升级为版本 2，完整行键采用精确编码。版本 1 先按原编码验证，再只在工作状态中迁移行键，重新校验并导出版本 2；原不可变文件保留。分组和值索引编码、数值规则以及历史未降低 AVG 的解释未改变。真实版本 1 写入程序用于本地迁移与继续撤回验收。

## 一个关系切面

ChangeGraphSnapshot 版本 1 包含 Source 向量、行账本、各边和节点的变化余额、已交付游标以及所有有状态节点的组件快照。它绑定图、端口模式、Schema、表达式和 Source 描述。

每条边记录新增/撤回数量和当前结果的顺序无关摘要。恢复时逐项检查：

- Source 序号等于已交付变化数，行账本与端口余额一致。
- 父节点输入的完整变化计数等于子节点输出。
- Join 的输入状态、插入序号及输出状态与边余额一致。
- 聚合的输入状态、已处理/交付数量及可见结果与边余额一致。
- 无状态节点从存活输入重新计算，根交付游标与根变化数一致。

余额摘要使用明确编码和四段模加哈希，作为数据一致性校验；它不代替 Source 外部位点验证或持久提交协议。逐行审计避免把完整结果装入内存，但非等值 Join 和完整关联验证可能较慢。来自其他数据切面的组件、Source 账本或单边统计，即使其文件摘要正确且组件自身有效，也必须通过图级交叉检查。

该切面描述逻辑变化交付序号。Kafka 分区位置、文件读取位置、在途 Arrow 帧与 Sink 决定仍须由任务级新快照版本统一绑定，不能把组件切面当作已经完成 exactly-once 作业恢复。

## 资源与验收

图按有状态节点数与 Source 账本划分总状态预算，另外限制工作栈和单行；不会给每个组件重复分配整份任务预算。内存不足明确失败，磁盘状态可以超过组合状态内存预算；该预算不等于进程 RSS 上限。

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
python3 scripts/check_architecture.py
cargo build -p lume-engine --example change_graph_oracle --example retract_aggregate_migrate
python3 scripts/change_graph_acceptance.py
python3 scripts/change_graph_migration_acceptance.py
```

专项测试覆盖嵌套外连接、私有聚合、UNION、过滤、源序号、非法删除、单侧 EOF、零列基数、同一完整输入后的跨后端恢复、不同切面的组件混入、取消与待交付结果、正负零表示、类型与拓扑拒绝及 9000 行超状态预算磁盘执行。

固定 Flink 2.0.0 对照包含九个关系查询、每个查询 18 个数据前缀，共 162 项类型、nullable、标签和结果多重集检查。两种初始后端共 324 次全图跨后端恢复。Rust 执行图使用相同关系 IR；SQL 参考模式用于产生对应批关系，当前组件尚不承担批 EOF 或分布式任务调度。

本轮证据汇总为 `test-results/change-graph-summary.json`。后续继续接入生产任务的带 RowOp 输入/输出适配器、新版本准入和 Source/关系图/Sink 的统一恢复切面，并进行 SQL、Kafka、真实进程故障与 Console 验收。
