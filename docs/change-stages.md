# 变更 Stage 与 RowOp 通道组件

后续公开部署见 [独立 Worker 关系变更 Stage](worker-stages.md)；本文的原组件验收范围和历史构建证据保持原记录。
状态：本文保留原组件范围的本地验收；该验收当时未开放跨 Compute SQL 部署。Worker27 布局继续是多个原始 Source、一个 Compute。SQL 仍使用固定 Flink 2.0.0 基线，管理协议仍为 Lume 原生。

## 程序与连接器分离

`ChangeProgram` 仅持有算子节点、输入端口的变更模式和输出根节点，不携带外部 Source、文件路径、网络 DTO 或存储实现。现有 `ChangeGraph` 继续持有真实 Source 元数据；`ChangeGraphRuntime` 通过兼容外观调用同一个程序执行核，保留原图快照 version1 及原摘要。新的程序快照使用 version2 与独立摘要域，不能将一个版本改标后交给另一个入口读取。

`ChangeStages::compile` 在每个 Join/聚合之后划分边界，并将其后的单输入 Filter/Project 链合并到生产 Stage。根部 UNION 等剩余算子可以形成独立收集 Stage。每个可执行算子恰有一个所有者；外部 Source 是输入代理，由读取任务拥有。Stage 输入显式区分原始 Source 与另一个 Stage 的输出，使用真实的生产者 Schema 和推导的 Append/Retract 模式。

编译与归属都在无框架依赖的核心层。程序执行、KV 状态和 Arrow 在引擎适配层；协议28的消息、绑定和额度在集群适配层。

## 多 Stage 一致切面

`ChangeStagesRuntime` 是组件执行器，不是 SQL 提交服务。它逐个推进各程序，并在边界上传递 Insert、UpdateBefore、UpdateAfter、Delete；测试可以让每次传递实际经过 Arrow 编解码。程序输出采用有界的深度优先推进，不积攒整个 Join 结果或更新序列。

组件快照仅在所有程序空闲、边界没有待消费变更时产生。每个程序保存自己的输入账本、算子状态和输入/输出 tally；容器绑定完整查询与规范 Stage 拓扑。恢复时逐程序核对状态，再检查边界两端的变更总数、行余额指纹和 EOF：生产者输出必须等于消费者对应输入。SQL 行余额会将正负零视为相等，因此新程序还保存按顺序累积的精确变更摘要：包含 RowOp、原始位表示及事件顺序；通道两端必须完全一致。即使两个快照具有相同多重集，不同的传输历史也不能混装。旧 version1 图快照不写入这些新字段。

容器快照 version1 包含多个程序快照 version2。它不包含 SQL 作业的真实读取位点、Sink 提交决定或 Worker 准入信息，不能作为公开 Savepoint 使用。

## RowOp Arrow 与协议28

Arrow 数据批在原始列前增加非空 UInt8 操作列，编码四种 RowOp，校验实际 Schema、类型、可空性和批次边界。使用有界且不压缩的 IPC，先检查消息大小、声明长度、行数与消息种类，再读取数组；拒绝多批、尾随字节和未知操作值。零列关系保留真实行数；浮点表示在传输中保留符号零和 NaN 位模式。状态核目前仍执行自身的有限 DOUBLE 限制，传输可表示不等于 SQL 状态核已支持。

协议28独立于原始 Source 协议21。它包含 Ready、Data、Boundary、Barrier 和 End，以及任务绑定、传输序号、Schema/模式摘要、载荷大小和 SHA-256；不伪造外部 SourceState。Ready 位置是恢复后的输出变更序号，Data 的位置按每个片段消费的变更数推进。

原始 Source 分片会重复同一原批结束位点。核心输入门控保留这一规则，并通过显式的 Changes 位置类型支持逐片推进；两种规则可以出现在同一个输入集合，但不能相互冒用。

算子末尾的输出可能全部被过滤掉，因此不能依赖“最后一条可见数据”标记结束。Boundary 在当前位置关闭一个已排空的处理过程，不增加变更计数；Barrier/End 仍不能越过尚未关闭的过程。原始 Source 通道拒绝 Boundary。

通道复用字节额度与有序 ACK 账本，通过通用帧入口避免与 Source 元数据耦合。Ready 由上层验证状态/输出后确认；数据在接收程序消费后确认；Barrier 仅在上层提交成功后确认。重复帧必须保持完整字节身份，返回 Replay 且不重复投递；错误 ACK、位点、Schema、版本、实例和请求标识不推进接收状态。

## 接入 Worker 与全局决定的下一步

独立的[全局 SQL 决定组件](global-change-stages.md)现已实现并完成组件验收，包含真实 Source 位点、各程序准备状态、根日志与幂等协调。下述 Worker 准入、全局 Barrier 和原生操作链路仍待接入。

不能直接用现有 `sql_change_task/version2` 承载新布局：它假定一个 Compute 持有全部关系状态与唯一输出决定。后续需要新的部署能力、全局作业恢复描述、持久化决定及日志版本；保留 Worker27/旧快照的解释。

启动可以按 DAG 从 Source 向根传播 Ready：各 Stage 先恢复程序并验证其输入，再上报本地准备信息、发送输出 Ready。上游在输出 Ready 等待下游确认，根最终获知所有上游输入已验证。全局协调器需要汇总所有参与者及真实 Source 切面，持久化唯一决定，提交根输出，再释放 Ready/Barrier；读前 Stop 需要在初始零切面释放前排入下一轮。

恢复必须先退休旧 Attempt，验证全局决定、状态引用和完整边界向量；从已决定但未完成的外部提交继续协调。参与者仅完成局部状态导出不能自行决定全局成功。显式恢复、自动重启、Coordinator 重启、控制回执和 Console 均需随新布局真实接入并验收后才开放。

## 组件验收证据

上一批组件在其固定构建上通过379项Rust测试、162个固定Flink前缀/324次跨后端恢复、504个程序切面、972份保留状态、九组历史回归和12项常规UI。独立汇总为 `test-results/change-stages-summary.json`；该报告绑定上一构建，后续代码不据此宣称已验收。

## 当前验证入口

- `cargo test --workspace --locked`：Stage 归属、逐前缀输出/恢复、混合切面和传输失败、IEEE/零列编码、两种输入位置规则、真实 TCP 的 Ready/Barrier 保持与重放，以及现有全部 Rust 测试。
- `LUME_CHANGE_GRAPH_REUSE_REFERENCE=1 python3 scripts/change_stages_flink_acceptance.py`：固定 Flink 的162个关系前缀与324次跨内存/磁盘恢复，边界实际经过 RowOp Arrow，逐项比较类型、可空性和多重集。
- `python3 scripts/change_stages_regressions.py`：旧公开 SQL、真实历史版本、组件图、v21/v22/v24通道与恢复、常规 Console，保留既有验收报告。

组件证据不代表跨 Compute SQL 布局已验收。分布式任务准备/全局提交、持久控制、状态分片、Kafka/外部变更 Sink、窗口撤回、共享生产者与其余 P0–P7 继续推进。
