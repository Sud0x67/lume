# 独立 Owner 与 Hash Exchange

状态：执行组件的 7 项专项与 6 组真实进程验收已通过；完整回归 421 项，固定 Flink 2.0 的流/批切面对照 40 项。最终证据汇总见 `test-results/owner-exchange-summary.json`。该组件尚未接入公开 SQL 的 Worker 部署、持久 Job 或 Console，完整 P0–P7 继续推进。

## 执行与状态归属

`KeyedStagePlan` 从规范关系 Stage 统一推导键、组程序、预算和恢复身份。`KeyedRouter` 持有原始输入账本，执行 Filter/Project 等前置变换，再按固定 Key Group 将记录发给归属实例。`KeyedOwner` 只加载自己拥有的组，执行实际的可撤回聚合或 Join；不打开 Router 账本或其他 Owner 的状态文件。`KeyedOutputMerge` 校验输出收据并按实际到达顺序维护全局变更历史。

```mermaid
flowchart LR
    R[Router 原始账本与前置变换] --> H[有界 Hash fanout]
    H --> A[Owner 0 独占组状态]
    H --> B[Owner 1 独占组状态]
    H --> C[Owner N 独占组状态]
    A --> M[Merge 输出收据与变更日志]
    B --> M
    C --> M
```

每个 Owner 使用一条有序输入通道，记录带原始输入端口标签。这样，UNION 的多个原始端口映射到同一个组内输入时，组内逻辑序号仍与实际接收顺序一致。每个 Owner 有一条独立输出通道；不同 Owner 的到达次序不确定，同一组的输出顺序严格校验。

两层序号分别维护：Attempt 内的通道记录序号在重新部署后从零开始；组内输入与输出逻辑序号从快照继续。恢复可改变 Owner 数量和内存/磁盘状态后端，固定组数与程序身份保持不变。

## 原生数据协议 31

`hash_channel` 复用现有 Channel、字节 CreditWindow、Arrow RowOp 编码和领域 InputGate，不在核心领域引入网络或序列化依赖。协议绑定作业、Coordinator、生产/消费 Attempt、边、规范计划、组数、当前归属、EOF 向量和恢复 epoch 下界。

消息包括 Ready、Input/Output、SourceEnd、输出 Transition Boundary、Barrier 与 End。输入、输出收据同时散列组、端口、逻辑序号、RowOp 和完整行载荷，避免相同行值被错误端口或组接收后仍通过校验。接收器先在副本上验证，失败不推进游标；相同帧可精确重试，冲突重放、跳号和未应用就推进均拒绝。

通道上限仍为 2 MiB、256 个在途帧，单帧载荷不超过 256 KiB。接收方应用普通消息后才能 ACK；Barrier 仅在相应全局决定完成后释放。输出增量转换必须以 Boundary 关闭，Barrier 不能切开一次转换。

Ready/Barrier/EOF 广播先向全部目的地入队，再等待 ACK。对于需要收集所有参与者准备的切面，使用 `enqueue_barrier` 取得等待凭据，完成收集和提交后再 `wait_fence`，避免阻塞在第一个 Owner 导致其他 Owner 永远收不到 Barrier。

## 切面校验与提交

Router 准备原始账本、原始端口切面、过滤历史、组内分发历史和每 Owner 收据；Owner 准备自身组程序、输入/输出收据和逻辑 EOF。Merge 要求参与者完整且唯一，逐项核对 Router 发出等于 Owner 接收、Owner 输出等于 Merge 接收、组历史与组内状态输入历史一致。

组装仍产生 `keyed_change_stage/version1` 和组绑定程序快照 3。组装阶段检查元数据与收据；提交者还必须通过原有 `KeyedStageRuntime::open` 做完整跨状态账本和存活多重集审核。单独调用 `assemble` 不代表已经完成持久化提交。

原 Worker30 准入、数据21/28、公开 SQL 全局快照1及旧程序1/2保持原解释。数据31本身不表示 Worker 已具备新部署能力，不通过修改版本号自动启用 SQL 并行。

## 本地验收入口

```sh
cargo test --locked -p lume-engine --test owner_execution
cargo test --locked -p lume-cluster --test hash_channel
cargo build --locked -p lume-cluster --example owner_exchange_process
python3 scripts/owner_exchange_acceptance.py
python3 scripts/owner_exchange_flink.py
python3 scripts/owner_exchange_summary.py
```

进程驱动启动真实 Owner 子进程，各自持有独立工作目录，通过 TCP 拉取生产 HashChannel 帧。Router/Merge 运行在驱动主进程。测试控制文件提供冻结计划、带 RowOp 的输入、Barrier 轮次和释放凭据；它们属于验收外壳，不是公共部署或 Source SDK 协议。

验收覆盖聚合、FULL Join、Filter/Project/UNION 前缀，NULL、更新跨键、删除、EOF，Coordinator 准备/提交阶段强杀与 Owner 强杀，3→5/2→7 重分配，状态后端迁移和未提交输出尾部回滚。进程强杀前核对实际可执行文件 SHA、命令行、PID 与归属，使用每轮冻结的驱动二进制。固定 Flink 2.0 对照只证明已登记查询与有限输入切面的结果，不构成完整 SQL 兼容声明。

仍需将该组件接入真实 Source 位点与全局 SQL 决定、Worker 票据/槽位/租约/退役、持久 Job/SQL 配置、EXPLAIN 和 Console，并完成公开 API 提交的分布式故障和扩缩容验收。跨机器状态存储、HA、窗口分区、更多拓扑和其他 P0–P7 要求继续推进。

[分区 SQL 全局决定](keyed-sql.md) 已继续补齐真实 Source 位点、各 Stage 宿主/Owner 的规范准备集和根输出决定。其本地串行编排与本组件的 TCP 验收分别保留，公开 Worker 整链接入仍待完成。
