# 本地变更关系任务

本阶段把 [ChangeGraph](change-graph.md) 接到实际文件/datagen 读取器和可恢复的原生变更日志输出。入口是引擎的 `LocalChangeTask` Rust API；现有 SQL 服务、CLI 作业提交和 Worker 尚未开放流式外连接。完整目标与后续工作仍见 [实施路线](implementation-plan.md)。

后续 [本地流式外连接 SQL](stream-changes.md) 已接入公开 SQL 和 Console，使用独立 sql_change_task/version2 保存提交元数据；本页的版本1仍表示独立 Rust 任务 API。

## 任务边界

任务持有一个关系图、各原始 Source 的读取器、一个有序变更日志 Sink，以及同一恢复链的写锁。支持 Append Source 输入，关系图内部可以因外连接、聚合或过滤产生新增、删除与更新。当前连接器为 filesystem、datagen、VALUES 与单行 Source；Kafka 任务绑定和网络 Arrow RowOp 帧继续实现。

Source 端口记录有界性。固定文件清单属于有界输入，未设置行数的 datagen 持续运行。即使一侧已经 EOF，也保留该侧关系状态，另一侧继续与它匹配。重复逻辑 Source 使用同一初始选择，各自记录独立读取进度。

本地执行采用并行度 1，至少配置 2 MiB。图状态分配约四分之三预算，读取器合计八分之一，解码待处理行与结果预览各受十六分之一预算约束；预览另限制一万行。每个读取器至少需要 64 KiB，Source 较多时需提高总预算。预算控制的是执行结构，不等同于进程 RSS 上限。状态后端可选择内存或磁盘；超出所支持预算明确失败。

## 从原始位点到关系切面

```mermaid
flowchart LR
    R[真实 Source 读取器] --> P[有界原始批]
    P --> G[ChangeGraph 完整推进]
    G --> L[暂存 RowOp 日志]
    R --> C[Source 位点向量]
    G --> S[关系状态与交付序号]
    C --> D[持久化任务提交决定]
    S --> D
    L --> D
    D --> O[幂等发布输出文件]
```

第一次读取前先固定 Source 选择，并写入 Checkpoint 1：所有原始位点、图端口序号与输出游标均为零。之后只在一个原始批的全部行及下游派生变化排空后保存切面。手动快照请求可以在处理中到达，但必须等待这一边界；Stop 也不能截断原始批或部分 Join/聚合推进。

每个提交决定绑定：

- 图描述、Schema、端口、初始 Source 分组、有界性、时区与 Sink 身份。
- 原始 Source 文件清单、指纹、读取位置、调度游标和 EOF。
- Source 行账本、算子状态、逐边余额、端口序号和根输出交付数。
- 本轮 prepared 文件、完整已决定输出文件列表，以及每个文件的 epoch 和 SHA-256。

原始 offset、已交付行数与图端口序号必须一致。Source 的 EOF 与图端口 EOF 必须一致；Final 要求全部 Source 结束。输出按 epoch 顺序重放，不能按带 PID 的文件名排序。

## 提交与恢复

提交顺序为：导出不可变关系状态 → prepare 并同步日志 → 原子发布提交决定 → 幂等发布日志 → 报告完成。提交回执丢失不撤销已持久化决定；恢复先核对图状态与文件，再补完已决定输出，之后才打开未结束的 Source。

恢复链只允许一个活跃写入者。恢复入口显式选择最新决定，核对连续历史、同一图和 Sink 身份、不回退的 Source 位点及不可变输出前缀。它不支持从旧点在原输出目录分叉；这种功能需要独立的分支和输出语义。

Final 恢复不重新打开 Source，因此即使原输入已经删除，也可验证状态和提交文件并重复返回终态。非终态恢复仍检查未结束 Source 的原始文件指纹；新增文件不会自动加入首次固定的清单，修改已固定文件会拒绝恢复。

只在取得写锁、确认历史有效后，清理本恢复链私有暂存目录中的未引用文件。共享输出目录不做扫描删除。当前保留全部决定和关系状态，尚未接入周期点保留、旧状态回收与长期空间配额。

## 原生格式与兼容边界

独立任务决定使用 profile `local_change_task`、版本 1，外层有长度限制和 SHA-256 校验；图 Wire 版本也是独立的 1。它们不冒充历史 CPF，也没有修改现有 Plan8、Worker24、CPF12 的解释。Source 位点复用经验证的向量结构，关系切面复用图组件快照。

输出为类型化 JSON Lines：`version`、`op` 和 `values`。`op` 为 `+I`、`-U`、`+U` 或 `-D`；值保留原生类型编码，DOUBLE 保存位表示，Decimal 保留整数和 scale。这是 Lume 原生变更日志，普通追加 JSON 表不能把它当作最终结果表读取。

SQL 仍是唯一的 Flink 兼容面，REST 与 Console 继续使用 Lume 自有契约。本地驱动验收使用已绑定关系图，不通过放开旧 SQL 校验绕过新 Plan/Worker/恢复协议的准入。

## 本地验收

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
python3 scripts/check_architecture.py
cargo build -p lume-cli
cargo build -p lume-engine --example change_task_process --example change_graph_oracle
python3 scripts/change_task_acceptance.py
python3 scripts/change_task_regressions.py
python3 scripts/change_task_summary.py
```

任务专项覆盖真实文件与 datagen、外连接后分组聚合、Stop 批内排空、无界 datagen 连续三次 Stop/恢复与无 EOF、已结束输入删除、活跃输入改变、写锁互斥、错误但摘要正确的恢复元数据、暂存目录重定向拒绝且不删除外部文件、提交与回执故障，以及零间隔拒绝和手动操作关联。

进程验收在初始零点、未提交变化、周期决定后、发布后、Stop 决定后与 Final 决定后六个时点执行真实 SIGKILL。新进程恢复后逐条重放全部物理日志，与独立 FULL JOIN/COUNT/SUM 计算比较；每项再执行两次 Final 恢复。初始点还验证停机新增文件不进入输入，Final 点删除原始输入后继续恢复，并确认当前及历史 CLI 的旧恢复入口拒绝此原生 profile，且不提前发布日志。输入、决定、不可变状态、输出和过程日志保存在验收报告的 evidence_root 下。

这完成的是本地任务 API 的一致恢复闭环。后续继续接入流式外连接 SQL、新 Plan/Worker/CPF 准入、网络 RowOp、Kafka 与 Console，并补齐长期回收、共享生产者、Upsert、状态分片及完整 P0–P7。
