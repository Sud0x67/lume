# 独立 Worker 的关系变更 Stage

状态：实现及专项本地验收已通过；最终构建与回归证据由 `test-results/worker-stages-summary.json` 绑定。SQL 基线继续固定为 Flink 2.0.0；CLI、REST 与 Console 全部使用 Lume 原生协议。完整 P0–P7 尚未完成。

本文保留原 Worker29 的验收与契约。当前新部署默认使用 [Worker30准入保护](admission-fencing.md)；复现本文历史部署时增加 `--change-stages-version 29`。新协议不改变下述Plan9、数据21/28和全局快照1。

## 执行入口与范围

显式启动 `--change-stages`，将 Plan9 的追加 Source 与可撤回关系程序部署为独立 Task。每个状态 Stage 当前只有一个实例；相邻 Compute 通过 RowOp28 传输真实的 Insert、UpdateBefore、UpdateAfter 和 Delete。原始 Source 继续使用 Arrow21。Coordinator 只管理部署、准备与提交，不转发查询数据。

示例 [stream-change-stages.sql](../examples/stream-change-stages.sql) 具有两个独立 Source 和三个 Compute：

```mermaid
flowchart LR
    A[Source a] -->|Arrow21| G[Compute 0: SUM]
    G -->|RowOp28| J[Compute 1: FULL JOIN]
    B[Source b] -->|Arrow21| J
    J -->|RowOp28| R[Compute 2: COUNT / SUM]
    R --> O[原生日志与物化结果]
```

启动以下命令时，每个 Worker 应在独立终端中运行。五个单槽 Worker 可使五个 Task 位于不同进程；也允许资源足够时在同一 Worker 部署多个 Task。

```sh
lume worker --rpc-address 127.0.0.1:8172 --slots 1
lume worker --rpc-address 127.0.0.1:8173 --slots 1
lume worker --rpc-address 127.0.0.1:8174 --slots 1
lume worker --rpc-address 127.0.0.1:8175 --slots 1
lume worker --rpc-address 127.0.0.1:8176 --slots 1
lume start --change-stages --web-address 127.0.0.1:8171 \
  --worker http://127.0.0.1:8172 --worker http://127.0.0.1:8173 \
  --worker http://127.0.0.1:8174 --worker http://127.0.0.1:8175 \
  --worker http://127.0.0.1:8176 --data-dir .lume/worker-stages
lume sql --endpoint http://127.0.0.1:8171 --file examples/stream-change-stages.sql
```

示例使用有限 datagen 输入验证流模式的 EOF/Final；移除两张表的 `number-of-rows` 后持续运行。此布局仅接受受支持的流式 Plan9。批作业继续使用既有本地、完整 Worker 或 `--batch-stages` 布局，不能将该开关解释为任意 SQL 的自动分布式路由。

## 原生 Worker29 准入

Worker29 独立声明任务准入、所有者心跳、Plan9、原始21/RowOp28、全局 `sql_change_stages/version1` 与释放凭据1。旧 Worker27 和完整任务的旧快照保持原解释。

规范 Task ID 先排列 Source，再排列 Compute。部署包含冻结的 SQL/Plan、配置、Stage 归属、全部实例/Attempt、Coordinator 身份、输入端点、恢复目录与恢复路径。Worker 重新编译规范布局并检查角色、绑定、URL、版本、预算与恢复身份；调用端不能任意更改算子归属或边。

Coordinator 在部署任何 Source 前检查整个流水图的槽位和字节预算。Worker 仍独立执行资源预留，以处理并发作业竞争。每条输入/输出通道和报告队列均计入预留；失败或结束后通过退役确认释放，不另建绕过原有生命周期的任务表。Task 使用独立 OS writer lease，旧 Attempt 尚未退出时新 Attempt 不能写同一状态目录。

## 初始切面与全局提交

Source 只固定读取选择并发送保持的 Ready，第一条数据前必须存在全图零切面1。各 Compute 验证输入并准备自己的状态，根同时准备唯一输出。Coordinator 收齐参与者后发布全局决定，完成外部输出及所有可失败回执，再持久化释放凭据并明确通知 Task 放行。

普通 Checkpoint、Savepoint 和 Stop 使用同一全局 epoch 与参与者集合。下游先登记轮次，随后 Source 有序发送 Barrier；Compute 逐输入对齐，保留已到达的边，继续消费其他边。所有前序数据与输出边界完成后才能准备状态。只有匹配精确轮次、决定与提交输出的凭据才授权释放，决定文件本身不能放行。

已经排队的读前 Stop2 在初始 Ready1 释放前安装，Source 优先处理 Stop，不在两轮间多读数据。已经 EOF 的 Source 不重复打开，也不阻塞后续轮次。所有 Task 完成终态提交后才将作业标记为停止或成功。

状态查询、相同 Round 与相同释放凭据支持有界 I/O 重试，响应丢失不创建新轮次。独立心跳仅续租，不确认事件、数据或事务；即使提交回调阻塞，健康 Task 也不会仅因管理线程未轮询而过期。Coordinator 退出后心跳停止，租约使旧 Task 退役。

## 显式恢复与故障边界

非终态恢复取得原链 writer lease，校验 SQL、计划、配置、全局决定、Stage 状态和真实 Source 位点，协调未决输出，再部署新 Attempt。全部恢复输入、根输出和恢复就绪回执完成后才能释放 Ready。只允许从该链最新决定继续写入。

Final 重放在 Coordinator 上协调原提交并物化原输出，不部署 Source 或 Compute Task，也不重新选择输入。Console 显示 Reconcile，不伪造旧部署。

本文原验收使用全图显式恢复，强杀后的恢复由测试显式提交。后续通过 [持久多 Stage](durable-change-stages.md) 开放可选 `--durable-jobs`、Coordinator 启动恢复和有界自动重启；不带持久选项时重启次数仍必须为0。共享本地路径和这些恢复能力不等同于跨机器状态存储或 HA。

## Console 和管理 API

`execution_layout=change_stages`，`checkpoint_scope=multi_stage_change_aligned`。原生 EXPLAIN 展示实际 Stage、端口和边，不预留 Task 或读取 Source。运行图绑定真实 Task ID、Worker PID、Arrow/RowOp Exchange 和逐边额度指标；逻辑算子图独立保留。

已有 SQL、Job 和 Operation 资源完成提交、Savepoint、保存并停止和 Restore。Console 显示“多 Stage 关系变更恢复”，对新布局显示全部保留策略并禁用未开放的释放操作。新布局当前不做周期点回收或手动保存点释放。

REST 无 Flink 兼容要求；Worker29、传输21/28、计划9和快照1是相互独立的版本域，都不是 SQL 方言版本。

## 复现与剩余范围

```sh
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all -- --check
python3 scripts/check_architecture.py
cargo build --workspace --locked
cargo build -p lume-cluster --example staged_job --locked
(cd web/lume-console && npm run build)
python3 scripts/worker_stages_smoke.py
python3 scripts/worker_stages_acceptance.py
python3 scripts/worker_stages_faults.py
python3 scripts/worker_stages_guards.py
python3 scripts/worker_stages_browser.py
# 浏览器 fixture 输出 ready.json 后先检查真实页面，再创建该目录的 proceed。
python3 scripts/worker_stages_flink.py
python3 scripts/worker_stages_regressions.py
python3 scripts/worker_stages_summary.py
```

持久部署/控制日志与自动重启后续见持久专项；尚需状态分区与扩缩容、共享流生产者、Hash/Broadcast、多机器存储、Kafka/外部变更 Sink、窗口撤回、长期回收和完整 SQL 覆盖。此专项不关闭完整目标。

本专项原验收包含397项 Rust、三项原生 API、八项进程/控制、六项配置/真实旧 Worker 准入检查，以及真实 Console 桌面/窄屏验收。独立审核93个全局决定和558份状态产物；20种真实输入切面的固定 Flink 2.0 流/批对照共40项，覆盖物化结果、逻辑类型、列名和可空性。具体构建身份、旧路径回归和预览句柄以汇总证据为准；这些数字不表示全量 SQL 兼容。

九组旧路径回归包括 Worker27 网络、真实历史快照、完整 Worker、本地原生任务、旧 SQL、关系组件图、多 Source、关系事件时间和流式内连接；历史验收报告按原字节保留，新回归另存 `worker-stages-*`。独立预览为 [8171](http://127.0.0.1:8171)，其六个进程（Coordinator 与五 Worker）的 PID、启动身份和构建 SHA 保存在 `test-results/worker-stages-preview-fleet.json`。
