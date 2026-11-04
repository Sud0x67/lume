# 跨 Worker 多 Source 流执行

状态：已完成下述限定实现与本地验收。`--pipeline` 的流式关系输入使用独立 v21 网络协议；普通单 Source 流水继续使用原 v3，`--pipeline-version 2` 不接收新的关系输入。SQL 兼容目标仍为 Flink 2.0.0，REST 是 Lume 原生协议。完整 P0–P7 尚未完成。

## 运行入口

构建后在独立终端启动三个 Worker，再启动 Coordinator：

```bash
cargo build --locked --workspace --bins --examples
npm --prefix web/lume-console run build

./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 4
./target/debug/lume worker --rpc-address 127.0.0.1:8083 --slots 4
./target/debug/lume worker --rpc-address 127.0.0.1:8084 --slots 4

./target/debug/lume start --pipeline --durable-jobs \
  --restart-attempts 3 --restart-delay-ms 1000 \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --worker http://127.0.0.1:8084 --web-address 127.0.0.1:8091 \
  --data-dir .lume-multi-source

./target/debug/lume explain --endpoint http://127.0.0.1:8091 --file examples/union-stream.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/union-stream.sql
```

Coordinator 与 Worker 当前仍要求同机可访问的共享文件、状态和 Checkpoint 目录。两个不同 Worker 实例也可以运行，但多个 Source 会共享生产 Worker 的任务槽；每个 Source Task 与唯一 Compute 各占一槽。三个 Worker 可以把两个 Source 与 Compute 放到三个不同进程。最多 64 个 Source，`parallelism.default` 为 1；这不表示只部署一个任务。

作业可以使用有界或无界 Source。流式 UNION ALL 的私有分支仅支持追加投影、过滤和公共类型映射，根查询可以持有已有聚合状态。支持的 SQL 与完整任务布局共用绑定和计算内核。批关系 DAG 使用 `--batch-stages`，见 [关系批 DAG](relational-dag.md)。

## 算子与任务归属

```text
Source Task 0 ── raw logical Arrow ──┐
Source Task 1 ── raw logical Arrow ──┼─ Compute：分支映射 → Union All → 根算子 → Sink
Source Task N ── raw logical Arrow ──┘
```

Source Task 负责连接器、计算列和原始读取位点；Compute 负责私有过滤/投影、公共类型对齐、合并、根聚合与唯一 Sink 提交。每条边使用自己的原始逻辑 Source Schema，包含零列输入的真实行数。Coordinator 只处理部署、命令、指标和结果预览。

`RelInput::stream_leaves` 和 `ExecutionGraph::streaming_inputs` 在核心层确定规范叶路径、初始选择分组、算子归属、边与 Schema。核心不依赖 Arrow、serde 或网络。网络 Source 使用 `StreamLeaf::raw_plan` 的原始列职责；本地完整任务与网络 Compute 共用 `stream_map::map`。

`multi_wire` 持有 v21 DTO；`multi_source` 负责初始化与源执行，`multi_input` 接入 Arrow TaskInput，`multi_runtime` 部署整个领域任务图。`stage_handle` 共用任务租约、事件与回调处理。SQL、应用生命周期和领域状态机不反向依赖这些适配器。

## 初始化与全局 Barrier

1. 部署冻结根 Plan6、规范叶索引、原始 Schema 与边绑定。每条边绑定 Job、Coordinator、两端 Worker 实例和 Attempt；接收端拒绝旧任务消息。
2. Source 等待显式初始化，尚不打开或消费输入。Compute 先协调旧 Sink 决定，再按顺序初始化唯一 Source。重复逻辑表复用首次选定的原始文件/Kafka 起始边界，每个读取器随后独立消费。
3. 所有 Ready 到齐前不 ACK 任何 Source。持久模式在解除 Ready 阻塞前向所有活跃 Source 登记初始标记，确保 Checkpoint 1 的全部原始与映射位点为零。
4. Compute 是周期点与手动快照的唯一轮次所有者，以最新持久 Checkpoint ID 加一分配 epoch。所有 Source 接收相同 epoch、用途与关联 Operation，读完整个原始批后发送 Barrier 并等待 ACK。
5. InputGate 在首帧到达前登记完整标记。错 epoch、用途、关联请求和绑定均拒绝。已到 Barrier 的通道阻塞，其余通道继续到达同一轮次；EOF Source 纳入切面且不会阻止活跃 Source 保存。
6. Arrow 可拆为多个帧，但接收端先拼完整个原始批，再执行私有映射。切面分别保存原始 offset 和映射后交付数；一个 Source EOF 不结束整个输入。
7. 全部通道对齐后保存 CPF9 逐叶位点、根状态与 Sink prepare 句柄。持久决定和幂等 commit 完成后才 ACK 被阻塞的 Barrier；随后才能推进下轮。Source 有界队列允许提交 ACK 与下一轮请求并发到达时的精确重试。

每条边沿用 256 KiB Arrow payload、64 KiB header 与 2 MiB 字节额度。累计 ACK、绑定、序号、摘要、批结束位置和原始行数一起校验。宽批接收有单叶预算，额度和预算是受控分配约束，不是全进程 RSS 硬上限。

## 恢复与持久事实

CPF9 与 Plan6 格式保持不变。每叶保存规范路径、原始 SourceState、映射后行数、Watermark、EOF，根保存轮询游标和状态。恢复从原决定重新初始化各叶，已经 EOF 的 Source 不再打开输入；全局下一轮必须等于原决定 ID 加一。

普通 `--pipeline` 支持显式 Stop/恢复和可配置的同 Job 自动重启。`--durable-jobs` 另使用作业日志 **v3** 保存多任务图事实：规范 Task ID、角色、实例、PID、Attempt 和完整重启前部署记录。v1/v2 日志仍按原格式读取/重写，旧程序明确拒绝 v3。新程序拒绝有效摘要下的降版本、缺失/重复/越界任务 ID、错误角色、重复 Attempt 和超出拓扑的任务数量。

新日志仍为每文件 8 MiB、最多 1024 个 Job；每个多 Source Job 最多 8192 条部署意图，旧布局保持 1024 条。部署前写意图，决定 ACK 前写最新点；写失败封闭 Store。已有 SQL 会话、脚本、控制 Operation 与 key 复用持久注册表，网络协议不进入它们的领域接口。

任一任务失败时退役整张旧图，再从最新决定建立新 Attempt；Coordinator 冷启动也先退休全部已记录意图。已经决定的终态/取消协调只运行完整计划的提交协调任务，不重开 Source。当前不是多领导者 HA，不包含跨机器共享存储方案。

## 原生 API 与 Console

EXPLAIN 显示 `multi_source_stream`、独立 Source/Compute、输入端口和逐边 Schema，不读输入、不创建作业或预留槽。作业视图使用 `multi_source_aligned`，Console 显示“多 Source 一致切面”。TaskPlacement 新增可空 `task_id`；旧布局为 null，多 Source 为规范领域任务 ID。

图中的 Source/计算列显示真实 Source PID，私有 Filter/Project、Union 与根算子显示 Compute PID；每条边有独立 Exchange 和额度/背压指标。保存并停止、恢复、重启历史和运行指标继续通过 Lume Native API 使用，不提供 Flink REST 适配。

## 本地验收与证据

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
python3 scripts/check_architecture.py
python3 scripts/multi_source_network_acceptance.py
python3 scripts/network_checkpoint_compatibility.py
python3 scripts/network_control_recovery.py
LUME_STREAM_UNION_REUSE_REFERENCE=1 \
  LUME_STREAM_UNION_LAYOUTS=local,whole,durable,pipeline,durable-pipeline \
  python3 scripts/flink_stream_union_acceptance.py
LUME_KAFKA_STREAM_UNION=1 LUME_KAFKA_MULTI_SOURCE=1 python3 scripts/kafka_acceptance.py
LUME_MULTI_SOURCE_BROWSER=1 python3 scripts/stream_union_browser.py
```

参考结果复用要求预先生成固定 Flink 2.0.0 结果，并核对案例、输入、参考源码、class 与全部 JAR 的摘要；首次运行省略复用变量。

本轮 299 项 Rust 与格式/Clippy/架构检查通过。16 组真实进程场景覆盖两个 Source Worker 和独立 Compute、零初始切面、周期点/Stop/恢复、Coordinator/Source/Compute SIGKILL、四类 RPC 回执丢失、六种合法摘要的错误帧拒绝、13 类畸形部署、EOF 文件删除后恢复、宽 Arrow 额度/背压和部分部署回收。另有两个 Stop/Cancel 决定后强杀 Coordinator 的提交协调场景，验证仅部署无图 ID 的 Compute、原控制 Operation 和终态历史，不重新部署 Source。另有真实历史程序与网络图的 CPF9 双向恢复，每次最终 100 行且终态不重复发布。

固定 Flink SQL 在五种布局共 161 项类型、可空性、列名与物化结果/拒绝对照；Kafka 原有 15 项加六项多读取器/多 Source 场景，共 21 项，包含 Latest 固定、重复表有界选择、停机期间新增记录和决定未上报的事务恢复。Console 专项与原有 v2/v3、持久日志、HTTP、批自动调度回归另行保存。文档中的流/批 CLI 示例也已分别通过 8091/8101 执行，各得到精确 10 行。汇总及源文件/二进制摘要见 `test-results/network21-summary.json`。

## 未完成范围

当前是多个 Source 与一个有状态 Compute，支持已有无状态流式关系分支。流式外连接、状态分支、共享流 CTE、窗口链血缘、流 Hash/Broadcast、多 Compute 状态参与者、超时轮次 abort/subsumption、跨机器存储与 HA fencing 继续推进。领域 WatermarkValve 轨迹不等于这些未开放 SQL 能力的验收；完整 P0–P7 仍未完成。

后续 [Worker22 关系事件时间](relational-time.md) 已把时间属性与窗口状态接入同一任务图；v21 数据、Ready/Barrier 和 Credit 格式仍保持本篇合同。

后续 [增量流式 INNER/CROSS JOIN](stream-join.md) 已通过独立 Plan8/Worker24/CPF12 复用原 v21 传输，状态与恢复证据单独登记。
