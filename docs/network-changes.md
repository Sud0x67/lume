# 独立 Source 与关系变更 Compute

状态：本文限定范围已实现并完成本地验收。SQL 基线仍为固定 Flink 2.0.0，管理 API 与执行协议均为 Lume 原生。完整 P0–P7 尚未完成。

## 执行方式

在至少两个支持 Worker27 的独立 Worker 上，通过 `--pipeline` 运行 Plan9；`--durable-jobs` 增加 Coordinator 日志与重启恢复。三个 Worker 可将两侧 Source 和 Compute 放到不同进程；两个 Worker 则要求 Source 所在 Worker 有足够槽位。

```bash
lume worker --rpc-address 127.0.0.1:8162 --slots 2
lume worker --rpc-address 127.0.0.1:8163 --slots 2
lume worker --rpc-address 127.0.0.1:8164 --slots 2
lume start --pipeline --durable-jobs \
  --worker http://127.0.0.1:8162 --worker http://127.0.0.1:8163 \
  --worker http://127.0.0.1:8164 --restart-attempts 3 --restart-delay-ms 1000 \
  --data-dir .lume/network-changes --web-address 127.0.0.1:8161
```

Console 提交的 SQL 与完整单任务布局相同。例如追加 datagen 表之间的 FULL JOIN，再对连接结果聚合，使用流模式持续维护结果；有界输入结束后提交最终关系结果。流式私有聚合、外连接、Filter/Project、UNION 和其他 Plan9 关系核仍全部放在一个 Compute 上。

```mermaid
flowchart LR
    A[Source 0 与计算列] -->|原始追加 Arrow 与 Barrier| C[Compute：关系状态与撤回传播]
    B[Source 1 与计算列] -->|原始追加 Arrow 与 Barrier| C
    C --> O[原生 RowOp 日志与物化预览]
    R[Coordinator：准入、控制、恢复] -.部署与回执.-> A
    R -.部署与回执.-> B
    R -.部署与回执.-> C
```

原始 Source Schema 由核心 `ExecutionGraph::changing_inputs` 推导；Source Task ID 为 0..N−1，Compute 为 N。Source 不运行私有过滤、投影或聚合，这些算子与 Join 归属 Compute。CLI/API 的部署事实和 Console 的逐算子 PID 按同一任务图绑定。

## 版本和兼容边界

Worker27 单独声明 Plan9、原始数据/控制协议21、SQL 原生快照2和生命周期能力。准入检查完整 SQL、计划、配置、Source 数量、Task 绑定、URL、预算和生命周期选项，检查在资源预留前完成。能力发现和实例替换后的刷新均检查该能力；旧 Worker 不参与新布局。旧21/22/24/25/26准入格式保持原解释。

网络帧仍为原始追加 Arrow，不包含 RowOp。撤回在 Compute 内部产生并传播。当前不提供 Compute 之间的撤回传输、Hash/Broadcast 状态分片或多个状态参与者。

SQL 快照继续使用 `sql_change_task/version2`，包含完整 SQL/Plan9、原始 Source 向量、关系状态、原生日志和输出决定。对齐时没有未消费的原始批次或在途关系事件，因此本地、完整 Worker 和 Source/Compute 可以共享同一个逻辑切面；布局变化不改变快照的语义。

持久流水使用作业日志 v5，摘要域为 `[5,"raw_sources_one_change_compute",job,controls]`；Plan9 完整单任务仍为 v4，旧多 Source 仍为 v3。v5 强制校验计划、布局、Task ID 与角色，单独的提交协调只允许无 Task ID 的 Compute。SQL 注册表继续使用已绑定 Plan9 的 v4。

## 首次启动、停止与恢复

首次启动必须先取得所有 Source Ready。接收端在释放 Ready 前请求 Checkpoint1，Source 在第一条事件读取前发送并等待 Barrier1。Compute 对齐全部通道后持久化零位点决定；输出提交及可失败的决定、快照上报和完成回执均成功后，才确认 Source Barrier。

读前 Stop 保留 Checkpoint1 和 Stop2 两个零切面。接收端在确认 Barrier1 前向所有 Source 排入 Stop2；原生 Source 驱动优先处理排队 Barrier，避免两轮之间误读一批。

恢复先读取并验证原生决定和完整关系状态，随后验证全部活跃 Source 的真实位点和文件指纹。Source Ready 的 ACK 保留到输出 epoch 打开、快照上报和恢复就绪回执成功之后。任一步失败均不释放后续读取。Final 或取消后的提交协调走完整单任务协调路径，不部署 Source，也不重新选择输入。

Source 使用与本地任务相同的原生 `source-genesis/source-N` 固定位点目录。Coordinator 在首个决定前退出时，重新部署仍复用已经选定的输入。若显式 Restore 的决定丢失，拒绝回退到新输入。

## 资源和可观察性

目前并行度为1。每个 Source 的批次预算为任务内存除以 Source 数量再除16，至少64KiB；接收端按 Source 保留重组预算，关系状态、解码队列和预览沿用原生任务的预算。传输继续使用256KiB帧和2MiB字节额度；Coordinator 不转发数据。

原生恢复范围为 `multi_source_change_aligned`。Console 显示“多 Source 关系变更恢复”、独立 Source/Compute PID、逐边 Exchange，以及保存、停止和恢复操作。当前原生决定全部保留，周期点回收和手动释放仍关闭。

## 验证与剩余范围

专项入口为 `python3 scripts/network_changes_acceptance.py`，涵盖普通/持久流水、物理变更日志、零切面、保存/停止/恢复、Source/Compute/Coordinator 强杀、读前控制、跨布局及真实历史程序读取、非法部署和旧 Worker 能力拒绝，以及固定 Flink SQL 对照。本轮 13 组专项、14 项固定 Flink SQL、368 项 Rust、格式/Clippy/架构、前端构建、Console 与 CLI、真实历史非终态恢复和八组旧路径回归均通过。汇总独立审计210个保留决定及其状态/日志引用、38个作业/SQL日志，见 `test-results/network-changes-summary.json`。这份报告只验收本文范围，完整目标仍在推进。

原始 Source 当前限固定文件清单的追加输入、datagen 和 VALUES，文件持续发现仍未实现；SQL Sink 仍为 SELECT/print/blackhole，内部原生日志负责无损变更结果。Kafka/CDC、外部变更 Sink、窗口撤回、共享流生产者、Upsert、状态分片、跨机器持久存储、HA、快照回收与其余 SQL 能力继续推进。

Console 使用三个真实 Worker 完成保存点、两次停止/恢复，并在原址强杀/重启 Coordinator 后刷新、查询原 Operation；桌面和窄屏均通过。CLI 同时核对离线流批与持久流水预览的流查询/单 Source 批查询。真实上一轮 Worker25 写出的非终态 version2 切面可以由当前独立 Source/Compute 接续到最终结果，原决定保持字节不变；历史 CLI 也可读取当前 Final。

新预览位于 [8161](http://127.0.0.1:8161)，Worker 为8162/8163/8164，确切 PID、启动标识、参数和构建保存在 `test-results/network-changes-preview-fleet.json`。此前各预览保持其原验收构建。复现入口还包括 `scripts/network_changes_historical_acceptance.py`、`scripts/network_changes_regressions.py`、`scripts/network_changes_cli_acceptance.py`、`LUME_CHANGE_SQL_LAYOUT=durable-pipeline python3 scripts/change_sql_browser.py` 与 `scripts/network_changes_summary.py`。
