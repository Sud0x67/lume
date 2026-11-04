# 阻塞 Shuffle 与批 Stage

当前已有可选的 `--batch-stages` 布局：一个 Source 生产者先物化并封存 Forward 分区（也可选[Hash 分区集合](hash-partition-sets.md)），释放 Task 资源，再部署一个 Compute 消费者。两个 Stage 的并行度均为 1，可在同一 Worker 的同一个槽上顺序执行。它与流布局共用 SQL、类型、表达式、计算内核、状态和 Sink 提交协议，分别选择数据传输、调度与恢复策略。

这是 P4 的首个阻塞执行切片。任意批 DAG、多 Compute Hash/Broadcast、并行全局归并、外部 Hash Join、自适应并行度仍待实现；当前布局已有[持久 Coordinator 恢复](batch-coordinator-recovery.md)。两个 Stage 不是两个完整计划：Source 扫描、计算所需计算列并编码逻辑输入，Filter、Project、聚合、排序和 Sink 在 Compute 中执行。

## 启动与提交

从项目根目录运行以下两个进程，使用同一份二进制和共享本地文件系统：

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 1 --memory-bytes 16777216
./target/debug/lume start --batch-stages --batch-retries 2 \
  --worker http://127.0.0.1:8082 --web-address 127.0.0.1:8101 \
  --data-dir .lume/batch-preview
```

另一个终端提交 SQL：

```bash
./target/debug/lume sql --endpoint http://127.0.0.1:8101 --file examples/batch-stages.sql
```

打开 Console 的作业详情，可以看到 Blocking Shuffle、Source/Compute 的实际 Attempt、分区代数、物化行数与字节、失败记录，以及排序 Spill 指标。一个槽可运行此布局，资源按阶段复用；同时运行的其他作业仍可能占用槽。每个 Task 的内存配置加 8 MiB 报告预留需能被 Worker 接纳。

`--batch-retries` 默认为 2，允许 0..100 次恢复重试，Source 与 Compute 共用该预算；初次尝试不计入。准入资源不足会有界等待，不消费已运行 Stage 的故障预算。此布局只接受有界批计划。`--pipeline` 是另一种流式流水布局，流作业自动重启设置不用于批 Stage。

## 封存与固定输入

```mermaid
flowchart LR
  A[固定原始 Source 边界] --> B[Source 扫描与 Arrow 编码]
  B --> C[同步数据并封存分区]
  C --> D[确认 Source 终态并释放资源]
  D --> E[部署 Compute 校验并消费分区]
  E --> F[计算与 Sink prepare]
  F --> G[持久化 Final 决定]
  G --> H[幂等提交并回收 Shuffle]
```

恢复链下的 `shuffle/input.json` 在读取第一条记录前发布。它保存 Job、计划/配置指纹和原始 Source 状态：文件清单与内容校验，或 Kafka 已枚举分区的开始/停止 offset。重新生产读取这份边界；之后新增的文件、分区或消息不会被当作本批的新输入。原文件变化、Kafka 数据过期等使固定输入无法重读时，明确失败。文件源依赖稳定输入，不提供外部文件系统的原子快照。

以下描述默认 Forward；Hash 集合的 v8 部署、集合封存与批图 v2 见 [多分区设计](hash-partition-sets.md)。

生产者先写 `.data-<attempt>.pending`，数据同步并发布后才写 `sealed-<attempt>.json`。协调器只接受实际成功的生产 Attempt 和它返回的唯一 manifest；Compute 不读取 pending 文件。manifest 含版本、Job/Attempt、计划/配置指纹、Schema、固定边界校验、文件大小、行数、帧数、整体 SHA-256 和原 Source 的结束位置。

数据格式为 LUMESHF1。每帧包含长度、顺序号、SHA-256，以及独立的 Arrow IPC 批；负载最多 256 KiB、IPC 元数据最多 64 KiB。编码超过帧预算时拆分行批，单行仍超限则明确失败。元数据文件限制为 2 MiB。消费前验证完整文件，消费时再次验证逐帧长度、顺序、校验、Schema 和结束行数，避免校验后发生损坏却继续发布结果。

Source 和 Compute 仍有各自的 Arrow 批、连接器和报告缓冲；这些边界与资源预留不构成进程 RSS 硬上限。排序和磁盘聚合沿用各自预算，见 [批外部排序](batch-sort.md) 与 [状态后端](state-backends.md)。

## 重试与最终提交

核心 `BatchSchedule` 只决定 Pending → Producing → Sealed → Consuming → Completed 以及有界重试，不进行 I/O。集群适配器负责部署、确认实际 Attempt、等待写锁、校验分区与执行迁移后的动作。领域层不依赖 RPC、Arrow 或文件格式。

| 失败位置 | 下一步 |
| --- | --- |
| Source I/O 故障，没有封存分区 | 等待旧写入者退出，使用固定输入边界和新 Attempt 重新生产 |
| Compute I/O 故障，分区仍完整 | 保留 Source，使用新 Compute Attempt 重读同一分区 |
| 分区缺失或数据校验失败 | 标记失效，从固定输入重新生产，再重新计算 |
| 已有持久化 Final 决定 | 协调原 Sink 提交，禁止重新生产或重新计算；即使重试预算为 0 也先协调决定 |
| 校验/身份冲突或预算耗尽 | 明确失败，保留诊断产物 |
| Cancel | 先持久取消，再终止当前 Stage 并清理；已有 Final 决定先完成原提交 |

文件和事务 Kafka Sink 沿用 prepare → 持久决定 → 幂等 commit。失败 Compute 的未准备文件不会作为成功输出发布；Print 等不具备事务提交能力的外部副作用不保证重试时无重复。进度预览在新 Attempt 部署时清空，失败 Attempt 不与成功结果混合。

Final 中保存原 Source 的结束位置，不保存 Shuffle 的读取游标。作业成功只表示最终提交完成，不依赖保留临时分区。成功和取消时清理该链下已知 Shuffle 文件；清理失败在 `checkpoint_cleanup` 中报告。Final 显式重放也清理原恢复链的遗留分区，而不是新 Job 的目录。失败图的产物保留，尚无空间配额或手动释放流程。

该布局不提供周期 Checkpoint、Savepoint 或 Stop with Savepoint，原生能力分别公布 `checkpoint=false`、`savepoint=false`、`restore=true`，恢复范围为 `batch_final_commit`。已有 Final 可以显式恢复，包括 Source 已消失时；CLI 的该布局已支持没有 Final 时的 Coordinator 原图自动恢复、持久重试预算与终态结果历史，见 [持久批图](batch-coordinator-recovery.md)。最多 100 条详细 Stage 失败记录与旧 Task/PID 报告仍在进程内。

## 协议、界面与验收

新增 Lume 原生 v5 Stage 部署与 resources 诊断，保留冻结的旧 WirePlan、v1/v2/v3 执行和控制协议、v4 Checkpoint 编码。v5 resources 查询只读，不 ACK、准入命令或续租。持久批图另要求 v6 retirement 支持。REST 与 Worker 协议均不映射 Flink API。

Console 显示两阶段进度、实际部署、失败记录和最终提交恢复能力。Source 的封存行数/字节是该代产物的记录；回收后 Stage 显示“已完成并回收”，不将历史物化量解释为当前磁盘占用。详情中的 `shuffle` 是最近一次生产诊断，并非实时文件清单。

```bash
python3 scripts/batch_acceptance.py
python3 scripts/batch_coordinator_acceptance.py
LUME_KAFKA_BATCH=1 python3 scripts/kafka_acceptance.py
```

原生批验收覆盖 8192 条宽 Unicode 记录、约 8.6 MB CSV、4 MiB Task 配置和 16 MiB 单槽 Worker：丢失准入响应、分区删除/损坏、消费中途损坏、原 Source 消失、Compute SIGKILL、Final 决定/提交后 SIGKILL、预算耗尽、取消与真实 Console。检查物理文件全部行，不能以截断的 UI 预览验收输出。

Kafka 扩展使用隔离真实 broker，补充固定 latest 边界后的分区重算，以及最终决定/提交后实际 Compute Worker SIGKILL；重放后以 `read_committed` 验证唯一物理记录。它与原 Kafka 验收共同报告，前三个旧提交故障生成器仍为本地内核，不能外推为任意分布式故障保证。
