# 作业跨 Coordinator 的持久恢复

完整计划与 v3 Source/Compute 布局新增可选 `--durable-jobs`。它在 Worker 首次读取前固定 Source、建立零输入切面，并持久保存准入、部署意图、最新提交决定、停止/取消意图、重试预算与终态结果。Coordinator 被 SIGKILL 后，使用原数据目录启动即可恢复同一 Job，客户端无需重交 SQL。

这是共享本地存储上的单写者实现。控制 Operation 与控制 key 已有[持久日志](durable-controls.md)；SQL 会话、脚本 Operation/提交 key 也有[持久注册表](sql-journal.md)，完整事件历史仍未实现；不提供 HA 共识领导权、网络分区 fencing、多输入对齐或多 Sink 原子提交。

## 启动

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082
./target/debug/lume worker --rpc-address 127.0.0.1:8083
./target/debug/lume start --durable-jobs --pipeline \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --restart-attempts 3 --restart-delay-ms 1000 \
  --web-address 127.0.0.1:8091 --data-dir .lume/durable-preview
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/checkpointed-stream.sql
```

去掉 `--pipeline` 即为完整单任务计划，至少配置一个 Worker。v2 流水、`--local` 和 `--batch-stages` 不与此开关组合。阻塞批布局已有自己的[持久图恢复](batch-coordinator-recovery.md)。未开启 `--durable-jobs` 的原有布局继续使用原恢复行为。

自动继续运行需要正的 `--restart-attempts`。在本布局中，Worker I/O 自动重启与丢失 Coordinator 后继续执行**共用原 Job 的同一预算**；重启成功不会重置次数，更换 CLI 上限也不修改已有作业。默认 0 时，曾部署但未完成的作业不自动继续读输入；尚未部署的已准入作业可以完成初次调度，持久终态历史仍重建；已经决定的 Final、Stop 和取消协调不靠增大预算完成。

换工作目录重启时使用原数据目录的绝对路径。新提交保存当时的绝对连接器与状态路径；恢复作业固定其原计划、配置和原始策略。布局与日志绑定，不能直接把同一数据目录的完整计划改为两阶段图；需要另一数据目录中的显式 Restore。批/持久 Coordinator 共用兼容目录锁，不能同时持有同一根目录的控制权。

## 首次输入的持久边界

`genesis-source.json` 是独立版本 1、SHA-256 信封。它在任何输入 poll 之前保存 Job、计划/配置指纹和零读取状态：文件清单/大小/内容校验，或者 Kafka 的分区集合及起始 offset。元数据限制为 2 MiB。

初始化中断后复用这份选择，不重新解释 Kafka latest/group 或扫描后来新增的文件。首次选择还没有发布时，v7 的前置切面协议保证没有输入被消费，可以完成最初的持久选择。文件源仍要求外部输入保持原内容，不提供外部文件系统的原子快照。

完整计划在初始化状态与 Sink 后、首次 poll 前，持久化 Checkpoint 1，Source offset 为 0。两阶段图先固定 Source 并发送 Ready；Compute 安装状态/Sink 后才 ACK Ready，Source 随即发送初始 Barrier，直到它的快照与提交确认完成才读取数据。初始 Barrier 与手动快照分别保留请求关联，不能完成尚未执行的手动请求。

Source 持有 `source.lock`，Compute 持有既有 `writer.lock`。取得锁后再次检查租约，防止暂停的旧 Task 稍后获得锁再开始读取或打开 Sink。第一份 Checkpoint 后，恢复继续以最新 v4 决定中的 Source/状态为准，不依赖更早的 genesis 文件。

## 准入、历史和恢复顺序

应用层拥有生命周期用例，声明持久准入、快照请求、重启预算及终态端口。集群的 `DurableRuntime` 包装既有执行适配器；`Store` 只负责版本化事实，`journal` 负责有界读取、原子替换、sync 与目录锁，`retirement` 负责实际退休和最新决定读取。领域层不依赖文件、HTTP 或 Arrow。

每个 Job 的 `durable-job.json` 保存版本、校验、修订号、目录/布局身份、计划/配置、SQL、原 Restore 基础、提交时间、策略、重启记录、部署意图、取消/Stop、最新决定和结果。单文件上限 8 MiB，最多 1024 个作业、旧布局每作业 1024 条部署意图；v21 多 Source 使用独立作业日志 v3（最多 8192 条意图），保留规范 Task ID 与完整图部署/重启历史，详见 [多 Source 网络恢复](multi-source-network.md)；这些约束不是全进程 RSS 硬上限。

- 准入先同步日志，再排队与确认；部署先同步 endpoint/实例/Coordinator/Attempt，再发送 RPC。
- 重启先保存故障与预算消耗，再改变调度状态。恢复沿用保存的次数；新 Attempt 包含新的 Coordinator 身份。
- Checkpoint Decided 在 ACK 前写入最新决定记录；恢复 readiness 也有可拒绝的持久回调，日志写入失败不会被确认为可继续读源。
- 写入使用临时文件、文件 sync、同目录 rename、目录与根目录 sync。写失败后封闭当前 Store 的后续修改；重启校验最新正式文件，不回退旧临时文件。
- 启动先校验全部日志再排队恢复。已终态作业重建结果、指标、文件、错误、策略和实际保存的部署/重启历史，不重新部署。

未完成图先用旧身份调用 v6 retirement，不 ACK 或续租；`done` 表示内核退出。不可达旧 Task 经过租约宽限，再同时检查 Source/Compute 锁。取得锁后扫描最新决定并校验；若日志记录的决定已丢失，不回退旧点或重选输入。

最新 Final 只重放提交。普通切面先协调原提交、恢复 Source/聚合/时间状态，再报告 readiness，随后继续输入。还没有快照的 v7 流作业可以从已固定的零输入边界重建；其他布局不自动获得这一保证。Print 等非事务外部副作用仍允许重试重复。

显式从旧 Stop 保存点创建的新 Job 是继续作业。该 Stop 仅作为新 Job 的恢复基础；新 Job 自己没有 Stop 请求时，Coordinator 重启不会把它错误地再次判定为 Stopped。共享恢复链的旧点在历史视图中按最新记录失效，运行时仍再次执行最新点/写锁检查。

## Stop、Cancel 与提交竞态

Stop 和 Cancel 在 API 确认前持久化，覆盖已排队、尚未下发或尚未形成决定的请求。

| 已保存事实 | 启动处理 |
| --- | --- |
| Cancel，无决定 | 退休旧 Task，结束为 Cancelled，不重新部署读源 |
| Cancel，有普通决定 | 只协调该决定，不打开 Source，然后结束为 Cancelled |
| Stop 尚未形成决定 | 从最新切面安装状态，在下一条输入前产生 Stop 切面 |
| 本 Job 的 Stop 已决定 | 只协调提交并重建 Stopped 结果，无需 Source 仍存在 |
| Final 已决定 | 只协调原提交并完成，提交决定优先于后来的 Cancel/Stop |

“只协调”使用独立执行选项：完成已决定的 File/Kafka commit，恢复结果与指标，报告 readiness，直接返回；它不打开 Source、聚合工作库或新的 Sink。两阶段图只部署协调提交的 Compute，不重新部署 Source。

Stop/Cancel 意图与控制 Operation/key 现在一同持久化；Checkpoint/Savepoint 的身份与已观察关联也会重建，但结果无法证明时结束为 recovery_required，不自动重发原手动请求。原 key 的实例核对与 Restore 原子准入见 [持久控制](durable-controls.md)。

## 协议和界面

原生 v7 部署信封承载首次切面、固定源、停止前置与只协调选项，内部沿用冻结 v1/v3 执行/控制、WirePlan v1 和 Checkpoint v4。部署前重新确认 Worker 的 v7 能力；缺失能力不能先准入再忽略选项。该接口不兼容或映射 Flink REST。

Cluster 增加 `capabilities.durable_jobs`；作业详情增加 `durable_recovery`，包含修订、阶段、Coordinator 恢复次数、原预算/已用次数、控制意图和最新决定。Console 的“作业持久恢复”与原重启记录共同显示这些事实。SQL 会话与脚本回执现在也可恢复；会话快照和 Job 准入的发布顺序见 [SQL 持久恢复](sql-journal.md)。

当前端到端故障覆盖是完整计划和单 Source/Compute 的流作业；普通有界批查询可运行，通用批重算仍需更多故障覆盖，多分区批执行见后续计划。文件归档、目录配额、完整历史与手动日志删除管理仍待实现。

## 本地验收

```bash
cargo test --workspace --offline
python3 scripts/check_architecture.py
python3 scripts/coordinator_acceptance.py
LUME_KAFKA_PIPELINE=1 LUME_KAFKA_COORDINATOR=1 python3 scripts/kafka_acceptance.py
```

文件/状态套件共 18 组真实 Coordinator 故障：两种布局分别验证初始零切面、未上报周期决定、磁盘计算列窗口状态、零预算 Final、Stop 下发前/已决定、Cancel、连续崩溃耗尽原预算，以及从 Stop 创建的新作业再次崩溃后继续。成功输出逐行检查 3072 条物理数据；磁盘窗口跨越 1024 的中间切点，检查各窗口 count 与精确 Decimal sum。终态再次重启不得新增部署。浏览器检查实际重启后的历史视图。

Kafka 套件增加四组实际 Coordinator SIGKILL：完整计划/v3 各验证初始与未确认提交切点；起始 latest 固定为每分区 offset 10，停机期间消息全部保留，事务 Sink 最终恰好 40 条唯一 read_committed 记录。加原 15 项共 19 项检查。故障发生于 Coordinator 本身，原有三个本地内核提交故障生成器的证据范围保持独立。

报告：`test-results/coordinator-acceptance.json`、`test-results/kafka-coordinator-acceptance.json`；截图：`test-results/console-durable-coordinator.png`。测试临时恢复目录在退出时清理。
