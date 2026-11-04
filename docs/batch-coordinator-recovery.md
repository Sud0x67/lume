# 批作业的 Coordinator 持久恢复

`lume start --batch-stages` 已在现有单 Forward 分区布局中接入持久准入和自动启动恢复。使用原 `--data-dir` 重启 Coordinator 后，作业沿用原 Job ID、SQL、绝对路径、配置、提交时间与重试预算；客户端无需重新提交 SQL。已完成作业从持久结果重建列表和详情，不重新部署。

批图现保存可选 Hash 分区规格；v2 校验覆盖 Graph 与 Hash，旧 v1 明确按 Forward 读取并在修改时升级，详见 [Hash 分区集合](hash-partition-sets.md)。这是批布局的实现范围。流作业可选持久管理见 [完整计划/v3 恢复](coordinator-recovery.md)。SQL 会话、Operation/幂等键和完整历史事件尚未持久化；多分区批 DAG、远程元数据服务与 HA 仍按整体设计推进。

## 启动和恢复

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 1 --memory-bytes 16777216
./target/debug/lume start --batch-stages --batch-retries 2 \
  --worker http://127.0.0.1:8082 --web-address 127.0.0.1:8101 \
  --data-dir .lume/batch-preview
./target/debug/lume sql --endpoint http://127.0.0.1:8101 --file examples/batch-stages.sql
```

Coordinator 被 SIGKILL 后，用相同的绝对数据目录再次启动即可。可更换 Worker 进程和工作目录；连接器与状态目录在准入时固定为绝对路径。原数据、分区、快照和事务日志仍需位于可访问的共享本地文件系统中。新进程的 `--batch-retries` 只影响新提交，不能重置旧作业已使用的次数或原始上限。

同一数据目录同时只允许一个批 Coordinator。`batch-coordinator.lock` 是运行时生命周期内持有的 OS 文件锁，第二个实例在启动时失败；重启不删除锁文件。旧版本已有的无图日志作业不会自动导入，仍可显式重放其 Final。

## 持久事实与依赖方向

应用层定义 `admit_execution`、`recover_executions`、`cancel_execution`、`finish_execution` 与部署前意图端口；统一负责新作业和恢复作业的生命周期。领域 `BatchSchedule` 持有阶段顺序、代数和重试规则，并验证恢复计数。集群适配器实现 `BatchStore`，负责 DTO、校验、文件写入和 Worker 网络操作。HTTP handler 不持有日志或调度规则。

每个 Job 在 `<data-dir>/checkpoints/<job>/batch-graph.json` 保存：

- 独立版本 2 信封（显式读取旧 v1）、SHA-256、单调修订号及目录/Job 绑定。
- 冻结 WirePlan v1、执行/状态配置、SQL、原路径、保留策略和提交时间。
- 当前 Stage 状态、代数、已使用次数和固定上限、已接受的生产 Attempt。
- 每次远程部署的 endpoint、Worker 实例、Coordinator、Attempt 和角色。
- 取消意图、Coordinator 恢复次数，以及终态结果或错误、结束时间。

准入先写日志再入队/返回 Job；部署先写意图再发 RPC，覆盖“Worker 已接受但响应丢失”的窗口。Source 成功后先校验唯一返回的 manifest，再持久接受分区。阶段迁移和重试计数在下一次调度前保存。取消先保存意图再确认，包含尚未开始运行的作业。终态结果在应用层公布完成前保存。

每次修改写新的临时文件，执行文件 sync、同目录 rename、目录与根目录 sync。编码/解码上限为 8 MiB；最多 1024 个图、每图 1024 条部署意图。图写入失败会封闭本进程后续写入，阻止在不确定的修订上继续部署。重启校验最新正式文件，不回退临时文件或忽略损坏日志。这些上限不是全进程 RSS 保证，也尚无自动归档/配额或日志删除管理。

## 启动恢复顺序

1. 取得批 Coordinator 锁，读取并校验完整图注册表。损坏或不匹配的日志会阻止服务启动，且不会在校验过程中部署部分作业。
2. 终态图直接重建结果、指标、文件和错误；成功图从最新 v4 Final 重建恢复点视图。未持久保存的旧 Task PID、详细 Stage 报告和控制票据不会被伪造。
3. 对未终态图，使用日志中的旧身份调用 v6 retirement。它请求取消、不 ACK、不续租；`done` 表示内核执行线程已退出，而非仅仅租约过期或资源预留为零。
4. 无法联系的旧 Worker 经过旧租约宽限，再检查恢复链 writer.lock。仍持有锁时失败关闭。Worker 的内核在取得锁之后重新检查租约，阻止已退休 Task 稍后获得锁再打开 Sink 或提交。
5. 优先寻找最新 Final：存在则重放原提交决定，禁止重新生产/计算，不消耗 Stage 重试预算。
6. 没有 Final 时，恢复阶段与接受记录。活动阶段恢复消耗原有重试预算；分区完整则新 Compute 复用它，缺失/损坏则新 Source 按原 `shuffle/input.json` 重建。没有被接受的生产者不能只凭磁盘上某个 manifest 猜测成功。
7. 所有新 Attempt 包含新的 Coordinator 身份，避免进程序号归零后复用旧 Worker 准入身份。

Source 的第一条输入之前已保存原边界；后加文件、Kafka 消息或分区不会进入重建批次。尚未开始 Source、也没有首次读取的图可以进行初始边界选择。文件变化、输入过期或身份冲突明确失败。

已保存 Cancel 且没有 Final 时，启动后只退休旧 Task 和回收分区，不再部署 Source/Compute。Final 已持久决定则先完成原提交；它在与 Cancel 的竞态中优先，最终作业可成功。Print 等非事务副作用仍允许重试重复，提交保证见 [批 Stage](batch-stages.md)。

## API、Console 与边界

原生作业详情新增可选 `batch_recovery`：日志位置/修订、阶段/代数、重试次数/上限、Coordinator 恢复次数和取消意图。Console 显示“批作业持久恢复”。这些字段来自当前权威图日志，不据此生成虚假的旧进程部署信息。

显式 Restore 仍只接受 Final，`checkpoint_scope=batch_final_commit` 保持不变；图日志用于启动自动恢复，并非手动 Savepoint。仍不提供批周期 Checkpoint、Stop with Savepoint 或任意阶段分叉恢复。新的 v6 retirement 独立于 v5 Stage 和冻结执行/Checkpoint DTO，持久批部署要求 Worker 支持它，并在替换 Worker 部署前重新确认能力。

目前是共享本地存储和合作式租约下的单写者恢复。OS 锁与租约不等于跨网络分区的共识领导权；不承诺 HA fencing、远程租约服务或多 Sink 原子事务。流布局可选 `--durable-jobs`；未开启时仍显式跨 Coordinator 恢复。会话和请求幂等键尚未恢复，客户端不能把自动恢复理解为可无条件重新提交旧 SQL。

## 本地验收

```bash
cargo test --workspace --offline
python3 scripts/check_architecture.py
python3 scripts/batch_coordinator_acceptance.py
python3 scripts/batch_acceptance.py
```

新增 9 组真实故障验收：封存复用、缺失重建且排除后来文件、Final/零预算、Final 与持久取消竞态、Coordinator/Worker 同时丢失、部署前故障、未接受 Source 重建、取消抑制重调度，以及连续两次崩溃耗尽原预算。成功场景检查 2048 条完整物理输出、同一 Job 和时间、换工作目录恢复及再次重启不部署。还验证重复 Coordinator 拒绝、损坏最新日志拒绝和真实浏览器历史视图。

报告为 `test-results/batch-coordinator-acceptance.json`，截图为 `test-results/console-batch-coordinator.png`。该新增套件使用文件 Source/Sink；Kafka 事务与固定 offset 的既有验收独立报告，不将文件 Coordinator 故障套件外推为所有 Kafka 故障组合。
