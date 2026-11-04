# 独立 Worker 的变更关系 SQL

Worker25 将 Plan9 接入默认完整计划布局：一个 SQL 作业部署到一个独立 Worker Task，在该 Task 内协调多个 Source、Join、聚合与原生日志，并行度为 1。SQL 以固定 Flink 2.0.0 为对照，Console、CLI 和管理接口使用 Lume Native API。

## 启动与运行

```bash
cargo build --locked --bin lume
npm --prefix web/lume-console run build
# 两个独立终端启动 Worker。
./target/debug/lume worker --rpc-address 127.0.0.1:8142
./target/debug/lume worker --rpc-address 127.0.0.1:8143
# 第三个终端启动 Coordinator。
./target/debug/lume start --worker http://127.0.0.1:8142 \
  --worker http://127.0.0.1:8143 --restart-attempts 3 --restart-delay-ms 1000 \
  --data-dir .lume/worker-changes-preview --web-address 127.0.0.1:8141
# 另一个终端提交相同关系的流、批版本。
./target/debug/lume sql --endpoint http://127.0.0.1:8141 --file examples/stream-outer-join.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8141 --file examples/stream-outer-join-batch.sql
```

流版本维护撤回关系，批版本在有限输入结束后返回最终关系，两者最终均为四组 n=25。持续流可去掉 number-of-rows，通过 Console 的 Savepoint、保存并停止和恢复操作推进。Console 显示真实 Worker PID、关系图、物化结果与“关系变更状态恢复”。

部署要求共享本地文件系统：各进程访问相同绝对路径的输入、状态、恢复点和内部日志。相对路径按 Coordinator 工作目录归一化。跨机器文件传输和对象存储继续实现。

## 协议与准入

新增 change_wire 适配模块，不向领域或应用层引入网络 DTO。部署校验与恢复元数据读取在 Worker 阻塞执行池完成，计算在已预留的任务线程运行。架构检查将该模块纳入无环依赖图。

`GET /rpc/v25/info` 声明 Plan9、sql_change_task/version2、whole_plan 和 control_protocol=3。客户端在初次连接和故障后的实例刷新时分别核对能力；不能从 Worker24 的内连接能力推断支持外连接撤回。混合版本集群只向具备能力的 Worker 部署。

`POST /rpc/v25/tasks/deploy` 信封只有 version 和 base；base 携带完整 Plan9、身份、配置、存储上下文与原始 SQL。额外的 stage/options 字段即使为 null 也拒绝。旧式核仅作进程内资源/控制载体，执行始终使用完整 Plan9。实例、计划、资源与恢复绑定校验通过后才预留任务；同一 Attempt 按完整信封摘要去重。

`POST /rpc/v25/recovery/descriptor` 显式支持 Plan1–Plan8 SQL 快照和新的 Plan9 原生 SQL profile；读取后继续检查计划自身的执行能力。旧描述与部署路由保持原有边界，不能通过版本重标接受新计划。

## 控制与恢复

初次输入前固定 Source 选择并持久化零切面。保存点排空原始批引起的全部关系变化，再导出状态、准备日志、持久化决定、幂等发布和报告完成。原生 profile/version2 沿用本地路径，不引入 CPF13，不修改既有 CPF12。

决定、提交、保存点上报和恢复就绪均通过有界队列等待 ACK。新 profile 的上报错误通过 v3 控制回执传回任务；旧 profile 的 Checkpoint 事件不因此获得新的回执含义。响应丢失时复用事件序号和控制关联，不能另建保存点冒充原操作成功。

恢复就绪要求关系状态、决定后的输出和所有活跃 Source 位点已经核验，并在读取新输入前获得确认。输入文件改变时，Restore 的 Operation 和 Job 均失败。协调器拒绝上报或就绪时，Worker 停止推进输入。

启用重启预算后，Worker 故障使用同一 Job 的新 Attempt，从最新原生持久化决定恢复；选择恢复点前等待原写者释放独占锁，没有恢复点时失败。实例变化后重新发现能力，降级到旧 Worker 时明确拒绝 Plan9。该机制依赖活跃 Coordinator；Coordinator 重启后的持久 Job/Operation 恢复仍需接入原生任务日志。

## 验收与边界

```bash
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all --check
python3 scripts/check_architecture.py
cargo build --locked --bin lume --example change_sql_process
LUME_CHANGE_SQL_REUSE_REFERENCE=1 python3 scripts/worker_changes_acceptance.py
LUME_CHANGE_SQL_LAYOUT=whole python3 scripts/change_sql_browser.py
```

复用参考结果前校验固定 Flink 2.0.0 runner、class、JAR、案例和结果摘要；不设置复用选项时重新运行 Java 参考程序。专项保留 SQL、Source 切面、状态与输出日志，按真实 Source 位点独立计算 FULL JOIN/COUNT 物理结果。

覆盖 14 个查询 × 流批、只读 EXPLAIN、Savepoint/Stop、六次回执丢失、显式恢复、重复 Final、旧路由与非法部署拒绝、真实 RPC 上报/就绪拒绝、输入变化、三个决定边界的 Worker SIGKILL、新旧 Worker 混用与同地址节点替换。Console 验证持续流两次 Stop、真实 PID、结果与桌面/窄屏。最终证据由 test-results/worker-changes-summary.json 绑定到具体构建。

当前支持追加文件/datagen/VALUES 和 SELECT/print/blackhole。完整计划的持久远程 Coordinator 后续已通过 [Worker26](durable-changes.md) 接入；流水、多分区 Compute 与批 Stage 仍在准入前拒绝 Plan9。Kafka Source、外部变更 Sink、窗口撤回、共享生产者、Upsert、状态分片与长期回收继续实现；所有原生恢复决定仍保留。完整 P0–P7 未完成。
