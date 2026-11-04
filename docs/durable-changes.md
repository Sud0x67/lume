# 变更关系 SQL 的持久协调

Worker26 将 Plan9 接入 `--durable-jobs` 的完整计划布局。Coordinator 保存原 SQL、计划、作业身份、控制意图、操作回执和重试预算；重启后继续使用同一 Job。SQL 会话与提交 key 同时持久化，Console 和 CLI 使用 Lume 原生 API。

## 运行

```bash
cargo build --locked --workspace --bins --examples
npm --prefix web/lume-console run build
# 独立终端启动两个 Worker。
./target/debug/lume worker --rpc-address 127.0.0.1:8152
./target/debug/lume worker --rpc-address 127.0.0.1:8153
# Coordinator 使用固定数据目录。
./target/debug/lume start --durable-jobs \
  --worker http://127.0.0.1:8152 --worker http://127.0.0.1:8153 \
  --restart-attempts 3 --restart-delay-ms 1000 \
  --data-dir .lume/durable-changes-preview --web-address 127.0.0.1:8151
./target/debug/lume sql --endpoint http://127.0.0.1:8151 --file examples/stream-outer-join.sql
```

持续流去掉两个 number-of-rows 后可使用 Savepoint、保存并停止和恢复。Coordinator 使用原数据目录重启时保留原作业与操作。已完成作业恢复查询视图，运行中作业按原预算恢复，已保存的停止或取消意图继续生效。

本轮开放 Plan9 流任务的持久完整计划布局；每个作业仍为一个 Worker Task、并行度 1，依赖共享本地文件系统。有界关系批作业继续使用完整 Worker 或批 Stage 布局，各自的恢复能力按相应协议验收。

## 独立的协议边界

| 契约 | 内容 |
| --- | --- |
| Worker25 | 原有 Plan9 完整任务部署，不新增 options 字段 |
| Worker26 | 明确携带生命周期 options，支持初始零切面、固定 Source、提交协调和读前 Stop |
| 控制协议 v3 | 沿用关联标识与事件序号，v26 任务新增可失败的快照尝试 ACK |
| 原生 SQL 快照 | 继续使用 sql_change_task/version2，无需扩展 CPF |
| 作业日志 v4 | 以独立摘要域绑定 Plan9、控制记录和执行身份 |
| SQL 事务日志 v4 | 在作业发布前即标记 Plan9 事务，防止旧 Coordinator 重建旧版作业 |

v1/v2/v3 日志保留原解释。正确摘要下的旧版重标不能携带新的 Plan9 持久执行。真实历史 Coordinator 对 v4 在部署前报未知版本；历史原生 SQL 读取器仍可读取当前 version2 Final，不重新发布日志。

运行选项位于引擎适配器的独立值类型模块，网络信封负责转换；领域和应用层不依赖 Worker DTO。原生决定的发现、描述和锁检查使用本身的路径与读取器，不能套用旧 CPF 的文件名或数据结构。新模块依赖与原生恢复路径纳入架构检查。

## 恢复状态机

1. 提交事务先持久保存 SQL、会话、原提交 key 和冻结计划，再发布作业。事务或首个作业落盘后退出，重启仍返回原 Operation/Job ID。
2. 初次执行固定各 Source 选择，在第一条输入前保存并确认零切面。没有决定但已有 Source genesis 时，恢复复用原选择。
3. 首次读取前已有 Stop 意图时，保留初始 Checkpoint1，再保存 Stop2；两个切面的 Source 位点均为零。取消意图禁止启动新的输入读取。
4. 正常保存点排空原始批及其全部派生变更，按“尝试准备、持久化决定、提交、上报完成”推进。v26 的尝试与提交边界等待确认，协调器写失败传回任务。
5. Coordinator 重启先按原所有者身份退役 Task，再取得原生写锁，读取最新决定并核对已登记位置。恢复前不重新编译 SQL，也不重新选择已固定的输入。
6. 非终态恢复核验图状态、输出前缀与所有活跃输入，读取器真正就绪后才完成 Restore 操作。输入被修改时，Operation 和 Job 均失败。
7. 已决定的 Final、已认领 Stop 或取消协调使用 reconcile_only：核验状态并完成已决定输出，不打开 Source、不产生新切面。作业终态沿用既有控制规则。

原生路径对 Restore 别名规范化，避免同一文件的不同路径被当作不同切面。已经准入 Restore、但尚未登记 last_point 的作业，也必须在恢复链丢失时失败；不能回退为新作业读取 Source。已决定的输出与未读取输入分别处理，Source 不可用不会使有效提交决定失效。

## Console 与控制

Console 显示真实 Worker PID、关系变更恢复范围、持久作业阶段与重试预算。保存点与停止操作按持久 Operation 查询；页面刷新、Coordinator 实例变化与原请求重试复用已有身份。SQL 会话关闭不取消独立作业。

浏览器验收在保存并停止后实际 SIGKILL Coordinator，以同一地址和数据目录重启，刷新页面查询原保存点操作，再恢复并停止持续流。结果按两个真实 Source 位点独立计算，桌面与窄屏截图保留。

当前仍保留全部原生决定；启动以最新决定恢复管理视图，完整运行事件历史、恢复点索引与回收继续推进。没有提供 HA、多领导者接管或跨机器文件传输。

## 验收

```bash
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all --check
python3 scripts/check_architecture.py
LUME_CHANGE_SQL_REUSE_REFERENCE=1 python3 scripts/durable_changes_acceptance.py
LUME_CHANGE_SQL_LAYOUT=durable python3 scripts/change_sql_browser.py
python3 scripts/durable_changes_regressions.py
python3 scripts/durable_changes_summary.py
```

专项覆盖普通操作/终态重放、四类 Coordinator 决定边界、读前 Stop/Cancel、SQL 事务与作业落盘边界、Restore 准入后丢失决定、三处 Worker 强杀、14 项固定 Flink 2.0.0 SQL、非法部署、旧 Worker 能力拒绝和活跃文件变化。系统调用测试在真实 rename/fsync 后停止进程，不修改日志冒充提交。历史接受报告由回归脚本原样恢复。

最终报告 test-results/durable-changes-summary.json 绑定具体构建、日志、恢复决定、状态、输出、浏览器与本地预览身份。完整 P0–P7 未完成：Plan9 流水和 RowOp 数据通道、多分区状态、Kafka/外部变更 Sink、窗口撤回、共享生产者、Upsert、保留/回收、HA 及其余 SQL 能力继续实现。
