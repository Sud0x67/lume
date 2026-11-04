# 控制操作的跨 Coordinator 持久化

仅 Flink 2.0 SQL 是兼容面。本文描述 Lume Native API、应用端口与本地持久记录，不提供 Flink REST 或 SQL Gateway 协议适配。

## 适用范围

开启 `start --durable-jobs` 后，完整计划与 v3 Source/Compute 布局保存 Checkpoint、Savepoint、Stop、Cancel、Restore 的 Operation、原请求 key 与各 key 的准入实例。与[持久作业管理](coordinator-recovery.md)使用同一数据目录与单写者锁。

Cluster 声明 `capabilities.durable_controls=true`。控制响应新增 `persistent`、`origin_instance_id` 和 `request_instance_id`；`instance_id` 仍表示当前提供响应的服务实例。Operation 的逻辑 revision 不因服务重启增加，完成结果不跟随后续作业状态改变。

`--local`、未开启持久开关的完整计划/v3、旧 v2 与 `--batch-stages` 的控制注册表仍只在当前进程。阻塞批的图日志不等于控制 Operation 日志。该模式现在还有独立的 [SQL 持久注册表](sql-journal.md)，保存会话、Catalog 和 SQL 脚本回执/key。

## 应用边界与写入协议

应用层声明 `ControlJournal` 端口，定义准入、进度保存、别名、恢复、权威查询和历史快照查询。集群适配器保存版本化 DTO，HTTP 与浏览器只调用应用用例；核心状态机不依赖文件、serde 或 HTTP。

- Stop/Cancel 的 Operation 与执行意图在同一个原子文件替换中写入，然后才确认请求或改变内存执行视图。
- Restore 的新 Job 与 Operation 一起准入；写失败不会在内存注册孤立 Job 或操作。
- 已开始、请求与 snapshot ID 的绑定、决定、完成和 readiness 在相应确认之前保存。普通非门控报告的保存错误退出执行通道，不发送协议不接受的回调帧。
- 同一个操作的修改与写入串行，防止旧修订晚于新修订发布。查询读取已保存修订，不能将仅在内存中完成的状态返回为持久成功。
- 日志发布失败后 Store 封闭后续修改；未完成操作查询报告结果不确定，已保存终态仍可查询。重启重新检查正式文件，不使用临时文件猜测成功。

`durable-job.json` 升级为版本 2，校验覆盖 `(job, controls)`。版本 1 按旧校验读取，操作集合为空；第一次修改写为版本 2，不补造旧操作身份。未知版本、错误校验、重复操作/范围 key、错误归属和超限日志拒绝启动。WirePlan v1、Worker v1/v3 控制协议和 Checkpoint v4 不变。

沿用单文件 8 MiB、1024 Job、4096 Operation、8192 控制 key 的限制，暂不自动淘汰历史。它们是准入与编码上限，不是进程内存硬限制或长期归档方案。

## 实例与幂等键

同范围、同 key、同请求内容重放原操作，修改 action/location 返回 409。每个 key 记录自身最初准入的实例，包括复用在途 Cancel 的别名；别名不能换一个实例后重新归属。

携带旧 `Lume-Instance-Id` 的请求，只有磁盘已经登记该范围/key、原准入实例和内容完全一致，才允许重放。未知旧 key 返回 409，不产生新操作、Job 或快照。SQL 提交独立核对 SQL 注册表，不能借用控制日志中的 key 跨实例重放，见 [SQL 持久恢复](sql-journal.md)。

恢复已完成 Restore 的请求先查原 key，即使原 manifest 后来不可读，也返回历史结果。使用不同 key 是新意图，仍执行当前完整校验。无 key 请求不能通过重复 POST 获得去重保证。

CLI 使用原 `--request-key` 和 `--instance-id`；持久能力允许发给新实例，由服务核对登记记录。Console 在发送前保存原票据，刷新只做 GET，未知结果不会自动 POST。服务支持持久控制时可以显式重试原 key；无法核对的旧票据可由用户仅移除本地记录，此动作不撤销服务端效果。

## 重启后的结果判定

启动先重建全部操作、键、别名和占用，再启动作业。恢复通过原提交协调与 readiness 后才判定成功。

| 保存的事实 | 恢复处理 |
| --- | --- |
| 已终态 Operation | 原状态、结果、revision 不变，不重新执行 |
| 手动快照已绑定 ID，历史 manifest 与恢复进度可证明完成 | 协调后完成原操作，释放占用 |
| 已绑定 ID，但最新安全进度可证明没有该决定 | 操作失败，释放占用 |
| Savepoint/Checkpoint 关联或结果无法证明 | `recovery_required`，保留诊断，不重新发出原手动请求 |
| Stop 意图尚未形成快照 | 在新输入前继续原 Stop；记录准入时的最新点，禁止把此前的 Stop 基础点冒充本次结果 |
| 本次 Stop 已决定 | 只协调原决定，实际 Job 停止后完成原操作 |
| Cancel | 沿原意图协调，按实际终态完成或被 Final 取代 |
| Restore | 安装原恢复状态且到达 readiness 后完成；后续取消不改写已完成结果 |

周期 Checkpoint 不完成未关联的手动 Checkpoint。没有观察到开始的 Accepted 操作也可能因进程丢失进入 `recovery_required`，不能伪造 started_at。Stop 的所有权还检查准入基线，避免从旧 Stop 恢复的新 Job 再次 Stop 时复用旧点。

## 验收

```bash
cargo test --workspace
python3 scripts/durable_controls_acceptance.py
python3 scripts/durable_controls_browser.py
```

真实 Coordinator SIGKILL 覆盖完整计划与 v3 各 9 组：请求下发前、提交已完成但报告未达、周期/手动错序、Stop 基础点、Cancel 别名、Restore readiness、终态历史及原 manifest 不可用时的 CLI 重放。检查同操作、同 Job、修订不变、未知旧 key 被拒绝以及原手动命令没有重新下发。

浏览器实际丢弃已执行 Stop/Restore 的响应，并在刷新前杀死与重启 Coordinator；重试复用原 key，不新增 Job 或 Stop。另一个未到达服务端的请求跨实例后被拒绝，移除本地票据不创建快照。报告 `test-results/durable-controls-acceptance.json`；截图 `test-results/console-durable-controls.png`。

共享本地存储、合作式租约和 OS 锁仍不等于 HA 共识 fencing。完整事件历史、会话关闭/过期、长期归档与日志配额回收仍需实现。
