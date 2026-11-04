# 活跃 Coordinator 下的有界自动重启

应用服务已经可以在流作业发生 I/O 故障后自动恢复同一个 Job。完整计划布局和默认 v3 Source/Compute 图都使用这条用例；默认关闭，通过原生部署配置开启。这不是 Flink REST 或全量 Flink 配置兼容项。

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082
./target/debug/lume worker --rpc-address 127.0.0.1:8083
./target/debug/lume worker --rpc-address 127.0.0.1:8084
./target/debug/lume start --pipeline \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --worker http://127.0.0.1:8084 --web-address 127.0.0.1:8091 \
  --restart-attempts 3 --restart-delay-ms 1000
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/checkpointed-stream.sql
```

attempts 表示初次执行之后最多进行的重启次数，上限 100；delay 是每次重启前的等待时间，上限 600000 毫秒。不会因一次恢复成功而重置本 Job 的预算。SQL 可配置周期 Checkpoint；已有手动保存点也可以构成恢复基础。

## 重启用例

1. 当前运行时结束失败 Attempt，停止图中其他阶段；不在收到一条部署超时后立即另起未知副本。
2. 应用服务检查 I/O 错误、流模式、剩余次数和取消/停止意图。符合条件时进入 Recovering，并保存错误与原 Worker/Attempt 身份。
3. 按注入的 RestartTimer 等待，Cancel 可以打断；HTTP 查询不承担调度或等待职责。
4. 运行时在共享恢复链目录取得 writer.lock，扫描最新持久化决定并校验 manifest。选择基于磁盘，不以可能丢失或延迟的 Checkpoint 上报为准。
5. 刷新配置地址上的 Worker 身份与 v3 能力，仅新 Attempt 使用新实例。已部署任务保留原身份和通道绑定；旧心跳响应不能覆盖已刷新身份。
6. 应用进入 Deploying，以同一个 Job ID、原计划和配置、最新决定路径重新执行。每次部署生成新的 Attempt ID 和数据通道绑定。
7. 新 Compute 再次取得恢复链锁并校验仍为最新决定，协调旧外部提交，恢复 Source、状态与结果视图，然后报告 readiness。此后才消费新数据。

单任务 writer 锁保证旧 Compute 尚未退出时不会并发写入；远程运行时会在租约窗口内等待它退休。锁无法取得、最新决定被破坏或恢复不兼容时明确失败，不回退到更旧位置。选择恢复点与实际恢复之间再次校验最新决定，避免选择后又产生新提交的竞态。

## 错误、控制与完成语义

- 自动重试 I/O 故障。语法、类型、未实现能力、资源预算、未确认的身份/所有权冲突、内部错误和 panic 不自动重试。
- 原地址上新 Worker 对旧身份返回 Conflict 时，额外探测其实例。只有确认实例已经更换，才把该冲突分类为 Worker 丢失；普通冲突仍失败。下游先报告上游身份变化时同样检查图中原绑定。
- 第一份持久化决定之前的失败不会重选 Kafka latest/group、文件清单等输入边界，而是明确失败。这是未开启持久作业管理时的行为；`--durable-jobs` 增加独立初始 Source 与前置切面，见 [跨 Coordinator 恢复](coordinator-recovery.md)。
- Cancel 与重启准入使用相同作业锁顺序；等待中取消不部署新任务。已经请求 Stop 的作业不自动重启。
- 旧 Attempt 中未完成的手动快照操作结束为 Failed 或 RecoveryRequired，不把旧请求悄悄转移给新 Attempt。请求 key 重放仍返回同一不可变结果。新的手动操作需等作业重新 Running。
- Restore Operation 的成功仍以恢复 readiness 为准，自动重启不会把已有成功结果改成失败。作业最终成功仍等待最终外部提交。

结果视图在恢复 readiness 时替换为保存的视图，避免将失败 Attempt 中尚未提交的预览叠加到恢复结果。文件和 Kafka 的输出保证继续依赖各自的重放与提交契约；Print 可以重复。

## Native API 与 Console

Cluster 返回 restart_policy；Job 返回 restart_policy、restart_count，详情的 restarts 记录 number、phase、scheduled_at、started_at、ready_at、restore_from、failure 和 previous_placements。当前 placements/exchanges 只描述当前部署，历史原进程保留在重启记录中。

Console 在执行图下显示预算、等待/恢复状态、失败原因、恢复位置、就绪时间和原进程。批作业显示不适用。恢复中的作业可取消，保存点操作要求 Running。

## 当前边界

本页的默认模式仍是存活 Coordinator 内调度。可选 `--durable-jobs` 已保存准入、初始源、重启次数、停止/取消与结果历史，支持跨 Coordinator 原 Job 恢复；Worker 故障与 Coordinator 丢失共用原预算。该模式也保存控制 Operation/key，见 [持久控制](durable-controls.md)；该模式也保存 [SQL 会话/脚本提交注册表](sql-journal.md)，仍没有 HA fencing。

仅使用启动时配置的 Worker 地址。可以使用存活备用节点，或在原地址启动匹配版本的替换进程；没有动态节点注册。资源准入拒绝不会被当作 I/O 故障无限等待。两阶段恢复仍是单 Source/Compute Forward 图，不包含多输入对齐或重分区；仍要求共享本地存储。

批作业的 Stage 重算、Shuffle 与初始边界已有独立实现，见 [阻塞批 Stage](batch-stages.md)；不能用流重启能力替代通用批 DAG。

## 本地验收

```bash
cargo test --locked -p lume-engine --test automatic_restart
python3 scripts/restart_acceptance.py
LUME_KAFKA_PIPELINE=1 LUME_KAFKA_RESTART=1 python3 scripts/kafka_acceptance.py
```

Rust 用例覆盖次数、错误分类、取消、Stop、旧快照请求和真实文件提交故障：第二个提交决定尚未上报完成便报错，自动选择它恢复，60 条物理行唯一；持有 writer 锁或破坏最新 manifest 时拒绝选择。

原生进程验收实际杀死 Source/Compute、在原地址替换实例、连续故障耗尽预算、使用完整计划备用 Worker、取消等待中的恢复，以及无保存点拒绝恢复。文件检查比较唯一物理行而非仅比较 UI 预览。浏览器展示实际失败进程和新执行图。

Kafka 扩展在已有真实 broker 套件后，单独开启自动策略，杀死真实 Compute Worker，在停机期间产生新数据；同一 latest-start Job 在存活 Worker 恢复，事务输出按 read_committed 验证 40 条唯一行。报告为 restart-acceptance.json、kafka-restart-acceptance.json；截图为 console-automatic-restart.png，均位于 test-results。临时恢复路径随验收清理。
