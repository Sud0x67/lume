# 两阶段 Forward 图的 Checkpoint、Savepoint 与恢复

当前 `start --pipeline` 默认使用 v3，支持一个 Source Task 与一个 Compute Task 的一致切面。Source 与 Compute 在不同 Worker 上执行，字节额度仍限制原始 Arrow 数据通道。这个能力覆盖当前单 Source、单 Forward 通道，不代表已实现多输入对齐、Hash 分区或 HA；有界流重启另见 [自动重启](automatic-restart.md)。

## 运行

先启动两个匹配版本的 Worker，再启动 Coordinator：

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082
./target/debug/lume worker --rpc-address 127.0.0.1:8083
./target/debug/lume start --pipeline \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --web-address 127.0.0.1:8091 --data-dir .lume-pipeline

./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/checkpointed-stream.sql
./target/debug/lume job savepoint <job-id> --endpoint http://127.0.0.1:8091 --wait
./target/debug/lume job stop <job-id> --endpoint http://127.0.0.1:8091 --wait
./target/debug/lume job restore --from /absolute/path/checkpoint.json --endpoint http://127.0.0.1:8091 --wait
```

`execution.checkpointing.interval` 仍在 SQL 中配置，周期点保留和手动点固定保留沿用现有策略。API 的 checkpoint_scope 为 source_compute_aligned；Console 按实际能力启用 Savepoint、保存并停止和恢复。完整计划布局继续使用 local_single_task。可用 `--pipeline-version 2` 显式运行旧的仅终态布局，v1/v2 冻结契约保留。

## 一致切面

1. Source 完成当前原始输入批，并按顺序发送全部拆分 Arrow 帧。周期配置或手动请求触发下一条 Barrier；它携带完整的当前 Source 位置、分区时间进度和可选请求标识。
2. Source 把 Barrier 排在前序数据之后，等待它被确认。在此期间不再轮询下一批输入，取消和租约控制仍可达。
3. Compute 按序处理所有前序数据，保持原批最后一帧才推进 Watermark 的规则。收到 Barrier 后固定 Source cut，不继续拉取数据。
4. Compute 保存聚合、DISTINCT、Timer/窗口状态、结果视图和时间进度，prepare Sink；核心 Checkpoint 状态机分别承认 Source cut 与 Compute 准备完成。
5. 唯一 Compute writer 持久化包含 Source 状态、计算状态和 Sink 句柄的完整 manifest/提交决定，再幂等提交并确认外部输出。
6. 成功完成后 Compute 才确认 Barrier；Source 随后继续读取。Stop 的 Barrier 确认后 Source 退出，Compute 返回 Stopped，已有窗口不因 Stop 被强行 EOF 关闭。

当前序号由持有恢复链锁的唯一 Compute writer 按 lineage 分配，Source Barrier 通过有序通道和请求标识关联。多源的全局 epoch 分配、汇集多个输入的 Barrier、多个状态参与者与多 Sink 提交仍需单独实现。

没有 Barrier 的输入不能保存非终态快照。不能以预读后的 Source offset 加尚未处理完的半批计算状态形成保存点。当前协议通过暂停源、排空前序帧来消除通道在途数据，尚无 unaligned checkpoint 或在途缓冲持久化。

## 手动请求关联

应用端口新增 SnapshotCommand，携带 kind 和可选 correlation_id。原生手动操作使用其 Operation ID，周期快照没有手动请求标识。

运行时在真正开始该次快照时调用 snapshot_started，再报告 Preparing、Decided、Completed 等事件。严格关联的用例只有在匹配原请求标识后才把快照编号绑定到手动 Operation；“命令已投递”不等于“本次快照已经开始”。

v3 控制信封携带命令序号、快照种类及请求标识。命令重放必须保持内容不变；一次有效 ACK、回调结果和命令准入在校验后一起生效。每个 Task 的活动快照与至多一个待执行请求分开记录，旧请求完成不会抹掉已经排队的新请求。

Compute 在 Preparing 事件的同一有序位置报告关联标识。响应丢失重投仍沿用原序号。一个周期 Checkpoint 即使在手动 Checkpoint 投递后完成，也不会使它提前成功。无效 cursor、回调 ACK 或改变关联标识的重放不产生部分准入。

本地运行与支持 v3 的完整计划远程运行也使用这条关联规则。连接只支持 v1 的旧 Worker 时保留旧控制模式，不将它声称为具有严格请求关联。

## 恢复与 Ready 握手

恢复先由 Compute 读取并校验已决定 manifest、取得恢复链互斥锁，并协调旧 Sink 提交。Source 此时等待初始化请求，不提前打开或消费输入。

Compute 请求 Source 初始化后，Source 按原始冻结文件清单、offset 和 Kafka 分区位置恢复并验证输入，发送 Ready。Compute 比较它与决定中的 Source cut，恢复计算状态、时间和结果视图后报告恢复 readiness；之后才确认 Ready，允许 Source 读取新的数据。

因此 Source 文件缺失不会阻止旧提交决定先完成，但会使恢复在 readiness 之前失败；不会把一部分外部提交撤销或把源校验失败显示为恢复成功。终态 manifest 的重放不需要 Source 新输入，仍能幂等完成已决定输出。

Checkpoint manifest 沿用已冻结的 v4 payload，Source cut 和计算状态都使用原有编码，不把临时网络队列或请求标识写成未经版本化的状态扩展。旧快照的显式迁移、最新决定限制、共享存储要求、状态归档校验和保留策略不变。

## 协议与边界

```text
GET  /rpc/v3/info
POST /rpc/v3/tasks/deploy
POST /rpc/v3/tasks/{attempt}/exchange
POST /rpc/v3/tasks/{source-attempt}/pull
```

v3 部署基于原始 v1 计划信封及 Source/Compute 绑定；v3 数据包显式包裹 v2 数据描述，并增加 Ready/Barrier 与请求标识。v3 控制响应在原有事件旁按相同序号附带快照关联信息。v1/v2 字段和枚举没有被静默扩充。

Source 与 Compute 的实例、Attempt、所有者、信用窗口、帧上限、校验与 5 秒控制租约仍生效。发送 Ready/Barrier 时生产者等待确认，数据 pull 不续 Coordinator 租约。进程被 SIGKILL 后旧 Attempt 不能在替换 Worker 上复活；从保存点显式创建新执行图。

目前没有持久 Coordinator、领导者 fencing、跨存储多 Sink 原子可见性或多输入对齐。运行视图、手动请求注册表仍在内存中。共享本地文件系统和连接器自身的重放/提交前提仍是保证的一部分。

## 验收

```bash
cargo test --workspace --locked
python3 scripts/check_architecture.py
python3 scripts/barrier_acceptance.py

# Docker 真 Kafka：恢复在真实双 Worker 图执行。
LUME_KAFKA_PIPELINE=1 python3 scripts/kafka_acceptance.py
```

原生验收实际暂停周期 Barrier、投递同种手动 Checkpoint、再暂停它自己的 Barrier，验证周期完成不满足手动请求；还丢弃 Ready 和已处理的 Barrier ACK 响应。覆盖 Savepoint/Restore 并发重试、磁盘 DISTINCT/SUM、Stop/恢复 readiness、提交决定后和外部提交后错误、Source 缺失、2048 条唯一文件记录，以及 Coordinator/Source Worker 的真实 SIGKILL 与终态重放。

真 Kafka 套件覆盖 offset、分区发现与 Watermark、事务隔离和事务 Sink；已有本地内核故障发生器生成三个真实 SIGKILL 切点，恢复与后续 SQL 校验运行在 Source/Compute 图上。它不替代多输入故障或自动恢复验收。

报告为 test-results/barrier-acceptance.json 和 kafka-barrier-acceptance.json，截图为 console-aligned-checkpoint.png。所有测试使用隔离临时目录，结束后删除，截图路径不作为长期保存点。


[输入门控](input-gate.md) 已集成进 v3：逐批记录游标与快照命令校验、540 种领域交错和实际 Flink 水位对照，以及真实错误帧的失败/空恢复点视图均已验收。多输入 SQL 部署、全局 epoch 与 Source 位点向量仍需实现。
