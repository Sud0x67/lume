# 多输入门控与 v3 接收端

状态：多输入领域状态机与现有单通道 v3 集成已完成限定验收。该专项是 P3 流式多输入的前置实现；后续 [完整单任务流式 UNION ALL](stream-union.md) 已接入多读取器和 CPF9 位点向量。后续 [v21](multi-source-network.md) 已接入跨 Worker 多 Source 部署与全局 Barrier epoch，流 Join 仍未开放。SQL 与 Lume Native API 的兼容边界保持不变。

## 状态机与切面

`lume-core::InputGate` 持有固定拓扑、每通道序号、投递记录游标、批边界、水位、空闲/EOF 和 Barrier 状态，不依赖 Arrow、RPC DTO 或连接器句柄。拓扑为 1..4096 个不同通道，Barrier 关联标识最多 256 字节。

全部 Source Ready 之前不能投递数据，初始切面仅在各通道首个 Ready 后可取。序号连续，游标不回退；同一原批的分片目标游标固定，闭合批的实际投递行数必须恰好到达游标。Progress、Idle、EOF、Barrier 不得跨越未完成批次或增加记录数。拒绝事件不消耗序号、epoch 或进度。

record_position 是生产者投递记录的游标。现有 v3 Source 直接输出与 SourceState.offset 一一对应；未来 Filter/Join 等非一对一算子的交换须使用独立投递游标和原 Source 位点向量，不能用本游标代替所有叶连接器切面。

首个 Barrier 固定 epoch、用途和关联标识，并阻塞本输入；其他输入继续处理前序数据，直到收到相同标记或已经 EOF。Idle 输入仍须参加 Barrier。全部活跃输入对齐后才可取得逐通道切面；完成命令必须与整个标记一致，不能因周期点完成而释放另一个手动操作。

EOF 只结束本通道，全部 EOF 才结束输入，不用 i64::MAX 时间戳代替结束。失败后本 Attempt 冻结，由外层取消并从此前决定重建；当前没有对齐超时后跳过旧 Barrier 继续执行的 abort/subsumption 协议。

## 水位与空闲

水位取已追齐、活跃输入的最小值且不倒退，未知输入在首个水位或 Idle 前阻止推进。Idle 输入退出最小值计算；恢复活跃后若落后于已发出的水位，须先追齐，不能重新阻塞其他输入。

全部空闲时，只有最后活跃输入原本决定当前水位，才尝试推进到已知最大值。仅恢复 Active、无水位数据或未增大的旧水位，不会自行补发历史较大水位。实现与 [固定 Flink 2.0 StatusWatermarkValve](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-runtime/src/main/java/org/apache/flink/streaming/runtime/watermarkstatus/StatusWatermarkValve.java) 的实际运行结果逐步核对；这不计作 SQL 查询覆盖。

## 接入现有 v3

RemoteInput3 使用单通道 InputGate。适配器保留原绑定、序号、摘要和 Arrow 校验，再按实际 RecordBatch 行数核对游标与原批边界；不能仅凭 Source offset 单调，就把未交付行藏进快照。错误终止该图，不产生部分 Checkpoint 或 Final。

Ready 初始化核对原 SourceState，非终态 snapshot_cut 核对类型、已对齐标记与实际 offset；snapshot_completed 在发送解除阻塞 ACK 前核对原命令的类型与关联标识。

v3 Wire 没有全局 epoch，这里仅使用本 Attempt 内的单通道轮次，不能当作跨 Source 标记。后续 v21 使用独立版本接入公共 epoch、所有 Source 的 Ready/初始切面和持久恢复向量，见 [多 Source](multi-source-network.md)。原有 v3 的 Console checkpoint_scope 仍为 source_compute_aligned。

部署、Arrow 帧、控制命令、Plan、Checkpoint 与日志 DTO 未改版。真实 pre-gate Source 加新 Compute、新 Source 加 pre-gate Compute 均通过 Stop/恢复。后续完整单任务的多输入 SQL 使用独立 Worker20 能力协商，见 [流式 UNION ALL](stream-union.md)；本专项冻结的 v3 网络 DTO 仍不承载多 Source 图。

## 可重建验收

```bash
cargo test -p lume-core --test input_gate -- --nocapture
cargo test -p lume-cluster barrier::tests
cargo build --workspace --bins --examples
python3 scripts/flink_input_gate_acceptance.py
python3 scripts/input_gate_acceptance.py
python3 scripts/barrier_acceptance.py
LUME_KAFKA_CUMULATE=1 LUME_KAFKA_INTERVAL=1 python3 scripts/kafka_acceptance.py
```

固定 Flink 程序直接创建 2.0.0 WatermarkValve，对照 1..4 输入的 36 条轨迹、4,128 个水位/Idle 状态；Java 类、JAR、输入、参考结果和原生探针均有摘要。领域测试遍历三输入的 540 种有效 FIFO 交错，验证同一完整切面、EOF 和单调水位。

新增 10 项领域、2 项适配器测试，全工作区 285 项通过。8 组实际进程包含六种合法绑定/序号/摘要下的错误帧：Barrier 跳位点、提前批尾、分片目标位点变化、未闭合批插入 Progress/EOF 和重复 Ready。逐项核对任务失败、磁盘无 Checkpoint、无已发布文件及资源归零。另两种真实新旧 Worker 组合恢复后分别逐行验证 480 个物理窗口。

Console 专项展示实际错误、两个 Worker PID 和空恢复点；常规浏览器 12 项通过、37 项专用环境跳过。现有 v3 一致切面 6 组、旧 v2 流水 11 组、Coordinator 18 组、SQL 注册表 12 组、自动批 22 组和 Kafka 23 项回归通过，格式/Clippy/架构、前端构建和 HTTP 通过。

报告为 test-results/input-gate-acceptance.json、flink-input-gate-acceptance.json 和 input-gate-summary.json。本报告仍只证明当时的 v3 集成；后续 v21 多 Source SQL/全局切面的独立验收见 [网络执行](multi-source-network.md)。完整 P0–P7、Hash/Broadcast 流交换和更多状态参与者提交继续推进。
