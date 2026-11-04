# 跨 Worker 的树形关系批 DAG

状态：本文范围已完成本地真实进程验收。完整 P0–P7 仍未完成。SQL 兼容 Flink 2.0，部署、日志、REST 和 Console 均使用 Lume 原生协议。

## 运行

```bash
# 两个终端，配置共享的本地文件系统。
./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 1
./target/debug/lume worker --rpc-address 127.0.0.1:8083 --slots 1

./target/debug/lume start --batch-stages --batch-retries 2 \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --web-address 127.0.0.1:8112 --data-dir .lume/relational-dag

./target/debug/lume sql --endpoint http://127.0.0.1:8112 \
  --file examples/join-batch.sql
```

同一条关系 SQL 的左右输入、Join、派生查询核和最终计算/提交可以部署到不同 Worker。单 Worker 单槽也可顺序完成。普通单输入批作业继续使用已有 Forward/Hash 布局。

本文描述 SQL 并行度 1 的 v12 关系图，每个算子只有一个任务；彼此独立的 Input、Kernel 和 Join 可并发运行。SQL 并行度 2..32 的 v13 [分区并行 Hash Join](parallel-join.md) 已独立开放，保留本文 v12/v5 格式。不接受关系作业的 `--batch-partitions`、`--batch-hash-key`、原分区并发选项或周期 Checkpoint。显式 [Broadcast Join](broadcast-join.md) 与 [有界批 UNION](union.md) 已使用独立协议版本开放。流式 Join、多输入 Barrier、共享子查询 DAG 和分布式全局归并仍需实现。

## 核心计划

核心 `RelBatchPlan` 从已绑定的 `RelInput` 树生成 Stage 图，不持有 RPC、Arrow 或存储对象：

- Input：叶查询核读取一个 Source，执行自身投影、过滤、聚合、排序等关系语义，并封存有类型结果。
- Kernel：派生查询核通过一个输入端口读取已封存结果。
- Join：通过两个有序且 Schema 匹配的端口读取结果，使用现有 Hash、磁盘分区或倾斜回退内核。
- Finalize：读取根关系的封存结果，执行最外层计算并拥有唯一外部 Sink。

每个阶段保留原始叶 Source 身份。核心 `BatchDag` 校验端口、Schema、闭环、最终发布边界和依赖闭合的完成切面；调度器调用 `ready`，不能用任意完成数量判断后续阶段可运行。

## 就绪队列与资源限制

调度器维护已封存产物与在途 Stage 两个集合，在依赖满足后启动独立任务。一个阶段完成并校验封存结果后立即解锁其后继，不等待其他独立分支完成；没有整层屏障。最后只启动一个 Finalize，用户 Change、快照决定和外部 Sink 仍由它独占。

驱动并发上限为所有健康且具备 v12/所需计算列能力的 Worker 容量之和，最多 32。每个 Worker 的容量按 `min(slots, memory_bytes / (task_budget + report_reservation))` 计算。实际准入还要检查其他作业的占用，不能把容量估计当成已预留资源。单槽或只能容纳一个任务预算的 Worker 顺序复用资源。

只有远程部署明确拒绝资源准入，才允许在 8 秒内等待并重试；复用同一个 Attempt，并且每个 Worker 身份只持久记录一次部署意图。这个等待不消耗图的 I/O 故障重试预算。请求结果不确定时仍绑定原 Worker 协调，不能转移后重复执行；已准入任务的 `ResourceExhausted` 是执行失败，不进入准入等待循环。

任一私有阶段失败，调度器停止启动新阶段，向其余在途任务传递取消并排空全部驱动响应，再进入原来的退休/重试或最终决定协调流程。已经封存的独立成功结果仍可按原规则采用。部署状态持久化失败也会立即中止在途任务，不等输入结束再发现写入器已封闭。用户取消也会传播到所有在途任务，不发布部分用户结果。

最多 32 个任务驱动通过容量为 32 的事件通道向调度线程报告；应用 Observer 仅由调度线程调用。私有阶段的图视图刷新做 250 ms 节流，完成事件立即刷新，避免每个驱动重复重建全图。这些改动沿用 v12 部署、v1 产物和 v5 批图日志，没有改变持久格式。

零列投影仍保留行数，派生表的 DISTINCT/聚合/ORDER BY/LIMIT 不会因裁剪而丢失。宽 Decimal 使用类型化 WirePlan v2 与 Arrow IPC，避免通过中间浮点 JSON 转换。

## 初始边界与不可变产物

开始读取记录前，由 Prepare 任务分别捕获所有叶 Source 的文件清单/内容身份或 Kafka 分区起止位置，持久化完整初始切面。各系统之间不保证事务时间点一致；所有后续阶段及重算复用这份已持久化的边界。

初始切面绑定计划、配置、状态设置、Job 和原捕获 Attempt。已记录的切面损坏时明确失败，不重新选择 latest。未产生完整初始切面前不会运行 Input 阶段或写用户结果。

私有阶段将结果封存在 `<checkpoint-root>/<job>/relations/stage-<id>-<attempt>/`。元数据记录格式版本、计划指纹、原始切面身份、有序父产物引用、Schema、文件校验、输出行数和各 Source 的实际消费位置。数据文件使用已有 LUMESHF1 有界 Arrow 帧格式。文件和 manifest 封存后不可变。

使用产物前验证其身份、端口、原始 Source 边界、文件和数据帧。只有在部署前已持久记录过的 Attempt 才能成为采用候选；子产物必须引用本次选中的确切父产物。正常运行、取消与故障时遵守 Worker 槽位、字节预留、所有者和租约规则。中间阶段不发布用户 Change 或外部 Sink。

## v12 部署与 v5 批图日志

Worker 通过 v12 能力广告声明关系 Stage、DAG 和产物版本。部署明确包含完整 WirePlan v2 与 Prepare/Execute/RestoreFinal 动作。旧 v1–v11 的 DTO 和事件枚举不扩展；缺少所需能力的 Worker 不参与调度。

关系图使用 `<checkpoint-root>/<job>/batch-graph.json` 的显式 v5 格式，保留完整计划/配置、初始切面引用、部署意图、已接受产物、原重试预算、取消意图和终态。已使用实际上一版可执行文件验证：旧 v1–v4 读取器遇到有效 v5 作业会拒绝；新读取器分别校验并路由旧图和关系图，不能用假单 Source 计划占位。

部署意图先于远程请求写入，关键更新经过校验、校验和、原子替换和 fsync。Coordinator 文件锁排除同目录的并发管理者；不把共享文件锁与合作式 Worker 租约等同于 HA 共识 fencing。

关系图作业准入和恢复使用应用生命周期端口。SQL 会话/脚本 key、控制 Operation 和完整事件历史尚未扩展到这类关系日志。

## 重试与恢复

Coordinator 重启时先退休旧部署、核对最新提交决定，再重建同一个 Job。原配置与重试上限不会被新启动参数覆盖。

- 产物已封存但完成响应丢失：从已记录意图采用有效产物，无需重算该阶段。
- 一个产物损坏：重算该阶段以及依赖它的后继，保留其他完整阶段；使用原 Source 起止位置。
- Coordinator 在后继部署前退出：复用已封存输入，由新所有者继续调度。
- Final 已决定：优先按 CPF6 协调并重放最终提交，重试预算为零也不重新读取输入；两侧输入和全部中间产物均可不存在。
- 新的显式 Restore：创建独立恢复作业，执行图只显示 Finalize，不伪造 Input/Join 重算。

未决定的最终阶段可以依赖封存根结果重试，但不支持阶段内部 Checkpoint。缓存/失败产物的空间配额、自动回收和手动释放仍需完善。

## Console 与本地验收

Console 绘制实际 Stage 边，双输入 Join 保留两条边；“关系 Stage”表显示每个阶段的状态、真实 PID、行数、字节和 Attempt。恢复后的历史使用持久部署事实，最终重放只显示 Finalize。

```bash
cargo build --workspace
cargo build --workspace --examples
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/relational_batch_acceptance.py
python3 scripts/concurrent_relational_acceptance.py
LUME_JOIN_STAGES=1 python3 scripts/flink_join_acceptance.py
LUME_KAFKA_JOIN_STAGES=1 python3 scripts/kafka_acceptance.py
```

新增 5 项 Rust 测试，并扩展 v12 宽 Decimal 协议契约。六种真实进程场景覆盖正常双 Worker、封存 Join 后 Worker SIGKILL/采用、损坏单侧结果、部署切点 Coordinator SIGKILL，以及 Final 决定/提交阶段 Worker SIGKILL。另验证已完成历史重开、无输入/无产物显式恢复、取消私有 Input 和单 Worker 单槽。

同一 16 组实际 Flink 2.0.0 查询在双 Worker Stage 布局中比较结果、逻辑类型、可空性和指定排序。Kafka 套件共 18 项，其中 3 项扩展验证双 Source 切面、损坏 Source 产物后保留旧 offset 重算，以及 Final 两个 SIGKILL 切点和事务输出只出现一次；Kafka 扩展使用单 Worker 多任务布局，跨 Worker 位置由文件与 Flink 双 Worker 用例验证。

证据为 `test-results/relational-batch-acceptance.json`、`flink-relational-dag-acceptance.json`、`kafka-relational-dag-acceptance.json` 、`relational-dag-legacy-reader.json` 和 `console-relational-dag.png`。这些证明限定范围的实现，不代表完整 Flink SQL、任意 DAG 或完整分布式引擎已完成。

并发调度另有 11 项真实进程验收：双 Worker 输入同时运行；受控阻塞慢 Source 的完成回执时快分支继续；单槽上限；字节预算上限；两个输入同时取消；两个输入运行中 Coordinator SIGKILL 后恢复同 Job；输入执行失败取消兄弟任务；已准入任务资源失败不重试准入；其他真实作业占槽时复用一个意图等待并完成；34 个就绪输入在 64 槽 Worker 上最多启动 32 个驱动并排空取消；部署状态原子写入失败后即时中止全部在途任务。各场景结束均检查 Worker 活跃数、预留字节和队列字节归零。Worker 为保证幂等保留的 Attempt 身份不算活跃执行。证据为 `test-results/concurrent-relational-acceptance.json`；新增浏览器验收检查两侧 Input 同时显示 running 和不同真实 PID，截图为 `test-results/console-concurrent-relational.png`。
