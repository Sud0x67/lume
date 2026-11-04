# 混合输入 Compute 执行器

状态：组件范围本地验收通过。三个 Compute 执行器已在真实 TCP 字节通道上保存、对齐和恢复；当前 harness 仍在同一进程内驱动它们。本专项保留同进程 TCP 组件验收的原范围；后续独立 Worker 准入、SQL/Restore 和 Console 链路见 [Worker29](worker-stages.md)。Worker27 布局继续为多 Source→单 Compute。

## 程序、通道与任务职责

`lume-cluster::stage_compute::StageCompute` 拥有一个规范编译的 `ChangeProgramRuntime`、其真实输入和局部准备状态。它不拥有其他 Stage 的算子或外部读取器，也不能自行决定全局提交。SQL、Plan9、配置与 Stage 归属继续由 [全局 SQL 决定](global-change-stages.md) 和核心编译器定义。

`stage_wire::Placement` 仅定义本次 Coordinator、Worker 实例、Attempt 和规范 Task ID。每条边根据生产者、消费者生成稳定的边 ID，并绑定双方实例/Attempt。Source 与 Compute 的角色由规范 Stage 输入决定，不接受另一份可任意改写的输入拓扑。组件原验收不宣告可部署 RPC；后续 Worker29 在该模块扩展独立准入与控制 DTO，组件与实际部署分别验收。

`StageInputs` 同时拥有：

- 原始 Source21 接收器：恢复真实文件选择与原始批位点，将追加行转换为 Insert。
- RowOp28 接收器：按实际 Schema、变更模式与顺序消费 Insert、UpdateBefore、UpdateAfter、Delete。
- 一个带位置类型的多输入门控：统一验证初始化、片段边界、EOF 和全局 Barrier。

旧 `RemoteInput` 与新原始接收器共用严格 Arrow 解码入口。原协议、DTO、Source 位点与旧 Worker 准入保持原解释；未把伪造的 SourceState 放入 Compute 输出。

## 处理与确认

每帧先在克隆的接收器和门控上完成验证，再安装状态。错误版本、实例、Attempt、Schema、载荷校验、事件序号和原始批结束位点均不推进接收状态。相同帧重放只返回 Replay，既不重复计算，也不重复发出结果。

原始 Source 的多个分片共享原批结束位点，交付数逐片累积；最后一片要求交付数精确等于该结束位点。RowOp 片段则按实际变更数推进。一个尚未关闭的处理过程会固定当前输入，直到末片或 Boundary，避免在两个输入之间交错半个变更过程。

Compute 逐条推进自己的程序，并将产生的 RowOp 有界发送。输入帧的全部变化及其输出都处理成功后才确认数据帧。原始批末片或上游 Boundary 会在下游发送显式 Boundary，即使本轮没有输出也能关闭边界。发送数据或 Boundary 失败会使整个 Compute Attempt 失效；它不能确认输入或继续导出切面，恢复需要从已有全局决定重新开始。

EOF 在本地程序安装后确认。已经结束的通道参与后续一致切面，但不再被轮询或再次请求 Barrier；这样可以在一侧结束后继续保存并恢复另一侧。

## 初始切面、Barrier 与 Stop

新布局的初始零切面直接由全部保持的 Ready 准备，编号为1。新 Source 驱动必须以全局 floor1 初始化，并在 Ready 被释放前等待；首个正常控制为 Barrier2。这个规则用于后续 Worker29；现有 Worker27 的 Source 生命周期保持原解释。

Stage 先验证自己的所有输入和恢复状态，再准备本地状态并向下游发布 Ready。根将各 Stage 准备与真实 Source 向量组成唯一全局决定。只有根输出提交和全局回执成功后，才能释放输入 Ready。读前 Stop2 可以在 Ready 仍保持时登记，确保释放后先处理 Stop 而没有新数据。

正常快照先登记同一轮次及用途，允许消费各输入在 Barrier 之前的数据。单个输入到达 Barrier 后保持 ACK，其他输入继续推进。所有输入对齐、程序空闲且没有开放片段时，才能导出 `StagePrepared` 和本 Stage 拥有的真实 `SourcePrepared`。

仅根 Compute 附带 `StageOutput` 准备结果。重复准备必须保持同一轮次与输出，不能在等待全局决定期间重新消费数据。匹配提交令牌才能释放 Barrier；重复释放幂等，旧轮次重试不释放新轮次。Stop 释放后执行器进入终态，拒绝新输入；显式恢复会创建新的 Attempt。

## 跨进程释放凭据

此前 `CommittedRound` 只在协调器内存中生成，其他进程不能据此判断提交是否完成。现在全局协调器在外部输出和全部可失败回执成功后，持久化：

```text
change-stage-release-{epoch:020}.json
  profile = sql_change_stages_release
  version = 1
  epoch、round_sha256、decision_sha256
```

新凭据继续使用严格校验封装，绑定原目录下的精确决定文件。`read_committed` 在另一进程内检查凭据、决定与状态，并要求全部已决定输出已经发布，才导入不可自行构造的 `CommittedRound`。决定存在或 pending 输出存在都不等于可以释放。凭据发布失败时不返回令牌，也不允许开启下一轮；幂等重试保留相同字节。

恢复初始 Ready 绑定之前决定的凭据，并重新核对新 Attempt 的实际输入。该旧凭据只证明原全局决定已完成；Worker29 控制层等待本次根输出打开、所有恢复输入验证和 `recovery_ready` 回执成功，再明确发出释放命令。Worker 不应自行轮询旧凭据来提前放行。

## 预算与边界

程序状态使用全局预算的四分之三，按 Stage 划分；接收预算占八分之一，按全图输入端口数划分，剩余预算留给根输出等用途。接收端在 Arrow 解码前限制帧大小，解码后检查数组/行估算。通道继续采用字节额度与有界帧数，发送方可被下游实际背压阻塞。

这些预算约束不是 OS RSS 硬上限。共享生产者、Upsert、Hash/Broadcast 状态分区、窗口撤回、外部变更 Sink、全局历史压缩和 HA 继续按完整方案推进。

## 复现与证据

```sh
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all -- --check
python3 scripts/check_architecture.py
python3 scripts/mixed_stages_acceptance.py
python3 scripts/mixed_stages_global_acceptance.py
python3 scripts/mixed_stages_flink.py
python3 scripts/mixed_stages_global_flink.py
python3 scripts/mixed_stages_regressions.py
python3 scripts/mixed_stages_summary.py
```

工作区395项Rust通过。新增混合专项的五个入口验证内存/磁盘三 Stage TCP 链路、原始批拆片与更新边界、已结束 Source 的恢复及重复 Barrier、读前 Stop、发送失败、错误帧/重放原子性和释放凭据。保留三个场景，独立审核12个全局决定、12份释放凭据和72份状态。

全局专项扩展为11个入口，包含仅由父进程调度的强杀子入口；仍覆盖内存/磁盘各五次真实SIGKILL，并新增真实子进程导入凭据、未发布输出拒绝和凭据发布失败重试。独立审核26个强杀场景决定、26份释放凭据和156份状态。TCP链路的24项决定/模式检查使用本轮实际Flink 2.0.0流批参考；全局提交的52项检查复用此前固定参考，并重新验证源数据、源码、类、JAR和结果摘要。合计76项结果、类型与可空性匹配。

五组旧路径回归覆盖Worker27、真实历史Worker25非终态恢复、原生任务强杀、实际版本1任务读取和原关系图对照。独立汇总为 `test-results/mixed-stages-summary.json`，新旧证据分别保留。本轮没有修改UI或启动新预览。

## 下一步接入

仍需将 `StageCompute` 与混合输入轮询接入真实 Worker 的资源准入、控制RPC和任务退休，并实现符合初始floor1规则的独立 Source 驱动。然后把参与者准备、恢复就绪、全局释放、持久部署/控制日志和原生 SQL/Restore/Console接到同一条执行链，完成独立多进程和端到端故障验收后开放新布局。
