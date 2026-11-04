# 作业内跨 Worker：Source → Arrow Exchange → Compute

当前 `--pipeline` 将同一 SQL 作业部署为两个 Task：一个 Worker 执行 Source，另一个 Worker 执行原计划的 Filter、窗口、聚合、排序、投影和 Sink。流批共用这条有序输入边界，按原来的物理模式计算。Arrow 数据直接在两个 Worker 之间传输，Coordinator 只接收控制、指标和结果预览。

这是当前单 Source、Forward、每阶段并行度 1 的布局。`--pipeline` 默认 v3，已有此两阶段的 Checkpoint/Savepoint 与显式恢复，见 [一致切面与恢复](aligned-checkpoints.md)。本文的 v2 数据契约仍可通过 `--pipeline-version 2` 运行。可选持久 Coordinator 恢复见 [持久管理](coordinator-recovery.md)。多个 Source 与一致对齐已通过独立 [v21](multi-source-network.md) 开放；本文描述原有单 Source v2/v3。流 Hash/Broadcast、多 Compute 状态与完整 P3 仍未完成。原有完整计划部署继续提供单任务 Checkpoint/Savepoint/恢复，见 [部署协议 v1](cluster-runtime.md)。

## 启动和运行

构建后，在不同终端启动两个匹配版本的 Worker 与 Coordinator：

```bash
cargo build --locked --workspace --bins --examples
npm --prefix web/lume-console run build

./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 2 --memory-bytes 268435456
./target/debug/lume worker --rpc-address 127.0.0.1:8083 --slots 2 --memory-bytes 268435456

./target/debug/lume start --pipeline \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --web-address 127.0.0.1:8091 --data-dir .lume-pipeline

./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/orders-stream.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/orders-batch.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/continuous.sql
```

输入、输出、最终提交决定及状态仍使用共享本地文件系统。相对路径按 Coordinator 的工作目录固定，不受 Worker 启动目录影响。Source 阶段读取数据，Compute 阶段不会再次打开 Source；最终提交保存原始 Source 的固定文件清单与输入位置。

每个作业各占两个不同 Worker 的一个任务槽。`parallelism.default` 目前仍只接受 1，表示每阶段一个 Subtask，不代表两个阶段必须在一个进程。必须配置至少两个不同 Worker 实例，不能把同一实例的两个地址当成两个节点。

## 核心与适配器边界

lume-core 的 ExecutionGraph、TaskSpec 和 ExchangeSpec 持有 Source/Compute 算子归属、交换 Schema、有界性与 Forward 分发，CreditWindow 持有字节额度、帧顺序和 ACK 不变量。它们不依赖 Arrow、serde、时钟或网络。

lume-application 通过执行端口持有作业、TaskPlacement 和 ExchangeMetrics。两个任务都反馈 Started 后，作业才进入 Running。生命周期用例在创建 Job 之前校验当前布局支持的执行能力。

lume-cluster 负责部署和网络协议。lume-engine 的 TaskInput 是 Arrow 适配边界；本地 Source 与远程输入实现同一轮询接口，Compute 使用相同的 LocalRuntime 算子实现，不重新解释 SQL 或改变聚合算法。动态分派按批发生，Arrow 不进入领域模型。

## 字节额度与顺序

v3 接收端现已通过领域 [InputGate](input-gate.md) 检查逐批记录与游标、原批边界、Ready、EOF 和快照命令。该集成不改变 v3 线格式，也不把它扩展成多输入网络协议；旧 v2 保持原合同。

接收端显式授予最多 2 MiB 的接收窗口，生产端在额度允许前不入队数据。每帧占用编码后的实际字节，含元数据；最多同时保留 256 帧，避免大量微小进度消息绕过字节限制。生产者等待额度时停止继续轮询 Source，压力因此传回数据读取。

接收端处理完上一帧后，才在下次 pull 中累计确认它。生产端保留未确认的不可变帧，只有 ACK 后才释放字节并归还额度。响应丢失时重发相同 cursor，拿到相同序号的帧；接收端不会把未确认的响应当成已处理输入。

仅已交付的帧可被确认。伪造的未来 ACK、倒退 cursor、无效额度和其他消费者身份均被拒绝。ACK 和额度更新在同一个临界区中验证后一起生效；被拒绝的请求不释放数据。取消走独立控制 RPC，额度耗尽也不会阻止它到达两个 Task。等待任务终止确认超时会报告失败，不将未知终止结果显示为取消成功。

每个阶段在任务内存预算之外预留 8 MiB 管理报告预算、8 MiB 数据传输预算。Source 完成读取后，尚未确认的尾部数据仍占用传输预留；EOF 被确认、取消或租约失效后才释放。计算预留一直保留到执行线程退出。预留、队列和帧限制不是全进程 RSS 硬上限。

## Arrow 帧与输入进度

新增协议使用 v2 路由，v1 的部署、事件与 checkpoint 格式保持不变：

```text
GET  /rpc/v2/info
POST /rpc/v2/tasks/deploy
POST /rpc/v2/tasks/{attempt}/exchange
POST /rpc/v2/tasks/{source-attempt}/pull
```

v2 部署信封显式包含 v1 基础部署和 Source/Compute 绑定。绑定同时固定 Job、Edge、Coordinator、两端 Worker 实例和 Attempt；任何一端重启后，旧绑定不能在新实例继续。健康探测和 data pull 不续 Coordinator 的任务租约。

pull 响应是 4 字节小端 JSON 头长度、头部、Arrow IPC Stream 负载。单帧 IPC 负载上限 256 KiB，头部上限 64 KiB。头部携带版本、完整绑定、严格递增序号、数据/进度/EOF 类别、原批次结束标记、分区 Watermark、Source 进度、负载长度和 SHA-256。固定文件清单只在首帧传输，后续进度沿用；超出元数据限制时明确失败，尚未提供清单分页。

Source 大批次会切成多帧，单行或 Schema 已超过帧预算时返回资源错误。编码器在写入达到限制时停止增长，不先构造无界完整 IPC 负载。Source 原始 Arrow 批也必须适合阶段的编码预算。

解码之前先验证协议/绑定/序号、长度与校验，再扫描 IPC 消息边界、声明的 body 长度、记录数、结束标记和压缩标记。只接受当前 SQL 类型所需的未压缩 Schema + 单个 RecordBatch，不接受字典或压缩批。Schema 必须与已编译 Source 一致。非法长度不会交给 Arrow 进行巨量 body 分配；损坏或截断不会伪装成 EOF。

这不是认证或加密协议，仍运行于受控网络；SHA-256 用于检测损坏，不作为对端身份凭据。

## Watermark、空闲与 EOF

临时没有数据返回空闲状态，不结束作业或关闭窗口。Source 永久读完后，将 EOF 排在全部前序帧之后；核心额度状态禁止 EOF 后再追加数据。接收端按序消费完前序数据后才观察 EOF，有限流仍触发原来的窗口结束逻辑，批执行仍输出最终关系。

拆帧不能改变批内事件时间语义。同一原始 Source 批的多个片段之间累计事件时间，但只在最后一个片段后推进 Watermark。否则，前片段的高时间戳会把同一原批后片段中的旧事件误判为迟到。Kafka 的分区 Watermark 也和原批结束标记一起传递，不因网络拆分提前推进。

## 最终提交与恢复能力

Compute 的 EOF 或 LIMIT 完成仍使用原有 prepare → 持久化 Final 决定 → 幂等发布协议，并保存原始 Source 进度、固定文件清单、计划、配置和结果。不将两个 Task 的临时网络队列当成可恢复 Checkpoint。

旧 v2 布局拒绝周期快照配置，Savepoint/Checkpoint/Stop 和远程 Restore 未开放；Console 按能力禁用这些操作，取消继续可用。默认 v3 已通过有序 Barrier 和 Ready 握手开放两阶段非终态恢复。两种布局的 Final 决定都可以用完整计划布局或离线命令协调/重放：

```bash
./target/debug/lume job restore --from /absolute/path/checkpoint-final.json
```

Final 是完整终态决定，重放无需重新读取已经完成的 Source，也不会重新发布已确认输出。`LIMIT 0` 也要等到首个有效 Source 进度到达后记录 Final，不因网络初次空闲而保存无来源的切面。非终态 Source/Compute 切面不能用这个协议代替：在原始批的一部分仍在网络上时，仅保存预读后的 Source offset 会跳过尚未处理的数据，必须继续实现 Barrier、通道切面与分布式提交。

## 部署失败与取消

如果 Source 已部署而 Compute 资源准入被拒绝，Coordinator 会取消已部署的部分，并等待其终态/租约释放，不留下继续运行的 Source。部署结果不确定时仍只查询或重投原 Attempt，不能在别处重复启动未知任务。

任务退出、数据通道故障或非法帧会终止整条执行图，取消存活阶段。正常 LIMIT 完成会停止预取 Source，已经完成的提交保持真实成功结果。Coordinator 被 SIGKILL 后，两端在 5 秒控制租约过期时取消计算、清空队列并唤醒等待额度的生产者；阻塞 SDK 调用只有真正退出后才释放计算预留。

当前默认关闭自动重启，可通过原生次数/等待配置开启流图恢复，见 [自动重启](automatic-restart.md)。未开启 `--durable-jobs` 时，Coordinator 崩溃后仍显式恢复；开启后有前置零切面与同 Job 启动恢复。租约与实例/Attempt 检查不等于持久 HA fencing，也不承诺跨进程操作去重。

## 本地验收

```bash
cargo test --workspace --locked
python3 scripts/check_architecture.py
python3 scripts/pipeline_acceptance.py
```

验收启动真实双 Worker 和 Coordinator，直接在 Worker 之间通过代理丢弃 Arrow 响应、延迟消费和注入带合法 payload hash 的畸形 IPC。验证单例、流批订单、原批内乱序的拆帧窗口、2048 条宽 Unicode 记录的 COUNT/SUM/DISTINCT、物理文件 Final 重放、非法 ACK/身份、背压取消、部分部署回收、Worker/Coordinator SIGKILL 和旧实例拒绝。报告为 test-results/pipeline-acceptance.json，截图为 console-pipeline.png。

当前 v3 已有单 Forward 通道的 Barrier/Source 切面与两阶段提交。仍需 Hash/Broadcast、多分区/多输入对齐、在途状态、更多参与者提交、多输入初始切面、持久会话/操作、完整事件历史和统一内存预算。当前 Forward 单 Source 图不替代这些完整目标。
