# 独立 Coordinator 与 Worker：部署协议 v1

本文描述默认完整计划部署：Coordinator 持有 SQL 会话、编译、作业与控制 Operation，独立 Worker 执行 Source、算子、状态和 Sink。多个 Worker 可以并发承载不同作业；此布局每个作业为一个 Task、并行度 1。另有 `--pipeline` 将一个作业分成跨 Worker 的 Source/Compute，并使用有序 Arrow 字节额度通道，见 [数据通道 v2](pipeline-runtime.md)。单 Forward 通道的两阶段 Barrier/恢复已有实现；多输入对齐与持久 Coordinator 尚未实现；活跃 Coordinator 中已有可选流重启，见 [自动重启](automatic-restart.md)，P3 整体未完成。

另有 `--batch-stages` 使用原生 v5 部署有界批计划，两个 Stage 通过封存 Forward 分区顺序运行，可复用一个槽。其分区重算和 Final 恢复独立于流重启策略，见 [阻塞批 Stage](batch-stages.md)。这些协议均为 Lume 原生协议，不是 Flink REST 兼容层。

## 启动与运行

构建后，在三个终端分别启动：

```bash
cargo build --locked --workspace --bins --examples
npm --prefix web/lume-console run build

# 终端 1
./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 2 --memory-bytes 268435456

# 终端 2
./target/debug/lume worker --rpc-address 127.0.0.1:8083 --slots 2 --memory-bytes 268435456

# 终端 3：Coordinator + 原生 API + Console
./target/debug/lume start \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --web-address 127.0.0.1:8091 --data-dir .lume-cluster

# 其他终端：同一 SQL 前端与流批执行语义
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/orders-stream.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/orders-batch.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/checkpointed-stream.sql
```

Console 的计算节点页显示真实 Worker PID、实例、地址、最近上报时间、任务槽与内存预留。作业详情显示实际 Worker 和 Attempt。单机入口 `start --local` 保留，不能同时配置 --worker。

当前部署依赖共享本地文件系统：Coordinator 与各 Worker 必须能访问相同绝对路径的输入、输出、恢复点和外部状态。相对文件 Source/Sink、状态目录和 checkpoint root 按 Coordinator 工作目录转为绝对路径，Worker 的启动目录不影响其含义；恢复时继续使用快照固定的原始文件清单。不上传本地文件，也不把不同机器的同名路径视为相同存储。Kafka 地址必须从执行 Worker 可达。

保存点、停止、取消和恢复沿用 [原生控制 Operation](control-operations.md)。本文完整计划布局的 Checkpoint 安全切面在一个 Worker Task 内，保证范围为 local_single_task；另行启用的 v3 两阶段布局使用 source_compute_aligned，见 [一致切面](aligned-checkpoints.md)。

## Clean Architecture 边界

- lume-core 持有纯资源准入规则 WorkerCapacity/WorkerLoad：任务槽、预留字节和已保留准入记录上限；不访问时钟、网络或操作系统。
- lume-application 持有 ExecutionRuntime、ExecutionControl、ExecutionObserver、WorkerView 和 TaskPlacement 端口。JobService 在外部部署确认前保持 Deploying，收到真实 Started 事件后进入 Running。
- lume-cluster 为外层 RPC 适配器，负责协议、连接、Worker 实例校验、部署重投、事件 ACK、租约和运行时组装；不解析或重新编译 SQL。
- Worker 将计划交给 lume-engine::LocalRuntime。核心及引擎不依赖 lume-cluster，不将网络 DTO 加入领域实体。
- 进程入口负责启动 Worker 或连接池。同步执行端口通过有界派发队列接入独立 HTTP reactor，不在 API reactor 内嵌 Tokio Runtime 或执行计算。

协议独立版本化，v1 部署信封显式嵌入已经冻结的 WirePlan v1 与 SessionConfig v1，并单独携带状态后端配置、执行上下文和当前部署保留策略。没有修改旧 checkpoint 的编码。更改任一 wire 契约必须新增版本或显式迁移，不能直接给领域模型加 serde。

## 准入与部署不确定性

每个 Worker 启动生成独立的随机 instance_id。部署指定 version、worker_instance、coordinator_id、attempt_id 和 job_id；后续控制绑定该 Worker 实例、Coordinator 和 Attempt。旧实例与其他所有者的控制返回冲突，不能重绑已有 Attempt。

同一 Worker 内，以 Attempt ID 加部署内容 SHA-256 原子去重：相同请求返回原准入，改变内容返回 409，检查发生在容量判断之前。终态仅保留紧凑身份与必要的未确认报告，不保留完整计划和 SQL。当前最多保留 512 条准入记录，不自动淘汰；新准入达到上限后明确拒绝，原部署仍能重放。

每个任务预留 SessionConfig.memory_limit_bytes 加 8 MiB 报告预算。运行线程上限由 --slots 限制，原子检查所有任务的预算总和。执行结束后释放计算预留；终态报告被 ACK 或租约过期后释放报告预留。预算含义是调度预留和报告队列限额，不是全进程 RSS 硬限制；Arrow、连接器 SDK、解码与系统分配等完整预算仍待统一。

Coordinator 轮转选择 Worker。Worker 明确拒绝容量准入时，可以尝试下一个节点；部署响应丢失时，只向原节点重发完全相同的 Attempt，不将不确定部署投到另一个节点。当前没有排队、资源优先级、抢占或自动扩容。

## 事件与控制协议

Worker 内部接口为：

```text
GET  /rpc/v1/info
POST /rpc/v1/tasks/deploy
POST /rpc/v1/tasks/{attempt-id}/exchange
POST /rpc/v1/recovery/descriptor
```

这是 Lume 内部协议，默认监听 loopback，尚无认证、加密配置或租户隔离，部署于受控网络。它与公共 Native API、Flink REST 和 SQL Gateway 协议无关。

exchange 请求携带累计事件 ACK、取消标记和可选快照命令。命令以严格递增序号去重，同序号改变种类会冲突。已结束任务接收晚到的命令时不重启计算，原终态事件仍胜出，由应用用例判定 Superseded。空闲 Worker 的健康探测只读取 info，不续任务租约。

事件采用严格递增序号，依次报告 Started、行变化、指标、快照尝试、提交边界、恢复 readiness 和唯一终态。Coordinator 按序应用事件，再累计 ACK；Worker 在 ACK 之前保留原帧。响应丢失重投不重复更新作业预览，不重新触发一次快照或新建 Task。缺口和非法 ACK 明确失败。

提交决定、外部提交边界及恢复 readiness 使用 ACK gate：Worker 等待 Coordinator 执行对应 observer 回调，再继续。回调失败会沿同一事件返回 Worker，使其保留持久决定并报告 RecoveryRequired。普通取消不丢弃已决定的提交事件，也不绕过 ACK gate；提交与取消的竞态仍由实际运行结果决定。

每任务事件队列按编码估算限制为 2 MiB。生产者等待 ACK 释放额度，终态帧另有预留且单帧不超过 2 MiB，响应帧有解码上限。过大的单个事件/终态明确报 ResourceExhausted。取消独立于事件队列，经 exchange 传递。这是管理事件的有界传输，尚不是 Arrow 数据 Exchange 或通道 Credit 背压实现。

## 租约、故障与观测

租约采用 Worker 的单调时钟，只有所属 Coordinator 的有效 exchange 才续期，期限为 5 秒。没有事件 ACK 的消费者不能靠 info 查询无限维持任务。租约过期后设置取消、清空无人拥有的报告并唤醒阻塞生产者；该 Attempt 永远不能续租复活。计算预留保留到运行线程真正退出，阻塞 SDK 调用不宣称已被强制终止。

Coordinator 重试暂时传输错误，但不重建未知 Attempt。未启用重启策略时，Worker 退出会使关联 Job 进入 Failed；启用后，符合条件的流作业从最新决定以新 Attempt 恢复，其他作业继续。后台探测更新缓存可达性，Console 查询不触发网络扫描。旧 Attempt 不接受新实例；重启刷新仅为新部署采用匹配版本的替换 Worker，见 [自动重启](automatic-restart.md)。

租约和 RPC 所有者检查不是 HA fencing，没有持久领导者 epoch 或跨存储栅栏。未开启持久管理时，Coordinator SIGKILL 后 Worker 停止，仍需显式恢复。可选 `--durable-jobs` 已重建完整计划/v3 的作业与结果；旧会话、Operation 和幂等键仍不重建，见 [持久作业管理](coordinator-recovery.md)。已配置原地址上的 Worker 替换可供有界重启使用；增加地址仍需重新配置 Coordinator。

## 验收

```bash
cargo test --workspace --locked
python3 scripts/check_architecture.py
python3 scripts/cluster_acceptance.py
```

真实验收启动两个不同工作目录的 Worker 和一个 Coordinator，通过代理实际丢弃已处理的部署、事件和命令响应；验证唯一准入、行变化物化、双进程执行、槽/字节拒绝、快照与恢复、固定流批样例、提交后回调故障、Worker/Coordinator SIGKILL 和真实慢消费者。报告为 test-results/cluster-acceptance.json，截图为 console-worker-pool.png。

当前已补充单 Source/Compute 图的跨 Worker Arrow Exchange 与 Credit 背压。已有两阶段显式恢复，见 [一致切面](aligned-checkpoints.md)。下一阶段仍需多分区/多输入对齐、更多参与者提交、多输入初始切面、持久会话/操作、完整历史和领导者 fencing；不以默认完整计划的远程执行或当前两阶段 Forward 图替代这些要求。

## 可选 v4 资源诊断

GET /rpc/v4/info 声明诊断能力；POST /rpc/v4/tasks/{attempt}/resources 接收原生 Identity，读取最新排序进度。它检查实例与所有者，不 ACK、准入命令或续租；原 v1/v2/v3 执行信封和事件保持冻结。Coordinator 缓存后提供给 Console，详见 [批外部排序](batch-sort.md)。

## v7 持久部署

可选 v7 部署承载 Source 固定、初始切面、停止前置和只协调提交，仍使用原 v1/v3 控制与数据通道。v6 retirement 返回真实内核退出，不续租或 ACK；共享日志文件操作位于 journal 适配器。具体顺序、原预算和验收见 [跨 Coordinator 恢复](coordinator-recovery.md)。
