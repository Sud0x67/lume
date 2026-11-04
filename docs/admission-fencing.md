# 多 Stage 任务的准入与退役

状态：已实现，专项进程、真实历史版本与 Console 验收通过。当前构建的总验收见 `test-results/admission-fencing-summary.json`；完整 P0–P7 仍未完成。SQL 继续固定 Flink 2.0.0，管理 API 与 Worker 协议使用 Lume 原生契约。

## 解决的竞态

原 Worker29 在完整恢复校验后才插入任务表。如果部署请求仍在网络中，退役只能得到“未知任务”；请求随后到达时仍能启动 Source。`scripts/admission_fencing_reproduce.py` 使用已接受的旧构建复现了该次序，证据保存在 `test-results/admission-fencing-legacy-race.json`。

新 Worker30 将“允许部署”与“任务已退出”分开建模。退役先撤销部署许可；已经进入校验或执行的线程仍需真实退出，才能报告完成并释放资源。

## 部署次序

```mermaid
sequenceDiagram
    participant C as Coordinator
    participant W as Worker
    participant T as Task thread
    C->>C: 检查整个图的槽位与内存预算
    C->>W: prepare 冻结规格和请求身份
    W-->>C: Worker 签发的 Attempt ID
    C->>C: 持久化部署意图
    C->>W: deploy 绑定票据和完整 Placement
    W->>W: 原子校验票据并插入预留任务
    W-->>C: 已接收
    W->>T: 校验恢复元数据
    T->>T: 检查取消并安装恢复控制状态
    T-->>C: Started 与后续 Ready
    Note over C,T: 继续沿用全图零切面与全局提交协议
```

Coordinator 在分配第一张票据前检查整个图。每张票据绑定 Worker 实例、Coordinator、客户端请求 ID、Job、Task ID 和冻结规格摘要。相同请求的有效重试返回相同 ID；复用请求 ID 改变规格被拒绝。

Attempt ID 由 Worker 实例及单调序列派生。撤销或过期后，即使相同请求重新申请，也只会获得不同的规范 ID；迟到的旧部署永远无效。Worker 实例身份在进程重启时更新。票据最多512张，租约5秒，过期后回收；无需为每张已撤销票据永久保存墓碑。

票据尚不占用计算槽。真正的 deploy 在与退役共用的票据互斥区内，将任务插入既有 Worker 任务表并预留槽位、计算内存、通道、报告队列及额外64 MiB校验内存。完整恢复读取在线程内进行，HTTP 接收线程不等待它完成。校验结束且取消检查通过后，安装控制状态、释放校验预留，再报告 Started。错误恢复文件不会产生 Started 或初始化 Source。

全局快照与程序状态仍由原读取器完整校验；异步接收不是跳过验证。64 MiB 是校验阶段的资源预留，各元数据和状态读取还遵循原有大小与一致性检查。

## 退役与租约

`retire` 先撤销票据，再取消已经插入的任务。部署准入与退役使用同一个票据锁，因此不会出现退役已经报告完成、原请求随后插入真实任务的空隙。

| 返回事实 | 含义 |
| --- | --- |
| `fenced=true, done=true` 且尚未部署 | 票据已撤销，该 ID 无法再部署 |
| `fenced=true, done=false, validating=true` | 票据已撤销，校验线程仍占用真实资源 |
| `fenced=true, done=false` | 执行线程正在退出，资源尚未全部释放 |
| `fenced=true, done=true` 且已有任务 | 任务真实退出，退役清除其报告与资源 |

不能把取消标志或一次租约超时当作线程退出。底层读取阻塞时，退役保持未完成，直到实际读取返回、线程观察取消并退出。新恢复流程仍需取得全局和各 Task 的 writer lease。

独立心跳从分配票据前启动，获得 ID 后动态登记，按 Worker/所有者分组，每组最多256个 ID。心跳只续租，不确认数据、报告或提交。过期票据不能通过迟到心跳恢复；Worker 的回收循环会取消其真实任务。Owner 不匹配的混合心跳整体拒绝，不部分续租。

旧29心跳、旧状态查询、旧数据入口和旧6退役入口不能操作30任务。旧部署入口也拒绝 Worker 签发的 ID，避免绕过准入流程。新协议没有静默回退到29的路径。

## 持久目录与版本

| 契约 | 新目录 | 既有多 Stage 目录 |
| --- | --- | --- |
| Worker 准入与控制 | 30 | 保持29 |
| 任务状态内层 | 29，由30外层增加校验阶段 | 原29 |
| 原始数据与关系变更通道 | 21与28 | 不变 |
| SQL 计划 | Plan9 | 不变 |
| 全局快照与程序状态 | 全局1、程序2、释放凭据1 | 不变 |
| 持久作业日志 | 7，含 `admission_profile=30` | 原6，省略新增字段 |
| SQL 注册表 | 6，含 `admission_profile=30` | 原5，省略新增字段 |

作业7的摘要域为 `[7,"ticketed_change_stages",job,controls]`，SQL6的摘要域为 `[6,"ticketed_sql_change_stages",registry]`。读取器校验版本、摘要、布局与准入标记一致；同一目录中的作业和 SQL 注册表不能混用准入版本。即使重新计算摘要，降级标记与目录冲突也会被拒绝。

旧目录固定原29语义，不因换了新 Worker 而隐式升级或改写历史格式。新目录30不能由只选择29的运行时打开。旧构建读取新作业7或 SQL6时失败，包含仅创建会话、尚无 Job 的情况。旧全局快照的数据契约不变，允许在新的30目录显式恢复受支持的原快照。

## 运行

新 Worker 与 Coordinator 使用相同构建。按 [多 Stage 持久协调](durable-change-stages.md) 启动 Worker，使用新的数据目录即可：

```sh
lume start --change-stages --durable-jobs \
  --worker http://127.0.0.1:8192 --worker http://127.0.0.1:8193 \
  --worker http://127.0.0.1:8194 --worker http://127.0.0.1:8195 \
  --worker http://127.0.0.1:8196 \
  --restart-attempts 3 --restart-delay-ms 100 \
  --data-dir .lume/admission-fencing --web-address 127.0.0.1:8191
lume sql --endpoint http://127.0.0.1:8191 --file examples/stream-change-stages.sql
```

历史 Worker29 的显式接入使用 `--change-stages-version 29`。默认新准入要求 Worker30 能力；发现能力不符或网络失败不会自动放宽保证。原生集群接口的 `capabilities.admission_fencing` 表示当前有效布局是否提供保护；打开旧目录后该值为 false。

当前专属预览为 [8191](http://127.0.0.1:8191)，Coordinator与五个 Worker 的进程身份绑定在 `test-results/admission-fencing-preview-fleet.json`。旧预览继续保留。

## 验收

```sh
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
python3 scripts/check_architecture.py
cargo build --locked --bin lume --example staged_job
npm --prefix web/lume-console run build
python3 scripts/admission_fencing_acceptance.py
python3 scripts/admission_fencing_workers.py
python3 scripts/admission_fencing_interop.py
python3 scripts/admission_fencing_browser.py
# 首次建立专属预览；已有 manifest 时先核对原进程，不重复启动。
python3 scripts/admission_fencing_preview.py
python3 scripts/admission_fencing_cli.py
python3 scripts/admission_fencing_flink.py
python3 scripts/admission_fencing_regressions.py
python3 scripts/admission_fencing_summary.py
```

专项包含真实延迟部署、Coordinator强杀/同 Job恢复、校验读取阻塞时的退役和租约过期、迟到心跳、错误 Owner、旧入口绕过拒绝、错误恢复元数据、分配响应丢失的幂等重试，以及整个图资源不足时不签发票据或读取 Source。读取门控只阻塞 Worker 执行线程中的真实文件读取，不修改请求、快照、提交决定或返回内容。

另对新协议下实际运行的 Source 和 Compute 分别强杀并替换进程，验证沿用原 Job、重试预算和真实输入位点，重建全图的 Attempt 后完成最终关系与物理日志核对。

历史专项使用真实旧二进制，核对旧目录接续、日志版本拒绝及旧 Worker 显式接入。Console 使用同一五 Worker SQL、Savepoint、Stop、原址 Coordinator重启与恢复流程，验证真实 PID、结果、桌面和窄屏。固定 Flink 对照从这些运行产生的真实输入切面生成数据集，分别核对流和批结果、类型、列名及可空性；覆盖范围以报告为准，不代表全量 SQL 兼容。

当前仍限于受支持的 Plan9、每 Stage一个实例和共享本地文件系统。状态分区/扩缩容、Hash/Broadcast、共享流生产者、Upsert、Kafka/外部变更 Sink、窗口撤回、多机状态、HA和长期回收仍需继续实现。
