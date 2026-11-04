# 分区 SQL 的持久作业管理

在 [Worker32 分区状态 SQL](keyed-worker.md) 上增加可选持久作业管理。Coordinator 可以在原数据目录恢复同一个 Job、SQL 会话、提交回执、控制 Operation、实际并行度与已消耗的重试预算。SQL 方言仍固定 Flink 2.0.0；管理与内部协议均为 Lume 原生。

本文保留文件/datagen 的原始验收版本。后续 [Kafka 分区切面](keyed-kafka.md) 复用作业8/SQL7，单独增加 raw33 和全局决定 v2；新能力与本轮历史证据分别记录。

## 运行

先按照 Worker32 文档启动足够的 Worker，再启动 Coordinator：

```bash
./target/debug/lume start --keyed-stages --key-groups 8 --durable-jobs \
  --restart-attempts 5 --restart-delay-ms 100 \
  --data-dir /tmp/lume-durable-keyed --web-address 127.0.0.1:8211 \
  --worker http://127.0.0.1:8212 --worker http://127.0.0.1:8213 \
  --worker http://127.0.0.1:8214 --worker http://127.0.0.1:8215
```

示例仍使用每 Worker 8 槽、2 GiB，SQL 全局内存 192 MiB、磁盘缓存每组 64 KiB、SQL 并行度 3。槽和内存按完整图预检；并非任意 Worker 数量都足够承载同一并行度。

重启使用同一 `--data-dir` 和固定 `--key-groups`。已有 Job 沿用自己的并行度与重试预算；改变 CLI 的重试次数只影响新准入的 Job。通过原生 Restore 创建的新 Job 有独立预算，不能继承另一个 Job 尚余的重试次数。

未加 `--durable-jobs` 时保留显式恢复布局，非零自动重启参数仍拒绝。批作业、Kafka 与窗口等使用各自已开放布局，本开关没有自动路由全部 SQL。

## 日志和冻结规格

| 契约 | 本轮版本 |
| --- | --- |
| 持久作业日志 | `durable-job.json/version8`，布局 `keyed_stages`、准入32、固定组数、真实 P 和任务拓扑 |
| SQL 注册表 | `sql-registry.json/version7`，即使只有会话，也保存布局、准入32和组数 |
| SQL/计划 | 固定 Flink SQL 基线与 Plan9，未增加 SQL 语法 |
| Worker 和数据 | Worker32、原始21、RowOp28、Hash31，保持原格式 |
| 全局决定和状态 | `sql_keyed_change_stages1`、释放1、组程序3，保持原格式 |

作业摘要域为 `[8,"ticketed_keyed_stages",job,controls]`；SQL 注册表摘要域为 `[7,"ticketed_keyed_sql",registry]`。新增组数字段在旧格式中省略，不改写旧 v1–v7 作业和旧 v1–v6 SQL 注册表的编码或摘要。不能将旧布局注册表重新认领为分区布局。

固定组数与实际并行度分开持久化。每次恢复检查 N、P、原 SQL、Plan、类型、状态配置、任务数量/角色/ID 和恢复链身份。显式 P3→P5 Restore 保存新 Job 的 P5；原 SQL 中的 `SET parallelism.default=3` 不覆盖该冻结配置。

带并行度的 Restore 仍使用原生请求体 `{"location":"…","parallelism":5}`，幂等身份包含这个参数。持久读取器校验其规范编码、恢复位置及冻结 Job 的 P；原不带参数的 Restore 身份保持原解释。

## 启动恢复和自动重启

1. 取得 Coordinator 数据目录租约，校验日志版本、摘要和冻结规格。
2. 补齐已持久 SQL 事务中尚未发布的 Job，沿用原回执与 Job ID，不重新执行 SQL 脚本。
3. 按持久部署意图退役原 Attempt；核对 Worker 实例，撤销原票据，并等待实际执行与校验退出。
4. 同时取得全局 writer 和全部稳定角色/组 writer 租约。空组也有租约，不能仅凭 RPC 失败假定旧写入者退出。
5. 发现并审核最新全局决定，与日志记录的最后决定核对。已知决定丢失、规格不符或状态损坏时拒绝退回新 Source 选择。
6. 协调根输出，再按决定与持久 Stop/Cancel 意图选择终态协调或继续部署。

Final、已决定 Stop 和 Cancel 的输出协调不部署新 Source/Owner。完成协调仍须发出应用生命周期事件，不能从 Deploying 直接跳到 Stopped。需要继续的任务使用新 Attempt，恢复相同状态组和源位点，全部准备与回执通过后才释放 Ready。

没有任何已决定切面时，只能复用已固定的 Source genesis 建立零切面。原始文件选择已固定时不重新发现输入。零切面释放前保存的 Stop 意图，在恢复中先安装，随后提交零输入 Stop。

自动重启由应用端口执行，有次数限制并持久计费。Coordinator 丢失和可恢复的 Worker I/O/实例变化共享同一预算；普通 SQL、状态或控制冲突不会被泛化为可重试错误。当前进程验收包括同地址的新 Worker 实例替换，先整图退役再恢复原 Job。仍未确认旧票据退役的不可达实例不会被当成已经退出。

Stop 和 Cancel 抑制新的自动重启。命令行重启不能重置已用预算；零预算的新 Job 在活跃执行中丢失 Coordinator 时会失败，保留恢复决定供显式恢复。

## Console 与原生身份

SQL Session、SQL 提交键、控制 Operation/key、Stop/Cancel、部署意图与终态历史通过原有应用端口持久化。HTTP 响应丢失或 Coordinator 更换后，客户端携原实例和原 key 重放精确请求，取得原回执；不同参数复用同一个 key 返回冲突。

Console 继续显示真实 Source、宿主、Owner、状态组和 PID，增加持久管理和重试状态。浏览器验收通过 SQL 提交、Stop、Coordinator 原址强杀/重启、原 Job 历史查询、P3→P5 Restore、再次 Stop 以及桌面/移动端图展示。

## 本地验收和边界

可复现入口：

```bash
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/durable_keyed_acceptance.py
python3 scripts/durable_keyed_faults.py
python3 scripts/durable_keyed_browser.py
python3 scripts/durable_keyed_interop.py
python3 scripts/durable_keyed_flink.py <主验收目录> <故障验收目录> <互操作目录>
```

浏览器脚本先生成真实页面勘察文件，在检查后创建该目录的 `proceed`。故障注入在真实发布及目录 fsync 后仅阻塞写入线程，不修改日志或模拟 ACK。强杀/清理通过核对二进制、argv、启动身份后的 PIDfd 进行。查询观察超时继续核对同一作业/进程，不据此重建作业；故障脚本支持从已验证终态的证据继续其余案例。

最终构建、源文件、进程身份、日志和固定 Flink 结果由 `test-results/durable-keyed-summary.json` 绑定。旧 Worker32 显式恢复验收仍保留独立构建；本轮也检查真实历史 Worker32 承载新持久 Coordinator，并验证 Final 只协调输出、无需再部署任务。

本轮 437 项 Rust 测试通过，1 个显式进程夹具保持 ignored。4 组主进程链路、5 个真实 fsync 故障点、1 组历史 Worker32 互操作和 1 组浏览器交互通过；核对 18 个已提交决定和 292 份状态产物，实际输入切面与固定 Flink 2.0.0 进行了 36 次流/批结果、类型和可空性比较。SQL 事务案例的一次观察期限后继续核对原进程，确认同一 Job 已成功，再保留其证据继续其余案例；未将观察超时当成失败重跑。

本布局仍依赖共享本地文件系统与 OS 租约，不是 HA 共识或跨机器持久状态。Kafka 分区切面、时间/窗口、外部变更 Sink、共享流生产者、通用 Upsert、长期回收、自动布局/成本选择及完整 P0–P7 继续实现。恢复决定仍全部保留，没有开放该布局的周期回收或手动释放。
