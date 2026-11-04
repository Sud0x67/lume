# Worker32 分区状态 SQL

本布局将分区 SQL 从串行组件接入公开 SQL API 和真实 Worker 进程。SQL 继续使用固定 Flink 2.0 方言；Coordinator、Worker、REST 与 Console 均使用 Lume 原生协议。完整 P0–P7 目标尚未完成。

本文记录只开启 `--keyed-stages` 的显式恢复基础布局。后续 [持久作业管理](durable-keyed.md) 已通过附加 `--durable-jobs` 接通同 Job 启动恢复、持久 SQL/控制身份与有限次数自动重启；两轮证据分别保留。

后续 [Kafka Source](keyed-kafka.md) 已增加 raw33、全分区位点与全局决定 v2 的宿主回执；本文原始文件/datagen 验收和编码保持独立。

## 启动与 SQL

在项目根目录先构建 Rust 程序与 Console：

```bash
cargo build --locked --bin lume
npm --prefix web/lume-console run build
```

分别启动四个 Worker，再启动 Coordinator。示例端口应选择本机未占用的地址。

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8212 --slots 8 --memory-bytes 2147483648
./target/debug/lume worker --rpc-address 127.0.0.1:8213 --slots 8 --memory-bytes 2147483648
./target/debug/lume worker --rpc-address 127.0.0.1:8214 --slots 8 --memory-bytes 2147483648
./target/debug/lume worker --rpc-address 127.0.0.1:8215 --slots 8 --memory-bytes 2147483648
./target/debug/lume start --keyed-stages --key-groups 8 \
  --web-address 127.0.0.1:8211 --data-dir /tmp/lume-keyed \
  --worker http://127.0.0.1:8212 --worker http://127.0.0.1:8213 \
  --worker http://127.0.0.1:8214 --worker http://127.0.0.1:8215
```

在 Console 提交以下 SQL，或将脚本保存后通过 `lume sql --endpoint http://127.0.0.1:8211 --file <脚本>` 提交。

```sql
SET 'parallelism.default' = '3';
SET 'lume.memory.limit' = '201326592';
SET 'lume.state.backend' = 'disk';
SET 'lume.state.cache.bytes' = '65536';

CREATE TABLE a (
  id BIGINT, k AS id % 4, v AS CAST(1 AS BIGINT)
) WITH ('connector' = 'datagen', 'rows-per-second' = '4');
CREATE TABLE b (
  id BIGINT, k AS id % 4, v AS CAST(1 AS BIGINT)
) WITH ('connector' = 'datagen', 'rows-per-second' = '4');

WITH q AS (SELECT k, SUM(v) AS n FROM a GROUP BY k)
SELECT COALESCE(q.k, b.k) AS bucket, COUNT(*) AS n, SUM(q.n) AS total
FROM q FULL JOIN b ON q.k = b.k
GROUP BY COALESCE(q.k, b.k);
```

`--key-groups` 固定恢复链中的分片数 N，默认 8、范围 1..32768。SQL 并行度 P 必须满足 1 ≤ P ≤ min(N,32)。当前版本按每个 Stage 的能力决定实际 Owner 数；不可分片的程序保持单实例。固定 N 不等同于实际 Worker 进程数，也不等同于作业任务数。

## 执行职责

```mermaid
flowchart LR
  S[独立 Source 任务] -->|Raw Arrow 21| H[Stage 宿主 Router]
  H -->|Hash RowOp 31| O[独立 Owner 任务及组状态]
  O -->|有序 RowOp 31| M[同一宿主 Merge]
  M -->|RowOp 28| N[下一 Stage 宿主]
  M --> R[根 Stage 输出暂存]
  C[Coordinator] -->|全局准备与持久决定| S
  C --> H
  C --> O
  C -->|唯一提交与释放| R
```

Router 和 Merge 在同一宿主任务内并发运行；每个 Owner 是独立部署的任务，只打开自己负责组的状态。不同任务可以共享 Worker 进程；验收确认实际 OS PID 和任务角色，不能将图上的逻辑路由节点计作额外进程。

Source 与宿主之间使用原始 Schema，Router 执行允许下推的无状态计算，再按 SQL 键分组。Owner 分别维护组内程序与序号；Merge 以完整变更转换为单位归并，避免将一组更新的前后像截断。最终 SQL 变更通过持久根日志发布，Coordinator 仅接收报告与准备收据。

EXPLAIN 无需打开输入或预留任务。Console 展示 Source、Route、Owner、Merge、Hash RowOp Exchange、实际 Worker PID、状态体积与通道指标。多个逻辑输入端口可复用一条宿主到 Owner 的物理通道；物理通道指标不应按逻辑图边重复累加。

## 全局切面与恢复

初始全局 Checkpoint 完成前，Source 不读取记录。各 Source 固定原始选择、报告完整批边界位点；各宿主准备路由账本、Merge 收据和根输出；各 Owner 准备独占组状态。Coordinator 运行完整跨参与者审核，持久记录决定、幂等提交根输出，再发放释放凭据。Ready、Barrier 与 EOF 都先向全部目的地发送，再等待确认，以免在全局提交前形成等待环。

清单使用 `sql_keyed_change_stages/version1`：`keyed-sql-{epoch:020}.json` 与独立的释放凭据。恢复先协调最新决定，拒绝旧切面分叉，之后部署新 Attempt。Worker 的释放校验读取全局元数据、根输出和自己的准备收据；恢复导入只读取本角色负责的状态。Coordinator 承担全状态审核，不能用轻量元数据校验替代该审核。

保存并停止后，可通过原生接口调整并行度：

```http
POST /api/v1/jobs/restore
Content-Type: application/json
Idempotency-Key: rescale-request-1

{"location":"/绝对路径/keyed-sql-00000000000000000003.json","parallelism":5}
```

响应返回异步 Operation 和新 Job。相同 key 与相同参数重试返回原操作；改变并行度而复用 key 返回冲突。未传 `parallelism` 时沿用该决定实际使用的 P，而非最初 SQL 脚本中的 P。SQL、组数、类型与其余配置保持冻结；重新分配的依据为 `owner = floor(group × P / N)`。Console 的“从恢复点恢复”窗口提供相同参数。

为本布局开放部署阶段的 Stop 排队；它仍须完成零切面和后续 Stop 决定，不能提前返回作业已停止。其他手动快照仍要求 Running。控制能力由应用端口声明，其他运行布局保留原有行为。

## 准入与资源

Worker32 独立发行 `a32-` 票据；Worker30 票据不能用于本协议。每轮绑定 Coordinator、Worker 实例、任务、Attempt、规格和 epoch。旧 Attempt 不能发布新轮输出。Coordinator 在打开输入前检查整个任务池的槽位与内存，预留每角色预算、通道、报告和校验开销。

Owner 的状态预算按实际分配组数求和；N 不能整除 P 时不能简单将全局内存除以 P。所有分配组（包括未建立状态的空组）都持有写锁，防止旧任务与恢复任务重叠。退役先撤销票据，待执行线程、宿主子线程和在途校验全部退出后才确认 done、释放资源并回收任务记录。

## 当前边界与验收

本布局当前开放 Plan9 的流式变更关系、文件和 datagen 原始 Source，以及内存/磁盘分片状态。Raw21 尚未携带 Kafka 分区切面，因此 Worker32 在提交前拒绝 Kafka，不能用一个记录 offset 冒充 Kafka 分区向量。

`--keyed-stages` 是显式可选布局；基础流批、窗口、Kafka 和阻塞批的既有布局继续使用各自入口。只开启此开关时使用进程内 Job/SQL/控制注册表，Worker/Coordinator 失败后显式整图恢复；非零自动重启次数要求附加 `--durable-jobs`。快照回收、共享流生产者、通用 Upsert、窗口、事件时间、完整 HA、跨机器状态和全部 SQL 继续实现。

可复现入口：

```bash
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/keyed_worker_acceptance.py
python3 scripts/keyed_worker_guards.py
python3 scripts/keyed_worker_flink.py <上述真实执行验收目录>
python3 scripts/keyed_worker_browser.py
```

浏览器脚本先输出带 `recon.txt` 和 `recon.png` 的目录；检查真实页面后在该目录创建 `proceed`，才执行交互断言。真实执行脚本遇到观察期限时保留进程等待诊断，不因观察超时直接重启。故障注入和清理通过核对二进制、argv、启动身份后的 PIDfd 进行。

最终验收身份、报告与截图由 `test-results/keyed-worker-summary.json` 绑定；此前的 Key Group、Owner、全局决定组件报告仍保持独立身份，不覆盖为公开 SQL 的证据。

本轮本地验收：431 项 Rust 测试通过，1 个显式进程夹具保持 ignored；5 组公开执行/故障场景、4 组零输入/准入检查、1 组桌面与移动端 Console 交互通过。主执行链的 12 个已提交决定、248 份状态产物经过核对，实际 Source 前缀与固定 Flink 2.0.0 的流/批执行进行了 24 次结果、类型和可空性对照。此处是所列场景的覆盖，不代表全量 SQL 或 P0–P7 已完成。
