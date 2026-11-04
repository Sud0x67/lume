# 分区并行 Hash Join

状态：有界关系批图的分区 Hash Join 已实现；本文所列本地验收独立记录，完整 P0–P7 目标仍未完成。SQL 兼容面仍为 Flink 2.0，部署与管理使用 Lume 原生协议。

## 启动与 SQL

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 2
./target/debug/lume worker --rpc-address 127.0.0.1:8083 --slots 2
./target/debug/lume start --batch-stages --batch-retries 2 \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --web-address 127.0.0.1:8112 --data-dir .lume/parallel-join
./target/debug/lume sql --endpoint http://127.0.0.1:8112 \
  --file examples/parallel-join.sql
```

示例使用 Flink 名称 `execution.runtime-mode` 和 `parallelism.default`，以及显式标注的 Lume 内存设置。FULL JOIN 保留重复行和两侧 NULL，返回 6 行。单 Worker 单槽也能分波完成四分区，不要求同时拥有整个图的所有槽位。

SQL `parallelism.default` 为 1 时保留原有 v12 单任务关系 Stage；2..32 时使用 v13。每个任务仍只占一个槽位，按完整 Task 内存加 8 MiB 报告预留准入。原生 `--batch-partitions`、`--batch-hash-key` 和分区并发覆盖不能与关系图混用。

## 计划与正确性

```mermaid
flowchart LR
    L[左输入或子关系] --> LH[左 Hash Exchange]
    R[右输入或子关系] --> RH[右 Hash Exchange]
    LH --> J0[Partition Join 0]
    RH --> J0
    LH --> J1[Partition Join 1 至 P-1]
    RH --> J1
    J0 --> G[Gather]
    J1 --> G
    G --> F[唯一 Finalize]
```

核心 `RelBatchPlan::build_parallel` 根据已绑定关系树生成端口类型匹配的 DAG；不持有 RPC、Arrow 或文件对象。每个可证明按键分区的 Join 分别展开：两侧各一次 Exchange、P 个分区 Join、一个 Gather。嵌套 Join 各自规划；派生查询核保留原有 DISTINCT、排序、聚合和 LIMIT 边界。

分区证明只取 AND 中逻辑类型一致、分属两侧的直接列等值比较；不能从 OR、Cast 或非等值条件推导同分区关系。重复引用的键选取安全子集。两侧按同一组键顺序、相同 P 和 Hash v1 路由，使用长度分隔的类型化 `Value::key` 与稳定 FNV-1a，不依赖进程随机哈希。

每个分区仍完整执行原 ON 条件，包括残余比较。NULL 键也只路由一次，Join 内核按 SQL NULL 规则处理。INNER/LEFT/RIGHT/FULL 的匹配行与未匹配行分别在所属分区产生，避免广播外连接造成重复未匹配行。分区内复用内存 Hash、磁盘分区和倾斜回退内核。

没有安全等值键时保留单任务 Join。`parallelism.default` 是规划并行度，不保证所有算子都生成 P 个任务；实际作业图明确显示 Partition Join 或单个 Join。全局 DISTINCT、聚合、ORDER BY 和 LIMIT 继续由唯一 Finalize 执行，没有将局部结果误当全局结果。当前 EXPLAIN 返回关系计划概览，实际 Stage 拓扑见作业详情。

## 有界物化与 Source 切面

Prepare 在读取记录前固定所有 Source 的原始边界；后续重算不重新选择文件列表或 Kafka latest。各 Source 之间没有跨系统事务时间点保证。

Exchange 一次扫描父表，把每行写入唯一分区，封存包含 P 个 LUMESHF1 文件的 v2 产物。每个成员有独立行数、帧数、字节和校验；集合有完整 Schema、配置指纹、Source 切面和精确父 Attempt。空分区也有合法的零行成员。写入缓冲随任务预算和 P 限制，不把全表留在内存。

HashMember 边决定分区任务读取哪个成员。Gather 物化分区结果供后继核或最终计算读取。输入、Exchange、Join 和 Gather 均是私有产物，不能发布用户 Change 或外部 Sink。

每个分区携带完整叶 Source 的消费位置。Gather 按原始 Source 路径核对、去重和排序这些位置；相同 Source 的位置不一致时拒绝，而不是相加或任取一份。因此两侧各读 20 行时，四分区最终输入指标仍是 40，CPF6 保留两个 Source 切面。

消费与采用前校验整个集合及数据帧。当前每个消费者会验证父集合全部成员，可能增加 I/O；尚未实现成员级独立 Exchange 修复、远程 Shuffle 服务、空间配额或自动产物回收。

## 调度、持久化与恢复

沿用[就绪队列](relational-dag.md)：最多 32 个私有驱动，容量由 Worker 槽位、内存和能力限制；完成即解锁依赖，没有整层屏障。Worker 明确拒绝资源准入时最多等待 8 秒并复用原 Attempt/意图；执行失败不混入准入重试。失败、用户取消或部署状态写失败会中止其他在途任务，排空驱动后再协调恢复。

版本分别明确：

| 边界 | 单任务关系图 | 分区关系图 |
| --- | --- | --- |
| Worker 部署 | v12 | v13，逻辑并行度独立于单槽内核配置 |
| 初始切面及产物 | v1 | v2，Table 或 Hash 集合 |
| batch-graph.json | v5 | v6，固定原并行度和预算 |
| 最终 Checkpoint | CPF6 | CPF6，保留逻辑并行度及去重 Source 切面 |

旧 v1–v12 DTO、单任务产物和 v5 图读取保持各自格式；新读取器不接受把 p4 日志重新标为 v5。已用真实上一版可执行文件验证：有效 v6 图会被旧读取器明确拒绝。

- 分区 Join 已封存但完成回执丢失：只从预先记录的部署意图采用结果，要求引用当前选中的精确父产物。
- 一个 Join 结果损坏：补算该分区及 Gather/后继，保留其他完整分区；两侧原 Source 可以已经不存在。
- Source 或 Exchange 集合损坏：重算受影响的生产阶段及其依赖；集合变化后旧 Join 父引用失效，使用固定原 Source 边界。
- Coordinator 重启：恢复同 Job、原配置、Source 切面和重试预算，先退休旧部署再采用产物。
- Final 已决定：优先按 CPF6 协调外部提交，零重试预算也可恢复；全部输入和中间产物可不存在。新的显式 Restore 只显示 Finalize。

当前仍是共享本地文件系统与合作式所有者/租约协议，没有 HA 共识 fencing、阶段内部 Checkpoint、在线扩缩容或多 Sink 原子提交。

## 验收

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/parallel_join_acceptance.py
LUME_JOIN_PARALLEL=4 python3 scripts/flink_join_acceptance.py
LUME_KAFKA_JOIN_PARALLEL=4 python3 scripts/kafka_acceptance.py
```

核心功能验收不依赖旧可执行文件。若提供 `LUME_PRE_V13_BINARY=/absolute/path/to/old/lume`（默认查找 `test-results/lume-pre-v13`），脚本额外用真实旧读取器和旧 Worker 验证版本拒绝，并保存 `parallel-join-legacy-reader.json`。没有旧文件时，历史读取器检查明确标为未运行，能力拒绝用过滤 v13 广告的当前 Worker 验证；不会将它宣称为真实旧二进制验证。本次验收使用了实际升级前可执行文件。

新增 4 项 Rust 测试及 v13 宽 Decimal 协议契约；16 组查询在 2、4、32 分区与本地执行比较，并验证 Final、去重 Source 切面及无产物恢复。真实进程验收覆盖跨 Worker、未上报非空结果采用、Source/Exchange 损坏与固定输入重算、单个非空结果局部修复、Coordinator SIGKILL、零预算 Final 两切点、单槽 4 MiB 任务及 CLI 示例、四个 Join 同时活跃与取消、每侧 65536 行时分区内 Spill/全局排序 LIMIT、真实旧 Worker 能力拒绝。

固定 Flink 2.0.0 的 16 组查询在分区布局下再次核对结果、逻辑类型、可空性和指定排序。Kafka 共 18 项，新增布局覆盖双输入分区切面、损坏重算及两种实际 Worker SIGKILL 后的新 Worker/Coordinator 重放，验证事务输出恰好为 11..20 各一次；Kafka 扩展使用单 Worker 多任务，跨 Worker 与四任务同时执行由上述文件场景验证。

Console 显示两个 Exchange、各分区编号/真实 PID/行数、Gather、唯一 Finalize 和 Worker 回报的各分区 Join/Spill 指标；桌面与移动浏览器验证实际边和滚动可达性。采用/重启后运行统计可能缺失或停留在上次回报；Stage 完成事实及行数/字节以产物与日志为准，尚无完整运行事件历史。

证据：`test-results/parallel-join-acceptance.json`、`flink-parallel-join-acceptance.json`、`kafka-parallel-join-acceptance.json`、`parallel-join-rust-tests.log`、`console-parallel-join.png`。

显式 [Broadcast 与并行非等值 Join](broadcast-join.md) 已使用独立 v14/v7 布局开放。UNION/共享子查询 DAG、分布式全局归并、流式多输入与 Barrier、关系 SQL/控制日志、完整 Flink SQL 兼容仍需继续实现。
