# 多分区批计算与统一提交

在原 Hash 分区集合之上，`--batch-parallelism 2` 启用真实的分区计算任务。拓扑为一个 Source、P 个逻辑 Compute 任务和一个 Finalize 任务；Compute 按资源容量分波并行运行，Finalize 是唯一可以写外部 Sink 和最终 Checkpoint 的任务。默认值 1 保留原来的单 Compute 完整集合消费。

这项能力使用 Lume 原生 CLI、API 和 Worker 协议。Flink 兼容面仍为 SQL；它没有扩展为 Flink REST 或内部 Shuffle 协议兼容。

## 启动与执行

从仓库根目录分别启动两个 Worker 和一个 Coordinator：

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082 \
  --slots 1 --memory-bytes 16777216
./target/debug/lume worker --rpc-address 127.0.0.1:8083 \
  --slots 1 --memory-bytes 16777216
./target/debug/lume start --batch-stages \
  --batch-partitions 4 --batch-hash-key bucket --batch-parallelism 2 \
  --batch-retries 2 --worker http://127.0.0.1:8082 \
  --worker http://127.0.0.1:8083 --web-address 127.0.0.1:8111 \
  --data-dir .lume/parallel-preview
./target/debug/lume sql --endpoint http://127.0.0.1:8111 \
  --file examples/hash-partitions.sql
```

浏览器访问 `http://127.0.0.1:8111`。分区表展示实际 Attempt、Worker PID、读取行数和物化字节；作业图展示 P 个计算节点和唯一 Finalize。物化数据回收后仍保留历史统计。

`--batch-partitions` 决定逻辑分区数，范围 2..32；`--batch-parallelism` 决定最多同时运行多少个分区任务，范围 1..32。实际并发还受 Worker 的槽和内存容量限制。一个单槽 Worker 也能分波完成全部任务。SQL `parallelism.default` 的批支持与自动键选择现已接入，见 [自动并行与 DAG](automatic-batch.md)；流式和 Source 并行仍未实现。

现阶段各 Worker 和 Coordinator 需要能通过相同绝对路径访问共享本地存储。它不是跨机器 Shuffle 服务或对象存储实现。

## SQL 语义分解

领域层 `PartitionComputePlan` 只依赖 Lume 核心计划和 Hash 规格，生成分区计划与最终计划：

| 查询 | 分区任务 | Finalize |
| --- | --- | --- |
| 非聚合查询 | Filter、窗口展开与 Project | 全局 DISTINCT、ORDER BY、LIMIT、Sink |
| GROUP BY 包含所有直接 Hash 键 | 完整分组聚合与 HAVING | 合并完整分组行，执行全局 DISTINCT、ORDER BY、LIMIT、Sink |
| 全局聚合或不能证明组内数据位于同一分区 | 物化输入，可提前执行安全的过滤 | 执行原查询的窗口、聚合与所有全局操作 |

例如按 `bucket` 分区时，`GROUP BY bucket` 和 `GROUP BY id,bucket` 可以在分区任务完成聚合；`GROUP BY other_column` 和无 GROUP BY 的 COUNT/AVG/DISTINCT 聚合需要最终任务完成。窗口聚合同样要求分组中包含直接 Hash 键。窗口生成列上的条件保留到具备窗口输入 Schema 的阶段。

此处没有使用“局部 AVG 的平均值”等不正确合并规则。空输入的全局 COUNT 只生成一个最终零值。分区计算不应用全局 LIMIT，不能丢掉最终排序所需的数据。

不对无 ORDER BY 查询承诺行序。输入、输出类型、时区、函数确定性与其他语义仍受当前 SQL 能力范围约束。

## 私有中间结果与预算

Source 沿用 [Hash 集合](hash-partition-sets.md) 的固定输入和封存协议。每个 Compute 只读取一个 Source 成员，输出到：

```text
<checkpoint-root>/<job>/shuffle/shards/<attempt>/
    attempt.lock
    data-result.lshuf
    result.json
    state/              # 未配置外部状态目录时的私有工作区
```

中间结果没有外部 Sink、周期 Checkpoint 或用户结果变更。输出通过可失败的批量端口写入受限缓冲与 LUMESHF1 文件，不受 10000 行预览数量限制。默认私有状态目录互相隔离；显式状态目录仍遵守原配置与独立数据库文件规则。

结果 manifest 的 payload v1 记录 Job、Source producer、分区号、计算 Attempt、计划与配置指纹、分解方式、Schema、原分区输入行数、完整 Source 行数、Worker PID 及文件摘要。Finalize 拒绝重复、缺失、外来和损坏的结果，并核对每个原分区的输入数及完整 Source 覆盖数。

最多创建 32 个分区驱动线程，每波线程数受配置和 Worker 总容量限制。完成通道最多存放 32 条消息，进度在内存中合并；不把每批指标堆入无界通道。现有预算是显式工作区与资源准入约束，统一 RSS 硬限制和全引擎内存核算仍未完成。

## 持久化、恢复和提交

Worker v9 承载分区/Finalize 部署，spec 版本为 1；v8 继续负责 Hash Source 与旧单消费者，v5 Forward、WirePlan v1、Checkpoint v4 保持原协议。选择任务 Worker 时校验 v9、Hash 和计算列能力。

批图日志升级为 v3：摘要覆盖 Graph、Hash 规格和可选 Fanout。显式读取旧 v1/v2，首次修改升级；旧图保持原布局。新图在准入时原子保存原并发策略。Coordinator 重启时更换分区、键、并发或预算 CLI 参数，不改变已准入作业。

部署前在同一日志版本中记录远程意图和分区 Attempt；接受结果前核对文件并持久记录 accepted 引用。恢复只采用有持久意图且属于同一 Source producer 的结果。已封存但丢失完成回执的结果也可以验证后采用。

| 情况 | 恢复行为 |
| --- | --- |
| 一个 Compute Worker 失败 | 退役旧任务，保留健康结果，按原预算补算缺失分区 |
| 一个中间结果丢失或损坏 | 仅补算该分区，保留其他 accepted 结果 |
| 原 Source 集合成员失效 | 整个 Source 集合重算，新 producer 使旧中间结果失效 |
| Coordinator 强制终止 | 退役旧意图，恢复原 Job、策略、预算及验证通过的分区结果 |
| Final 已持久化 | 先协调原提交，支持零重试预算，不重新读取 Source 或分区结果 |
| Cancel | 终止任务并回收中间数据；已决定的 Final 优先协调 |

Finalize 保存原 SQL 计划、原配置和完整 Source 结束位置。分区游标不能成为原 Source 恢复位点。分区完成聚合时，最终 Checkpoint 保留原聚合计划合法的空终态布局；该 Checkpoint 可以通过原 v4 恢复路径重放。

成功和取消回收前先退役任务，持有作业写锁并取得所有私有 Attempt 写锁；拒绝符号链接。失败产物保留用于诊断。孤立文件配额、手动释放和更通用的垃圾回收仍待实现。

## 本地验收

```bash
cargo test --workspace
python3 scripts/check_architecture.py
python3 scripts/parallel_batch_acceptance.py
LUME_KAFKA_BATCH=1 LUME_KAFKA_HASH=1 LUME_KAFKA_PARALLEL=1 \
  python3 scripts/kafka_acceptance.py
```

Rust 测试比较分区计算与原单任务结果，覆盖 GROUP BY/HAVING/AVG/DISTINCT、全局聚合、空输入、窗口、全局排序/LIMIT、磁盘状态、结果损坏、覆盖检查及删除中间数据后的 Final 重放。日志测试覆盖旧版本迁移、原子准入、accepted 引用、重启和无归属结果拒绝。

真实进程套件使用 65536 行、四个分区、4 MiB Task 和单槽 Worker，直接采样两个 Worker 同时活跃，覆盖单槽分波、Coordinator 强杀、丢失完成报告、单结果损坏、Source 重算、Worker 强杀、Final 恢复、取消、能力拒绝和真实浏览器。报告为 `test-results/parallel-batch-acceptance.json`，截图为 `test-results/console-parallel-batch.png`。

Kafka 扩展验证原始两分区边界、Source 重算期间新增消息排除、Final 决定/提交后实际 Worker SIGKILL，以及重放后精确 20 条唯一 read_committed 输出。报告为 `test-results/kafka-parallel-acceptance.json`。

这一步完成固定三层批拓扑的多 Compute 和统一提交；任意批 DAG、自动选择分区键、局部/全局聚合状态合并、分布式全局归并、Join/Broadcast、自适应批调度和多输入流 Barrier 仍需继续实现。
