# SQL 并行度、自动路由与批 DAG

Lume 的持久批布局可以由 SQL 驱动并行计算，无需为每个查询手工填写 Hash 列。兼容入口仍只有 SQL；控制面和 Worker 协议使用 Lume 原生设计。

## 运行

```bash
# 两个终端分别启动 Worker；也可以只使用一个单槽 Worker。
./target/debug/lume worker --rpc-address 127.0.0.1:8082 \
  --slots 1 --memory-bytes 16777216
./target/debug/lume worker --rpc-address 127.0.0.1:8083 \
  --slots 1 --memory-bytes 16777216

./target/debug/lume start --batch-stages \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --web-address 127.0.0.1:8111 --data-dir .lume/automatic-preview
./target/debug/lume sql --endpoint http://127.0.0.1:8111 \
  --file examples/parallel-sql.sql
```

示例的关键设置为：

```sql
SET 'execution.runtime-mode' = 'batch';
SET 'parallelism.default' = '4';
```

`parallelism.default` 沿用 Flink 的设置名称，参见 [Flink 2.0 配置说明](https://nightlies.apache.org/flink/flink-docs-release-2.0/docs/deployment/config/)。Lume 目前支持批并行度 2..32：默认生成相同数量的逻辑计算分区，并以该值作为分区任务并发上限。实际同时运行的任务数受可用槽和内存容量限制；少于四个槽时分波执行。Source 与全局 Finalize 目前各一个任务。

SQL 未设置或设置为 1 时保留原行为。显式原生 `--batch-partitions/--batch-hash-key` 仍决定路由；SQL 的非 1 并行度决定分区计算并发上限，覆盖原生默认并发值。原生分区数与并发数是两个不同维度。

单机、完整计划和 Forward 流布局当前拒绝并行度大于 1。拒绝发生在作业准入前；SQL 编译不再假设某种运行布局。无可分区 Source 列的标量查询、无界批输入和大于 32 的批并行度明确报错。流式并行、Source Split 并发、自适应并行度和完整 Flink 配置等价仍未实现。

## 自动选择键与计算分解

领域层 `automatic_batch_hash` 优先选择 GROUP BY 中指向 Source 列的直接引用，包括已绑定的计算列；去重后按列索引排序。没有这样的引用时使用第一列。

- `GROUP BY bucket`：按 bucket 分区，可在分区任务完成聚合。
- `GROUP BY id,bucket`：按两个直接键分区，同一分组不会拆开。
- `GROUP BY k % 3`：当前不推导表达式的函数依赖，按第一列分发，在 Finalize 完成分组。
- 无 GROUP BY 的 COUNT/SUM/AVG/DISTINCT 聚合：分区物化后由 Finalize 完成全局聚合。
- 普通投影：分区计算，最终处理全局 DISTINCT、ORDER BY 和 LIMIT。

计算分解复用 [多分区批计算](parallel-batch.md) 的语义证明。不会把局部 AVG 再取平均，也不会在每个分区应用全局 LIMIT。Hash 版本、原 SQL 配置、分区规格和并发策略在准入时保存；重启时新 CLI 设置不改造原作业。

## 核心 DAG 与执行边界

`lume-core::BatchDag` 是无网络、存储和 Arrow 依赖的领域模型。Stage 使用明确的 ID、角色、输入端口 Schema 和输出 Schema；边绑定生产 Stage、消费 Stage、输入端口和交换方式。

校验覆盖：

- Stage 与边 ID 唯一、生产者/消费者存在，输入端口完整覆盖。
- 每条边的数据 Schema 与目标输入端口一致，Hash 成员与分区身份一致。
- 拓扑无环，只有一个最终发布边界，每个 Stage 都能到达它。
- 完成事实必须包含对应的前置依赖；只有全部依赖完成的 Stage 才能变为 ready。

调度器用该模型选择分区任务，并在运行 Finalize 前校验依赖切面。Console 的连线由同一 DAG 的依赖生成，原生 Job API 的 `batch_dag` v1 暴露输入端口和 Schema。

核心校验支持多 Source、多输入端口和多层 Compute，单元测试使用非连续 ID 的双输入图验证。**当前 SQL 查询计划与部署器仍只生成 Source → 分区 Compute → Finalize 模板**；这不代表已经支持 JOIN、UNION 或任意 SQL DAG。下一步需要树形关系 IR、双输入物理算子、通用 Stage 物化与恢复，才能实际运行这些图。

## 显式版本与恢复

旧编码与校验保持原规则，新增版本承载 SQL 作业并行度：

| 边界 | 新增规则 |
| --- | --- |
| Worker v10 | Base 仍是并行度 1 的冻结单任务配置；外层记录 SQL 作业并行度 2..32，部署 Source、分区、Finalize 或 Final 重放 |
| 批日志 v4 | 保存原 SQL 并行度、Hash 和 Fanout 策略，摘要包含版本；正常并行作业必须具备完整策略，Final 重放不创建分区任务 |
| Checkpoint v5 | 仅接受有界批作业的终态 Final，记录原 SQL 并行度与完整 Source 结束位置；内层计划仍为 WirePlan v1 |

并行度 1 仍使用原 Worker v5/v8/v9、批日志 v3 和 Checkpoint v4。显式读取旧日志 v1..v3，旧版本仍拒绝非 1 的配置；旧 Checkpoint v1..v4 继续按原约束读取。不能通过修改版本标签把新配置伪装成旧格式。

恢复先协调已有 Final，随后才能考虑重算。分区结果复用和 Source 集合失效的处理沿用原预算与原输入边界。新建的 Final 恢复 Job 只执行一个重放内核，不展示没有运行的分区任务；原作业的并行配置仍在快照中保留。支持批布局和离线 CLI 的 Final 重放，其他布局不会承诺无法部署的并行恢复规格。

共享本地存储、合作式租约和 OS 写锁的边界不变；没有新增 HA 共识 fencing、通用批中间 Checkpoint、磁盘配额或跨机器 Shuffle 服务。

## 验收

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/automatic_batch_acceptance.py
LUME_KAFKA_BATCH=1 LUME_KAFKA_HASH=1 LUME_KAFKA_PARALLEL=1 \
  LUME_KAFKA_AUTO=1 python3 scripts/kafka_acceptance.py
```

自动 SQL 套件复用真实四分区进程故障用例，另外核对全局聚合、计算列分组、表达式分组、全局 DISTINCT/LIMIT、自动键索引、每条 DAG 边的 Schema、Final 恢复图、离线重放、布局/输入/范围拒绝和文档 CLI 示例。故障用例保存原配置并实际强杀 Worker/Coordinator；不使用模拟任务或演示 PID。

报告：`test-results/automatic-batch-acceptance.json`、`test-results/kafka-automatic-acceptance.json`；界面：`test-results/console-automatic-batch.png`。完整 SQL/Flink 差分、通用 DAG 与 Join 仍在原 P0–P7 范围内继续实现。

根批 DISTINCT 在 P>1 时现走独立的 [完整行分区去重](parallel-distinct.md)，使用 v17 Worker 与日志 v10。它在投影和聚合完成后路由，替代该类新作业原先的分区 Compute/串行最终去重模板；已保存的旧图保持原策略。其余原模板、能力门槛与持久版本保持各自约束。
