# 流式 UNION ALL 与多输入位点

状态：已实现并完成下述限定范围本地验收。SQL 是 Flink 兼容面；REST、Worker RPC、计划和保存点使用 Lume 自有协议。完整 P0–P7 仍未完成。

多 Source 网络布局已通过独立 [v21 协议与全局切面](multi-source-network.md) 开放；本文的 Worker20 指完整单任务执行，Plan6/CPF9 共用。

## 运行与 SQL 边界

本地和独立 Worker 完整单任务布局支持流式 `UNION ALL`、无状态派生查询、分支投影/过滤、公共类型转换和根查询聚合。Source 可有界或无界；有界分支结束后，其他分支继续运行，所有分支结束才产生正常 Final。根 LIMIT 可提前终止普通追加查询。各分支的重复行保留，未声明排序时不保证跨分支到达顺序。

```bash
cargo build --locked --workspace --bins --examples
./target/debug/lume sql --file examples/union-stream.sql
./target/debug/lume sql --file examples/union-all-batch.sql
```

两份示例只改变执行模式，最终均为 10 行；流式按批增量合并，批式沿用物化关系执行。删除 datagen 的 `number-of-rows` 可持续运行流作业；这类输入不能直接切换到批模式。

独立进程示例：

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082
./target/debug/lume start --worker http://127.0.0.1:8082 \
  --durable-jobs --restart-attempts 3 --restart-delay-ms 1000 \
  --data-dir .lume/stream-union --web-address 127.0.0.1:8081
./target/debug/lume sql --endpoint http://127.0.0.1:8081 \
  --file examples/union-stream.sql
```

Coordinator 可登记多个 Worker，当前每个流式关系作业整体部署到一个 Worker，SQL 并行度为 1。它包含多个独立读取器，**尚未拆成跨 Worker 的多个 Source Task**。`--pipeline` 提前拒绝此拓扑。最多 64 个物理读取器，任务至少 2 MiB，且每个读取器预算至少 64 KiB；仍受关系树深度/节点等既有上限约束。

私有分支仅支持追加投影/过滤，不支持分支聚合、窗口、DISTINCT、ORDER、LIMIT/HAVING；根流式 DISTINCT、ORDER、共享流 CTE 仍未开放；关系事件时间窗口和流式内连接由后续独立契约开放。根聚合使用既有撤回变更与状态后端，追加文件/Kafka Sink 不能接收更新聚合。上述缺失能力在规划时明确拒绝。

## 共用关系模型，分别执行

应用层继续使用 `RelInput::Kernel/UnionAll` 绑定 Schema、公共类型和列裁剪，通过模式/有界性属性选择执行路径。领域层校验私有核必须无状态，且各分支模式一致。没有建立第二套 SQL AST 或将语句字符串翻译为另一种 SQL。

流执行适配器展开为固定的 Source 与变换链，轮询就绪读取器，每次完整处理一个输入批，再交给根查询核。分支过滤前的原始读取位置和过滤后的已交付行数分别记录。零列裁剪仍保留行数，保证外层 `COUNT(*)` 正确。

InputGate 在首次消费前等待所有读取器 Ready，记录每个通道已交付位置及 EOF。快照只在完整映射批结束时切入；读取器与根计算在同一任务线程顺序执行，此时没有在途映射批。局部门控核对切面，不将本地 Barrier 当作全局网络 epoch。

## 保存点与持久恢复

新增计划 **Plan6**、恢复负载 **CPF9** 和可选 **Worker20**。旧格式保持原约束；旧 Worker 缺少能力时提交前拒绝，真实历史 CLI 拒绝 CPF9，历史 Coordinator 拒绝含 Plan6 的新日志。

CPF9 的 `stream_cut` 单独版本化，保存稳定叶路径、各 Source 文件身份/Kafka 分区位置、原始 offset、已交付行数、事件时间进度、EOF 和轮询游标。合并游标是各分支已交付行数之和；原生恢复点 `source_offset` 为各分支原始读取量之和，Kafka `source_partitions` 包含叶路径前缀。任务参与者仍为一个，不能把 Source 数当成分布式 Checkpoint 参与者数。

恢复时先协调原 Sink 提交决定，再打开各未结束读取器；已经 EOF 的输入不重新读取。同一逻辑表的多次读取共用初始 Source 选择，各自保留后续消费位置；Kafka latest-start 和有界 stop 不会因分支启动时序重新选择。各外部 Source 的初始化顺序固定，并不承诺多个外部系统间的原子快照。

开启 `--durable-jobs` 时，各唯一 Source 在首次 poll 前持久固定边界，所有读取器初始化后再写初始零切面。Worker/Coordinator 故障按已有租约、恢复链锁和预算退休旧 Attempt，再恢复完整任务；跨 Coordinator 恢复保持同一 Job。文件与 Kafka 提交继续使用 prepare → 持久决定 → 幂等 commit。周期点保留、手动点释放和暂存清理均保护向量中引用的 Source 文件。

Console 显示两个逻辑 Source 和 Union All，但执行进程只有一个；恢复能力标注“多输入流状态恢复”。原生 `checkpoint_scope=streaming_input_vector`，未新增 Flink REST 适配层。

## 本地验收

```bash
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/stream_union_acceptance.py
python3 scripts/flink_stream_union_acceptance.py
LUME_KAFKA_STREAM_UNION=1 python3 scripts/kafka_acceptance.py
python3 scripts/stream_union_browser.py
```

5 项新增 Rust 测试覆盖类型转换、过滤与零列行数、Plan6 旧标签拒绝、内存/磁盘 Stop 恢复、EOF 输入不重开，以及 CPF9 在孤立暂存清理中保护已结束 Source 的文件。9 组实际进程场景验证三种布局、两种聚合状态后端、真实 Worker SIGKILL、Coordinator 未回报提交决定时 SIGKILL、旧能力和流水布局拒绝；另含 10 种有正确外层摘要的畸形 CPF9 拒绝。

固定 Flink 2.0.0 的 23 个案例在本地/完整 Worker 的流批及持久完整 Worker 的流模式产生 115 项直接检查，比较类型、可空性、列名和最终物化多重集，包含 10 项双方拒绝。未比较不受 SQL 保证的到达顺序，也不以最终物化结果证明每条中间变更序列完全相同。

真实 Kafka 在原 15 项上新增 3 项：两 Source latest-start Stop/恢复、Coordinator 决定未确认时强杀及停机期间新增消息、同表双分支固定有界边界。事务输出分别精确为 40、40 和 20 条 read_committed 行。浏览器验证真实 Worker 的 EXPLAIN、两个逻辑 Source/单进程、停止恢复、结果类型和 390px 布局。

汇总和文件摘要见 `test-results/stream-union-summary.json`。网络多输入部署、全局 epoch、流 Join/状态分支、关系时间属性传播、更多状态参与者与完整 SQL 继续推进。

后续增量内连接及其与 UNION ALL 的组合见 [流式 Join](stream-join.md)；旧 Plan6/CPF9 仍不承载 Join 状态。
