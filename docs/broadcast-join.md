# 有界批 Broadcast Join

状态：显式 Broadcast 策略已实现并完成本文范围的本地验收；完整 P0–P7 仍在推进。SQL 使用 Flink 2.0 方言，管理接口和执行协议为 Lume 原生。

## 启动与运行

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082 --slots 2
./target/debug/lume worker --rpc-address 127.0.0.1:8083 --slots 2
./target/debug/lume start --batch-stages --batch-broadcast --batch-retries 2 \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --web-address 127.0.0.1:8112 --data-dir .lume/broadcast-join
./target/debug/lume sql --endpoint http://127.0.0.1:8112 \
  --file examples/broadcast-join.sql
```

`--batch-broadcast` 是原生部署策略，作用于有界关系批作业。它不新增 SQL 语法，也不宣称执行 Flink BROADCAST Hint。SQL `parallelism.default` 为 1..32，决定 Probe 数量；每个任务仍只占一槽，单槽也可分波完成。普通单输入作业保持原有布局；未启用该选项的关系作业继续使用 v12/v13 Hash 布局。

示例 RIGHT JOIN 的重复右行会在不同左分区匹配；结果为 `(3,2)` 两行、`(5,2)` 两行、`(5,4)` 一行，以及 `(NULL,7)`、`(NULL,NULL)` 各一行。两个未匹配右行只产生一次。`lume.memory.limit` 是示例中明确采用的 Lume 扩展设置。

## 图与匹配所有权

```mermaid
flowchart LR
    L[左关系] --> RR[Round Robin]
    R[右关系] --> B[Broadcast Build 与右行身份]
    RR --> P0[Probe 0]
    B --> P0
    RR --> PN[Probe 1 至 P-1]
    B --> PN
    P0 --> G[Broadcast Resolve]
    PN --> G
    B --> G
    G --> F[唯一 Finalize]
```

核心领域新增显式 `RelBatchLayout::Broadcast`。规划器在原始关系树的每个 Join 上生成左侧轮转分区、右侧 Build、P 个 Probe 和一个 Resolve。类型、端口、Schema、Source 血缘及唯一发布边界继续由核心 DAG 校验。既有 Hash 规划路径和 Stage 身份保持各自规则。

左侧每行只分配给一个 Probe，右侧有界关系通过共享物化文件被所有 Probe 读取。这是共享文件系统上的广播输入，不是新增远程 Shuffle 服务。它支持等值、非等值、残余条件、混合类型及 CROSS JOIN；分区内复用有界 Hash、磁盘分区和 block-loop 内核，右侧超预算时可 Spill。

INNER/LEFT 的输出由各 Probe 独立产生。RIGHT/FULL 需要全局匹配判定：

1. Build 为每个右关系输出行添加稳定的内部 ordinal。它标识行实例，不能用业务键或值去重；重复行及全 NULL 行仍是不同实例。
2. Probe 完整求值原 ON 条件。RIGHT 的局部核只输出匹配行；FULL 的局部核同时保留未匹配左行。局部核不输出未匹配右行。
3. 每个 Probe 写入有校验、行数及覆盖范围的磁盘位图，记录实际匹配的右行 ordinal；额外身份列在私有输出前移除。
4. Resolve 校验所有 Probe 来自相同左分区产物和当前右 Build Attempt，流式 OR 位图，再顺序读取右表。只有所有 Probe 都未匹配的右行才在此输出一次。

这同时处理一行右数据在多个左分区匹配、重复右行、条件为 FALSE/UNKNOWN、空输入和全 NULL 行。零列投影仍保留行数，`COUNT(*)` 不会因列裁剪或分区而改变。

位图按右关系的实际输出行编号，区别于底层 Source offset。派生查询、聚合或 LIMIT 改变右关系行数时，身份仍与 Build 产物绑定。内部字段不会进入用户表 Schema、最终结果或 Checkpoint 的 SQL 关系计划。

## 物化与资源

Prepare 仍在读取记录前固定所有叶 Source 的文件列表/内容身份或 Kafka 起止位置。Source、轮转集合、Build、Probe 表及位图均绑定原切面、配置指纹和精确父 Attempt。Resolve 对各 Probe 携带的叶 Source 位置核对并去重，输入指标不按复制次数累加。

位图大小为 `ceil(right_rows / 8)`，Probe 使用磁盘位操作；Resolve 按有界块合并，不把全部右行或位图集合放进内存。右 ordinal 受 BIGINT 范围检查。表与位图完成 fsync 后才发布不可变 manifest；位图损坏、缺失、覆盖错误或父引用不一致均拒绝消费。Probe 的临时带身份结果在成功后清理，失败工作目录及长期产物仍需空间配额和回收机制。

调度沿用最多 32 个私有驱动的就绪队列、单任务槽位/内存及报告字节预留。独立任务完成后立即解锁下游；失败、取消或部署状态写入失败会中止并排空其他驱动。只有 Finalize 可以发布用户 Change、全局聚合/排序/DISTINCT/LIMIT 与外部 Sink。

## 版本与恢复

| 边界 | Broadcast 格式 |
| --- | --- |
| Worker | v14，显式 Broadcast 布局、DAG v3 与产物 v3 广告 |
| 初始切面与产物 | v3；Probe 表和匹配位图共同封存 |
| batch-graph.json | v7，明确保存布局、原并行度、重试预算及部署/接受事实 |
| 最终快照 | CPF6，保存公开关系计划、结果、提交决定及去重 Source 切面 |

旧 v5/v6 图不接受新的布局字段，连 `layout:null` 也拒绝；新 v7 不能重新标为旧版本。v12/v13 部署 DTO 和旧产物编码保持独立。真实上一版可执行文件已验证拒绝有效 v7 图，真实旧 Worker 在作业/任务准入前被能力检查拒绝。

Coordinator 重启时使用日志中的原布局；本地验收故意去掉 `--batch-broadcast` 并把重试参数改为 0，原 Job 仍按 Broadcast 与原预算继续。可采用已封存但丢失完成回执的 Probe；表或匹配位图损坏时只补算该 Probe 及后继；Source/分区集合损坏则按固定输入切面重算依赖分支。

CPF6 不依赖私有行身份或位图：Final 决定后可在零图重试预算下协调提交，全部中间产物和原输入可不存在；新的显式 Restore 可以使用默认布局，只重放最终结果而不重新执行 Join。阶段内部 Checkpoint、在线扩缩容、多 Sink 原子提交和 HA 共识 fencing 仍未实现。

## 验收与边界

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/broadcast_join_acceptance.py
LUME_JOIN_BROADCAST=1 LUME_JOIN_PARALLEL=4 python3 scripts/flink_join_acceptance.py
LUME_KAFKA_JOIN_BROADCAST=1 LUME_KAFKA_JOIN_PARALLEL=4 python3 scripts/kafka_acceptance.py
```

新增 5 项 Rust 测试，另扩展 v14 宽 Decimal 契约。原 16 组查询在 1/4/32 分区比较本地结果、类型、输入计数及无产物 Final 重放；独立验证空输入、NULL、重复右行、零列投影、位图损坏和相同切面下不同父 Attempt 的混用拒绝。固定 Flink 2.0.0 对照共 25 组，新增 9 组外连接与计数边界。

真实进程验收共 12 项，覆盖双 Worker、非空结果采用、Source/分区重算、单个表/位图局部修复、改启动参数后的同 Job 恢复、零预算 Final 决定/提交两切点、单槽/默认 p1/CLI、四 Probe 同时活跃与取消、每侧 65536 行的分区内 Spill/全局 LIMIT，以及真实旧能力拒绝。Console 验证轮转、共享 Build、4 Probe、具有 5 条输入边的 Resolve、唯一 Finalize 和移动滚动访问。

Kafka 共 18 项，Broadcast 扩展使用 RIGHT JOIN：两侧各 20 行/两分区，保留 40 条输入计数，最终事务输出为 11..30 各一次；覆盖原边界重算、两种 Worker SIGKILL 和新 Worker/默认布局 Coordinator 重放两次。Kafka 扩展使用单 Worker 多任务；跨 Worker 及四 Probe 并发由文件场景验证。

历史二进制检查使用 `LUME_PRE_V14_BINARY`（默认 `test-results/lume-pre-v14`）；缺失时读取器检查明确标为未运行，能力拒绝改用过滤广告。本次证据使用实际上一版二进制，见 `test-results/broadcast-join-legacy-reader.json`。其他证据为 `broadcast-join-acceptance.json`、`flink-broadcast-join-acceptance.json`、`kafka-broadcast-join-acceptance.json` 和 `console-broadcast-join.png`。

当前策略为显式、总是广播右侧，未按统计自动选边或成本优化。UNION/共享子查询任意 DAG、分布式全局归并、流式 Join/多通道 Barrier、关系 SQL/控制日志、完整运行统计历史和产物配额/释放仍需实现；不据此宣称完整 Flink SQL 或完整引擎已完成。
