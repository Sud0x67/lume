# 有界批 UNION

状态：已实现并完成下述限定范围本地验收。Flink 兼容面仍只有 SQL；Worker、恢复点、HTTP 和 Console 使用 Lume 原生协议。本文只讨论有界批；[流式 UNION ALL](stream-union.md) 已另行开放完整单任务及位点向量恢复，完整 Flink SQL 与全部 P0–P7 尚未完成。

## SQL 与执行边界

支持 `UNION ALL`、默认 `UNION` 和显式 `UNION DISTINCT`。按列位置对齐，输出名称取第一个分支；列数必须相同。各列推导公共类型，插入显式转换；可空性取两侧的并集。已验证 INT/BIGINT、DECIMAL 公共精度/scale、DOUBLE、STRING 与显式类型的 NULL。无类型 NULL 的跨查询上下文推导尚未实现，需要 `CAST(NULL AS INT)` 等明确类型。

同级 UNION 链按左结合解释，括号可改变组合。解析限制查询嵌套 32 层、同级 UNION 运算符 64 个；绑定前迭代检查关系 AST 的深度 32 与节点数 256，绑定后的物理关系另遵守深度 16、节点 256、端口宽度 4096 的现有上限，超限返回资源错误。ORDER BY/LIMIT 作用于所属查询；分支排序/截断需加括号。分支 DISTINCT 和 LIMIT 在类型对齐之前完成，不能因外层只做 COUNT(*) 或发生 DOUBLE 类型提升而改变行数。右侧列别名不进入全局 ORDER BY 的作用域。

支持顶层 SELECT/VALUES、派生查询、过滤/聚合、INSERT，以及 UNION 与已支持的有界 JOIN 组合。批结果共用现有追加 Sink。未实现 INTERSECT/EXCEPT 与递归查询；共享 CTE 见 [共享执行](shared-cte.md)，流式子集见 [流式 UNION ALL](stream-union.md)。当前结构仍为关系树；同一表出现两次产生两个独立 Source 引用，不自动共享扫描。

## 运行方式

本地与单 Worker 完整计划使用并行度 1：

```bash
cargo build --bin lume
./target/debug/lume sql --file examples/union-batch.sql
```

跨 Worker 使用阻塞关系 Stage；先在两个终端启动 Worker，再启动 Coordinator：

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082
./target/debug/lume worker --rpc-address 127.0.0.1:8083
./target/debug/lume start --batch-stages \
  --worker http://127.0.0.1:8082 --worker http://127.0.0.1:8083 \
  --data-dir .lume/union --web-address 127.0.0.1:8081
./target/debug/lume sql --endpoint http://127.0.0.1:8081 --file examples/union-batch.sql
```

示例返回 1、2、3，原始输入 6 行。Stage 布局接受 SQL `parallelism.default=1..32`；UNION 本身是一个合并任务。现代布局中，根 DISTINCT 且并行度大于 1 时路由到 [v17 分区去重](parallel-distinct.md)，由多个去重任务和唯一 Finalize 完成全局结果；单归并 v15 路径使用并行度 1。分支包含可分区 Join 时另生成对应 Hash Join 任务，`--batch-broadcast` 沿用分支 Broadcast 布局。不将设置 4 解释为四个 UNION 合并任务。

对本文有界批复合关系，Source/Compute 流水、`--durable-jobs` 完整计划注册表和周期 Checkpoint 尚不接纳；流式无状态关系有单独的 Worker20/CPF9 路径。持久关系 Stage 使用自己的作业日志与 Final 决定恢复；SQL 会话和控制 Operation 注册表并未因此获得持久恢复。

## 关系计划与 Clean Architecture

```mermaid
flowchart LR
    L[左分支查询] --> LC[按位置投影与转换]
    R[右分支查询] --> RC[按位置投影与转换]
    LC --> U[Union All 私有合并结果]
    RC --> U
    U --> F[全局 DISTINCT / ORDER / LIMIT 与唯一 Sink 提交]
```

领域层增加类型化 `RelInputKind::UnionAll`、Schema 不变量与 `RelStageOp::UnionAll`。SQL AST 将 UNION DISTINCT 表示为 Union All 上方的 distinct 查询核；嵌套 DISTINCT 在各自层级执行。应用层负责绑定、公共类型、按位置转换与安全列裁剪，领域不依赖 serde、Arrow 或网络框架。

执行适配器按有界缓冲将两侧封存表写入一个私有表，不对用户 Sink 输出。下游全局 DISTINCT 使用现有分段外排与归并去重，支持结果大于任务缓冲预算。当前合并会重新编码中间表，尚未实现文件片段零复制、并行去重、分布式全局归并或成本优化。

## 输入切面与恢复

在读取任一分支记录之前，固定所有叶 Source 的文件清单/内容身份或 Kafka 每分区起止 offset。Canonical 路径区分 `/union/left`、`/union/right`，并保留嵌套查询和 Join 的原有路径。各叶独立固定边界，不代表不同外部系统之间存在原子快照。

中间表只在写完、校验和与封存 manifest 发布之后才可被后继采用。依赖顺序、输入 Attempt、Schema、布局指纹和原输入切面必须一致；损坏表只补算受影响部分及后继，不重新选择 Source 范围。Worker 丢失封存结果回执后可以采用已有结果，按原故障策略消耗重试预算。

只有 Finalize 可以准备外部 Sink 并持久记录最终提交决定。已决定的结果优先于重试预算重放；终态恢复依赖 CPF7 和 Sink 准备数据，可以删除原始输入和私有关系产物后重放，重复恢复不重复发布。Coordinator 重启使用日志中保存的布局、配置与重试预算。

| 边界 | UNION 新版本 | 旧版本处理 |
| --- | --- | --- |
| 计划 | WirePlan v3 | v1/v2 不接受 UNION 或嵌套 v3 拓扑 |
| Worker | v15，显式 Whole 或 Stage，Hash/Broadcast 布局 | 提交前检查正向能力；v11/v12/v13/v14 不接收 UNION |
| 批图 / 产物 | profile 4 / artifact 4 | 原 profile 1/2/3 编码保留 |
| 输入切面 | RelCut v2 | 只用于包含 UNION 的完整拓扑 |
| 作业注册表 | journal v8 | v5/v6/v7 不因新读取器支持 v3 就放宽合同 |
| 最终恢复点 | CPF7 | CPF6 拒绝包含 UNION 的计划，即使重算校验和再改版本号 |

Hash/Broadcast 在 profile 4 的指纹中显式区分。历史 Join 作业仍分别使用原有版本；没有把 UNION 加进旧协议枚举后静默复用版本号。

## 本地验收

```bash
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/union_acceptance.py
python3 scripts/flink_union_acceptance.py
LUME_JOIN_REMOTE=1 python3 scripts/flink_union_acceptance.py
LUME_JOIN_STAGES=1 python3 scripts/flink_union_acceptance.py
LUME_JOIN_PARALLEL=4 python3 scripts/flink_union_acceptance.py
LUME_JOIN_PARALLEL=4 LUME_JOIN_BROADCAST=1 python3 scripts/flink_union_acceptance.py
LUME_KAFKA_UNION=1 python3 scripts/kafka_acceptance.py
```

固定 Flink 2.0.0 的 24 组查询分别比较结果多重集或指定顺序、类型、可空性和输出名称。包含默认/显式 DISTINCT、混合链、括号、分支截断、空输入、NULL、宽 Decimal、列位置、转换前分支去重、零列 COUNT、聚合与 Join 组合。可设置 `LUME_UNION_REUSE_REFERENCE=1` 复用已实际生成的参考结果；复用前严格核对输入、参考源码/class、全部 classpath jar 和参考结果的 SHA256。

12 项真实进程场景覆盖：双 Worker 正常执行与历史重开；损坏对齐结果和 Source 后按原文件切面补算；采用未确认的非空 UNION 结果；Coordinator SIGKILL 后沿用保存的布局/预算；零预算的 Final 决定/提交 Worker SIGKILL；单槽 4 MiB Task 的 p1/p4；实际 CLI 示例；同时取消两个 Source 并归零资源；两侧各 65536 行时的外存全局去重、排序和 LIMIT；真实旧 Worker 提交前拒绝。实际旧 executable 还验证 journal v8 与 CPF7 拒绝。历史 executable 可由 `LUME_PRE_V15_BINARY` 指定；不存在时报告不执行历史读取器检查，并仅用能力过滤验证准入拒绝。

Console 验证双父边、唯一 Finalize、真实双 PID、Stage 表和 390px 横向可达性。截图为 `test-results/console-union.png`。Kafka 扩展使用一个真实 Worker 的多个 Stage，分别验证正常局部修复、Final 决定和提交时 SIGKILL；两个两分区 Source 各 20 条记录，私有合并 40 行、全局去重后 30 行。新 Worker/Coordinator 在删除私有产物后重放两次，read_committed 输出 id 1..30 各一次，后续消息不扩展原切面。

证据入口：`test-results/union-acceptance.json`、`flink-union-*-acceptance.json`、`flink-union-reference-provenance.json`、`kafka-union-acceptance.json` 与 Rust/Clippy/架构日志。具体通过状态以这些报告为准。
