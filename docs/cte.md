# 有界批 WITH / CTE

状态：已实现下述查询绑定与本地验收范围。CTE 是单条查询的名称绑定；批模式重复绑定已支持 [共享生产者与 DAG](shared-cte.md)，单引用消去共享层。流模式已支持无状态引用展开。完整 Flink SQL 与 P0–P7 目标仍未完成。

流式无状态 WITH 已通过 [关系事件时间专项](relational-time.md) 开放，沿用词法作用域与复杂度约束；本篇原批共享合同保持不变，不表示已有共享流生产者。

## SQL 入口

```sql
SET 'execution.runtime-mode' = 'batch';
WITH candidates(n) AS (
    VALUES (1), (1), (2), (3)
), unique_candidates AS (
    SELECT DISTINCT n FROM candidates
)
SELECT n FROM unique_candidates
UNION SELECT 4
ORDER BY n
LIMIT 3;
```

结果为 1、2、3，原始输入为 5 行。完整脚本见 `examples/cte-batch.sql`：

```bash
cargo build --bin lume
./target/debug/lume sql --file examples/cte-batch.sql
./target/debug/lume explain --file examples/cte-batch.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8101 --file examples/cte-batch.sql
```

服务启动方式复用 [关系批 DAG](relational-dag.md) 与 [UNION](union.md)。支持顶层 WITH、派生查询中的 WITH、括号、VALUES、列名列表、多项声明、嵌套遮蔽、JOIN、UNION、聚合和已有 DISTINCT/ORDER/LIMIT；`INSERT INTO sink WITH ... SELECT ...` 与 `EXPLAIN WITH ...` 使用同一编译路径。

[官方 WITH 文档](https://nightlies.apache.org/flink/flink-docs-release-2.0/docs/dev/table/sql/queries/with/) 提供语法背景。实际校验固定为 Flink 2.0.0、提交 `cc017da9ae12ea58d473d730a84d39440ef928a3` 对应 JAR；维护分支文档不会覆盖固定版本对照结果。

## 名称与作用域

- 按声明顺序可见：定义只能引用外层或先前项，正文可以引用当前列表全部已声明项。
- 同名后续定义覆盖先前项；当前项的定义体仍能引用同名先前项。绑定在声明时捕获，后续或内层同名项不能重新捕获其内部引用。
- 非递归自引用不是自动递归：存在同名 Catalog 表或外层 CTE 时按当时作用域解析，不存在则报找不到表。没有有效前置/外层/Catalog 绑定的前向引用也报错。
- CTE 名称按固定版本的精确字符串匹配。Catalog 与表达式绑定的其他限定名、大小写及带点引号名称仍受现有 SQL 子集限制，完整标识符差分尚未完成。
- 显式列名列表必须与查询列数一致且无重名。定义体的隐式输出名称重复时要求显式列名列表；不能悄悄选中其中一列。
- 最终结果中的重复标签按顺序唯一化，如 `n,n` 显示为 `n,n0`。该结果标签处理发生在绑定之后，不会让本应歧义的 `ORDER BY n` 或派生表列引用变得合法。
- 未使用项仍做类型、列和函数校验，但不打开 Source、不读取数据、不执行私有结果。它不进入外部 Catalog；成功、失败和下一条语句均不会泄漏 CTE 名称。

本篇的共享生产者要求有界批执行。显式 Streaming 支持无状态 CTE 引用展开，以及保留事件时间属性的 CTE 上的根窗口 TVF，见 [关系事件时间专项](relational-time.md)；Auto 最终解析为 Streaming 的 WITH 仍返回能力错误。声明项按所选模式校验，即使未使用也不能声明该模式无法规划的查询。`WITH RECURSIVE`、递归执行、表达式标量/关联子查询、流式共享生产者与有状态私有分支等仍未开放。

解析保留原查询的 ORDER/LIMIT/DISTINCT 层级，不用文本替换 SQL。查询嵌套最多 32 层、一个 WITH 最多 64 项；应用层先迭代检查 AST 深度 32 与节点 256，再在展开时检查 4096 个生成节点的总预算。物理关系还受原深度 16、节点 256 和宽度 4096 上限限制，超限在执行前报资源错误。

## 编译与运行边界

领域 AST 增加 `CommonTableExpression` 和 WITH 查询前缀。SQL 适配器只构造语法树；应用层用局部不可变绑定与词法作用域消去 WITH，保留声明时的 Catalog 叶引用，再交给既有类型绑定与物理规划。领域仍不依赖 serde、Arrow 或网络框架。

```mermaid
flowchart LR
    A[WITH 语法树] --> B[按声明顺序捕获绑定]
    B --> C[校验列 类型 函数与展开预算]
    C --> D[既有关系计划]
    D --> E[本地或完整 Worker]
    D --> F[持久关系 Stage 与唯一 Finalize]
```

Worker 不解析 WITH 文本。未共享计划沿用已有协议和恢复格式；共享计划要求独立的新版本。平面计划保持已有格式，复合查询按结构继续使用 v2/Join 或 v3/UNION 计划；完整 Worker、p1 Stage、分区 Hash/Broadcast Stage 和 UNION 分别沿用既有能力检查。本节原有格式仍用于消去共享后不含重复绑定的计划；重复绑定改用 [v4/v16 共享合同](shared-cte.md)。

SQL `parallelism.default` 的含义保持原有布局规则：分支 Join 可产生分区任务，UNION 和全局 Finalize 仍各一个任务。未使用 CTE 被消去后，平面查询可能路由到原 Forward/自动批布局，不能要求所有带 WITH 的作业都显示关系 Stage。没有输入列的标量正文在并行度大于 1 时保留一层查询边界，调度一次 Singleton 输入与唯一 Finalize；不构造虚假哈希键，也不声称标量查询启动了四个计算分片。

复合关系 CTE 使用现有关系注册表、冻结叶 Source 切面、产物封存与终态恢复。CTE 文本不会进入核心执行合同：实际验收中，支持原 v15 格式但尚未支持 WITH SQL 的历史 Worker 可以执行新 Coordinator 的绑定计划；历史 Coordinator 可以打开关系图历史并在删除 Source/私有产物后重放 CPF7。该结论不扩展到旧 SQL 注册表重新解析新 WITH 文本。

复合关系的 SQL/控制注册表、Source/Compute 流水与 `--durable-jobs` 准入边界保持原状；不把这次前端扩展描述为新增持久 SQL 会话或流式多输入能力。平面查询仍按原物理布局单独检查能力。

## 验收

```bash
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/flink_cte_acceptance.py
LUME_CTE_REMOTE=1 LUME_CTE_REUSE_REFERENCE=1 python3 scripts/flink_cte_acceptance.py
LUME_CTE_STAGES=1 LUME_CTE_REUSE_REFERENCE=1 python3 scripts/flink_cte_acceptance.py
LUME_CTE_PARALLEL=4 LUME_CTE_REUSE_REFERENCE=1 python3 scripts/flink_cte_acceptance.py
LUME_CTE_PARALLEL=4 LUME_CTE_BROADCAST=1 LUME_CTE_REUSE_REFERENCE=1 python3 scripts/flink_cte_acceptance.py
python3 scripts/cte_acceptance.py
LUME_KAFKA_CTE=1 python3 scripts/kafka_acceptance.py
```

44 组固定 Flink 2.0.0 案例包含 30 个执行案例与 14 个拒绝案例。执行案例比较结果多重集/指定顺序、类型、可空性和结果列名；拒绝案例覆盖递归关键字、前向/自引用、列数/重名、未使用项中的无效列/函数、名称大小写与歧义派生表。参考结果复用前核对输入、参考源码/class、classpath jar 和结果的 SHA256。

12 项进程场景覆盖：双 Worker 正常执行与浏览器；封存表损坏后原文件切面补算；采用未确认结果；Coordinator SIGKILL 后保存的布局/预算；零预算 Final 决定/提交切点的 Worker SIGKILL；单槽 4 MiB 的 p1/p4；CLI 文档示例；双输入取消归零；两侧各 65536 行的全局外存去重/排序/LIMIT；历史 v15 Worker 执行新编译计划。正常场景还由历史 Coordinator 打开图历史并在无 Source/私有产物时重放两次，文件输出只发布一次。历史 executable 由 `LUME_PRE_CTE_BINARY` 指定；缺失时报告未执行历史读取器检查。

Kafka 套件为 15 项原有检查加 3 项 CTE 扩展：正常 Source/对齐结果损坏补算，以及 Final 决定和提交切点的实际 Worker SIGKILL。两个两分区 Source 各固定 20 条，合并 40 行、去重后 30 行；新 Worker/Coordinator 无私有产物重放两次，后续消息不扩边界，read_committed 的 id 1..30 各一次。Kafka 扩展使用一个真实 Worker 的多个 Stage；双 Worker 的位置与图由文件/SQL 进程验收证明。

新增 4 项 Rust 测试，这一阶段完整工作区为 208 项（当前共享阶段总数见进度文档）。Console 显示两个真实 PID、10 个实际关系阶段、双父边和唯一 Finalize；窄屏检查横向滚动可达，截图为 `test-results/console-cte.png`。常规浏览器 12 项，专用用例总计 24 项，这一阶段共 36 项；共享阶段新增 1 项，合计 37 项；当前总数见进度文档。

报告入口为 `test-results/cte-acceptance.json`、`flink-cte-*-acceptance.json`、`flink-cte-reference-provenance.json`、`kafka-cte-acceptance.json` 及 Rust/Clippy/架构日志。通过状态以实际报告为准；完整 SQL 与流批引擎目标仍未完成。
