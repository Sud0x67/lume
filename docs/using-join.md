# 有界批 JOIN USING 与 NATURAL JOIN

状态：已实现，限定范围的本地验收见下文。SQL 对照固定 Flink 2.0.0，提交 `cc017da9ae12ea58d473d730a84d39440ef928a3`。流式 Join、多输入 Barrier 和完整 P0–P7 仍未完成。

## 执行与输出

```sql
SET 'execution.runtime-mode' = 'batch';

SELECT k, a.k AS ak, b.k AS bk
FROM (VALUES (1), (2)) AS a(k)
FULL JOIN (VALUES (1), (3)) AS b(k) USING (k)
ORDER BY k;
```

| k | ak | bk |
| --- | --- | --- |
| 1 | 1 | 1 |
| 2 | 2 | NULL |
| 3 | NULL | 3 |

`k` 是合并键，`a.k` 与 `b.k` 是外连接补空后的原始列。INNER/LEFT/RIGHT/FULL 均支持 USING 和 NATURAL；CROSS 不接受这两种条件。NULL 键沿用普通等值 Join，两个 NULL 不互相匹配；重复键保留关系多重性。

USING 按首次出现顺序排列合并键，再排列左右两侧其余列；重复键名如 `USING(k,k)` 去重。NATURAL 按左侧字段顺序找共同名字；没有公共名字时执行恒真条件 Join，也保留外连接的空侧行为。左右键推导公共类型；原始限定列保留各自类型。已有 Decimal 精度、显式转换和表达式类型限制继续生效。

无前缀 `*` 输出合并键，`a.*`、`b.*` 保留对应侧所有原始列。结果标签按固定版本规则唯一化，例如 `k,k0`；标签唯一化不会放宽输入绑定的歧义检查。派生查询或 CTE 形成新的 SQL 命名边界。

本地、完整 Worker、阻塞 Stage、分区 Hash 和显式 Broadcast 均可运行；Join 与 UNION、共享 CTE、全局排序/聚合、外存内核及现有恢复机制可组合。当前 Stage 仍依赖 Worker 共同可见的文件系统，不表示已有跨机器 Shuffle 服务。

## 固定版本的子句与嵌套规则

这里使用实际 2.0.0 JAR 的接受/拒绝和结果作为判据，不能把所有子句都改成理想化的同一种名称解析。

- `USING` 的 SELECT 表达式可使用合并键；单层 `GROUP BY k`、投影后的 `ORDER BY k` 也有对应展开。
- WHERE、HAVING 和父 Join 的 ON 使用原始输入命名空间。同名 `k` 会歧义；可明确写 `a.k` 或将 Join 放入 SELECT 派生查询，再使用该查询输出的 `k`。
- NATURAL 的 `SELECT *` 合并键，但固定版本的显式 `SELECT k`、WHERE 中裸键等可能报歧义。当前按参考结果拒绝，不静默放宽。
- 多层 USING 中，`SELECT *`、显式 `SELECT k`、Join 条件与 GROUP BY 的展开有差别。例如 `a FULL JOIN b USING(k) FULL JOIN c USING(k)` 的裸 SELECT 键可能只引用前两侧；第三侧独有键在该列中为 NULL，而星号包含它。嵌套 Join 的匹配条件也按原始端口字段绑定，因此可能保留两条相同的星号键值。
- 固定版本拒绝直接给括号包裹的 Join 起别名；应使用 `(SELECT ... FROM ... JOIN ...) AS j`。SQL 前端现在明确拒绝这种非法 Join 上下文。

上述行为分别有查询对照。Calcite 的名称展开和星号字段排列是理解这些差别的源码入口，参考 [SqlValidatorImpl](https://github.com/apache/calcite/blob/calcite-1.37.0/core/src/main/java/org/apache/calcite/sql/validate/SqlValidatorImpl.java)；Lume 的承诺仍以锁定 Flink JAR 的实际结果为准，不依赖在线维护版本的规则。

## Clean Architecture 与旧计划

应用层 `join_scope` 区分原始列、限定列、星号字段、SELECT 与 GROUP BY 的合并键。它通过名称解析函数调用统一表达式类型绑定器，最终只生成已有的 InputRef、比较、COALESCE 和 Cast。

物理 Join 端口保持左右字段拼接；隐藏重复键只发生在 SQL 输出展开。外存 Join、分区路由、共享列需求裁剪、Source 切面和 Sink 提交处理同一份普通有类型计划。领域与执行内核不持有 SQL 命名空间或 HTTP 类型。

此功能不增加计划、Checkpoint、日志或 Worker 协议版本。普通关系继续使用 Plan v2 / CPF6，包含 UNION 或共享 CTE 时分别沿用其现有版本。实际历史 Worker 已执行新 SQL 降级后的计划，历史 Coordinator 已读回其终态日志；旧运行时不需要认识 USING/NATURAL AST。

## 运行与验收

```bash
cargo build --bin lume
./target/debug/lume sql --file examples/using-join-batch.sql
# 8101 按关系批 Stage 文档启动，完整示例自带 SQL 并行度 4。
./target/debug/lume sql --endpoint http://127.0.0.1:8101 --file examples/using-join-batch.sql

cargo test --workspace
python3 scripts/flink_using_join_acceptance.py
LUME_USING_REMOTE=1 LUME_USING_REUSE_REFERENCE=1 python3 scripts/flink_using_join_acceptance.py
LUME_USING_STAGES=1 LUME_USING_REUSE_REFERENCE=1 python3 scripts/flink_using_join_acceptance.py
LUME_USING_PARALLEL=4 LUME_USING_REUSE_REFERENCE=1 python3 scripts/flink_using_join_acceptance.py
LUME_USING_PARALLEL=4 LUME_USING_BROADCAST=1 LUME_USING_REUSE_REFERENCE=1 python3 scripts/flink_using_join_acceptance.py
python3 scripts/using_join_acceptance.py
LUME_KAFKA_USING_JOIN=1 python3 scripts/kafka_acceptance.py
```

66 组固定查询包含 46 个执行案例和 20 个拒绝案例，五种布局分别比较接受/拒绝、值、逻辑类型、可空性、结果标签及指定顺序。参考结果复用前校验 SQL 文件、参考源码/class、完整 classpath jar 和结果文件 SHA256。

新增 5 项 Rust 测试，全工作区 221 项。其中 Stage 测试对 46 个接受案例分别执行 Hash/Broadcast 图，逐个核对端口与产物，最终发布前不暴露变化行，并删除私有产物重放 Final。

真实进程套件 10 项：双 Worker 正常执行与 Console；原 Source 产物损坏/固定文件清单；Join 封存回执丢失后的接管；Coordinator SIGKILL/原预算恢复；零重试预算 Final 决定与提交切点；单槽 4 MiB 的 Hash/Broadcast 四分区；文档 CLI；实际历史 Worker。正常场景另用历史 Coordinator 读回终态，再删除输入/私有产物重复重放，仍只有一个文件输出。场景结束检查活跃任务、预留字节和事件队列归零。

Kafka 套件包含 15 项基础检查和 3 项 USING 扩展：两个两分区 Source 各固定 20 条，共 40 条输入；FULL USING 输出 id 1..30 各一次。Source/Exchange 损坏按原切面重算，Final 决定/提交时实际 Worker SIGKILL；新 Worker/Coordinator 重放两次仍不扩展输入边界或重复发布事务。

Console 专用浏览器检查真实双 PID、Join 双父边、唯一 Finalize，以及结果 `3,NULL,3` 中合并键与原始键的区别，并验证窄屏。截图为 `test-results/console-using-join.png`。当前共 38 个浏览器用例，常规套件 12 个，专用环境用例 26 个由各自脚本执行。

证据：`test-results/flink-using-join-*-acceptance.json`、`test-results/using-join-acceptance.json`、`test-results/kafka-using-join-acceptance.json` 与 `test-results/using-summary.json`。这些是该范围的验收，不代表完整 Flink SQL 或 P0–P7 已完成。
