# 有界批共享 CTE 与多消费者 DAG

状态：已实现并完成下述范围验收。共享按照同一条 SQL 中的词法绑定身份识别，不做任意相似 SQL 的公共子表达式消除。流式共享、多输入 Barrier、跨机器 Shuffle/状态服务和完整 P0–P7 仍未完成。

## 执行语义

```sql
SET 'execution.runtime-mode' = 'batch';
WITH c(n) AS (VALUES (1), (1), (2))
SELECT n FROM c
UNION ALL SELECT n FROM c
ORDER BY n;
```

同一生产者只读取 3 行；两个读者各从起点独立读取封存结果，输出 `1,1,1,1,2,2` 六行。共享减少生产计算和原始 Source 读取，不去除 SQL 重复行。与 SELECT DISTINCT、COUNT、JOIN、聚合生产者、分支 LIMIT 和嵌套 CTE 的组合保留各自关系语义。

单引用绑定会在全局需求分析后消去共享层，继续沿用已有计划和 Worker 能力。不同声明、同名覆盖或嵌套遮蔽产生不同身份，即使文本一样也不自动合并。共享外层生产者会避免重复执行其内部子图；嵌套绑定同时被直接使用时，可形成多级共享 DAG。

```mermaid
flowchart LR
    S[冻结 Source 切面] --> P[共享 CTE 生产者]
    P --> A[消费者 A 独立读者]
    P --> B[消费者 B 独立读者]
    A --> U[UNION ALL 或 Join]
    B --> U
    U --> F[唯一 Finalize 与 Sink 提交]
```

所有消费者先贡献所需列，规划器取并集后统一裁剪生产者，随后重写各端口的索引。分支需要不同列时不会把另一分支的列删掉；未使用的表达式可以裁剪。DISTINCT、排序/截断和聚合的基数依赖仍按原规则保留，COUNT(*) 的零列端口也保留行数。

`metrics.input_rows` 和最终恢复点的 Source 分区列表统计实际读取的物理叶，不按引用次数重复累计。生产者的 `rows` 是物化输出行数，可以与其原始输入数不同。例如共享聚合读取两行后产生一行，后续消费者可以多次使用这一行。

## 运行入口

```bash
cargo build --bin lume
./target/debug/lume sql --file examples/shared-cte-batch.sql
./target/debug/lume explain --file examples/shared-cte-batch.sql
# 服务按关系 Stage / UNION 文档启动，Worker 需要 v16 能力。
./target/debug/lume sql --endpoint http://127.0.0.1:8101 --file examples/shared-cte-batch.sql
```

支持本地、单 Worker 完整计划，以及跨 Worker 阻塞 Stage。完整计划并行度为 1；Stage 支持 SQL 并行度 1..32，分支 Join 复用 Hash/Broadcast 布局，生产者本身不因设置并行度 4 就复制四次。`--batch-broadcast` 仍是显式选择。独立阶段可以并发，受 Worker 槽位、任务预算与 32 个驱动上限约束。

当前跨 Worker 物化文件需要可共同访问的文件系统与一致绝对路径；本地验收使用独立进程，不能据此宣称已实现跨机器文件传输或对象存储 Shuffle。共享结果在磁盘封存，内存缓存仅持有表元数据，消费者有独立读取位置。自动空间配额、引用计数回收、手动释放和共享生产者内 Checkpoint 仍待实现。

## 领域与编译边界

领域增加 `RelInputKind::Shared`，持有绑定身份、输入和 Schema 不变量。相同身份必须指向一致的生产者；循环、冲突定义和 Schema 不一致不能执行。应用层捕获词法身份，完成全局列需求分析、单引用消除和类型绑定。核心仍无 serde、Arrow、网络或存储 SDK 依赖。

物理图构建器对共享身份只创建一次生产阶段，消费者通过各自端口引用同一 Stage。多条边可以从同一生产者指向同一消费者的不同端口，依赖调度仍只等待该生产者一次；数据读取仍按端口次数执行。叶路径为 `root/shared/<binding>/...`，嵌套共享身份独立命名；同一物理叶的 Source 切面按路径去重。

本地运行先固定全部唯一 Source 边界，再计算并缓存生产结果；Stage 运行先封存生产者产物，再解锁所有消费者。Source 文件、Kafka stop offset、消费者父 Attempt 和布局指纹均继续校验。

## 版本与恢复

| 边界 | 新版本与合同 |
| --- | --- |
| 计划 | WirePlan v4：一次编码作业级定义表，端口使用引用，不重复序列化定义体 |
| Worker | v16：显式 Whole/Stage、Hash/Broadcast，正向检查能力后准入 |
| 批图 / 产物 | profile 5 / artifact 5，布局纳入指纹 |
| Source 切面 | RelCut v3，物理叶唯一，原始读取数与派生行数分开 |
| 作业日志 | journal v9，保存原配置、布局、依赖引用与重试预算 |
| 最终恢复点 | CPF8，仅用于共享关系的 Batch Final |

v4 解码拒绝重名绑定键、缺失/未用定义、循环、Schema 冲突与超限图；使用类型化 RawValue 路径保留 i128。v1/v2/v3、v11..v15、旧产物与 journal v5..v8、CPF4..CPF7 保留其合同，不因新解码器认识共享节点就放宽版本校验。旧 Worker 在 Job/Task 准入前拒绝共享计划；旧真实 executable 验证拒绝 journal v9 和 CPF8。

生产者损坏后，从原始冻结切面重算生产者，所有父引用失效的消费者及后继都重新计算；不把已依赖旧生产 Attempt 的结果当作新依赖的结果。生产者封存但完成回执丢失时可以接管其产物，无需重读已删除的输入，故障按原策略消耗重试预算。Coordinator 重启使用保存的布局和预算。

Final 决定优先于重试预算处理。已决定/提交的输出使用 CPF8 重放，可以删除原始输入和私有关系产物，重复重放不重复发布 Sink。共享表的行数不等于物理 Source 输入数，恢复校验分别验证两者。

## SUM(INT) 对照修正

共享聚合对照暴露了既有的整数 SUM 返回类型偏差。新的 SQL 绑定将 SUM(INT) 降为既有的精确 DECIMAL(38,0) 累加、模运算和 INT 转换，保留 INT 返回宽度、32 位有符号环绕以及空结果 NULL；DISTINCT 也保留。u64 范围内的输入计数与 i32 值之积可放入该累加类型。

没有修改旧未降级 SUM 内核的类型推导或解释：已保存的旧 BIGINT 结果计划仍能读取并执行。该修正使用已有表达式编码和算子，不依赖新的私有函数。四个固定 Flink 案例验证正/负溢出、DISTINCT 溢出和空输入；普通类型、自动批路由及 SQL 注册表也回归。其他表达式、标识符和整数运算边界仍由完整 SQL 兼容矩阵推进，不能据此宣称全部算术规则完成。

## 验收与证据

```bash
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/shared_cte_acceptance.py
python3 scripts/flink_shared_cte_acceptance.py
LUME_CTE_REMOTE=1 LUME_SHARED_REUSE_REFERENCE=1 python3 scripts/flink_shared_cte_acceptance.py
LUME_CTE_STAGES=1 LUME_SHARED_REUSE_REFERENCE=1 python3 scripts/flink_shared_cte_acceptance.py
LUME_CTE_PARALLEL=4 LUME_SHARED_REUSE_REFERENCE=1 python3 scripts/flink_shared_cte_acceptance.py
LUME_CTE_PARALLEL=4 LUME_CTE_BROADCAST=1 LUME_SHARED_REUSE_REFERENCE=1 python3 scripts/flink_shared_cte_acceptance.py
LUME_KAFKA_SHARED_CTE=1 python3 scripts/kafka_acceptance.py
```

固定 Flink 2.0.0 的 24 组查询比较结果多重集或指定顺序、类型、可空性和名称，覆盖需求并集、空投影、外连接、去重/排序/截断、聚合/UNION 生产者、多级共享、遮蔽和宽 Decimal。参考结果复用前验证输入、参考源码/class、全部 classpath jar 和参考结果 SHA256。共享阶段新增 8 项 Rust 测试，当时全工作区 216 项（当前总数见进度文档），包括同生产者重复输入端口、全局裁剪、旧宽 SUM 内核、v4 注册表与拒绝旧版本重标、CPF8 无缓存恢复。

12 项真实进程场景覆盖正常双 Worker 与图历史；生产者损坏后全部依赖分支重算且不扩展文件清单；直接接管丢失回执的共享生产者；Coordinator SIGKILL 后原布局/预算恢复；零预算 Final 两切点；单槽 4 MiB 的 p1/p4；CLI 文档示例；一个生产者与两个长时间 Join 消费者并发取消；65536 行一次 Source 读取、131072 行 UNION ALL 的外存全局排序/LIMIT；实际旧 Worker 拒绝。各场景末尾核对活跃数、预留字节与队列字节归零。

Kafka 套件共 18 项，其中 3 项共享扩展验证一个两分区 Source 固定 20 行、两个读者合并 40 行。生产者和消费者损坏后按原 stop 重算，Final 决定/提交时实际 Worker SIGKILL；新 Worker/Coordinator 删除私有产物后重放两次，后续记录不扩展切面。read_committed 中 id 1..20 各两次，保留 UNION ALL 多重性，并未重复发布事务。

Console 显示唯一 Shared CTE、两条消费者边、实际 PID、阶段表与唯一 Finalize，窄屏可滚动到最后阶段；截图 `test-results/console-shared-cte.png`。共享阶段常规浏览器 12 项，专用用例 25 项，共 37 项；当前总数见进度文档。回归还包含 22 项 SQL 自动批、12 项 SQL 注册表与原 44 项 CTE；这些报告的范围不等于完整 Flink 验收。

报告入口：`test-results/shared-cte-acceptance.json`、`flink-shared-cte-*-acceptance.json`、`kafka-shared-cte-acceptance.json`、Rust/Clippy/架构及回归日志。具体状态以本次实际报告为准。
