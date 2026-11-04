# 本地流式外连接与私有聚合 SQL

本阶段将 [本地变更任务](change-task.md) 接入公开 SQL 编译、本地运行、CLI、原生 HTTP 操作和 Console。SQL 以固定 Flink 2.0.0 为基线；管理接口为 Lume Native API。完整 P0–P7 继续推进。

## 运行相同关系的流与批作业

```bash
cargo build -p lume-cli
npm --prefix web/lume-console run build
./target/debug/lume start --local --data-dir .lume/change-sql-preview --web-address 127.0.0.1:8131
# 另一个终端，向本地服务提交。
./target/debug/lume sql --endpoint http://127.0.0.1:8131 --file examples/stream-outer-join.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8131 --file examples/stream-outer-join-batch.sql
# 离线 CLI 同样可以运行。
./target/debug/lume sql --file examples/stream-outer-join.sql
```

两个 Source 各生成 20 条记录，每个连接键各五条。最终四个 bucket 的 n 均为 25，总计 100 个匹配；流作业在运行中维护结果并撤回不再成立的补 NULL 行，批作业在 EOF 后返回最终关系。Console 可提交相同脚本。

持续作业可去掉两个 number-of-rows，使用保存并停止、恢复或取消控制其生命周期。普通外连接不会按 EOF、Watermark 或超时删除另一侧历史状态。没有隐式 TTL，长期空间管理仍需继续实现。

## SQL 与执行语义

支持追加文件/datagen/VALUES 输入上的 LEFT、RIGHT、FULL，以及它们与 INNER/CROSS、投影、过滤、无状态 CTE、UNION ALL、分组聚合和 HAVING 的树形组合。私有聚合可以产生更新并继续进入另一个 Join 或聚合；COUNT/SUM/AVG/MIN/MAX 与 DISTINCT 参数复用可撤回状态核。

关系层推导是否需要传播撤回：外连接、私有聚合或已有更新的子关系使父关系使用 Retract。每个 Map、Union、Join 和 Aggregate 都处理完整变更，不能把私有分支当成追加输入。Source 仍传递真实原始行，图内投影与算子状态保留其各自身份。

列裁剪保留私有流聚合的完整计算核，通过输出列选择丢弃不需要的字段；即使上层只选择常量，也保留聚合关系的基数。流批的关系语义共用同一 IR，物理执行分别使用增量图和批算法。

文件与 Kafka 的普通追加 Sink 继续拒绝更新关系。当前新路径支持 SELECT、print 和 blackhole；引擎内部使用类型化 RowOp 日志保护提交与恢复。这些日志保存在作业目录的 change-output 中，不是用户声明的普通 JSON 结果表。事务 Kafka 输出与可撤回的外部格式继续接入。

## 计划与快照边界

| 契约 | 当前内容 |
| --- | --- |
| Plan9 | 显式根查询核、完整关系树、Retract 标记、类型与有界性验证 |
| SQL 任务快照 | profile=sql_change_task，version=2；完整 SQL、Plan9 与原生关系图共同绑定 |
| 原生组件任务 | 原有 local_change_task/version1；缺省不写 submission 字段 |
| 旧执行协议 | Plan8/Worker24/CPF12 保留原解释；没有为它们扩大可接受结构 |

SQL 任务快照的 version2 是独立 profile 的版本，不是旧 CPF2。当前 CLI 按明确 profile 分派；历史 CLI、当前旧 Worker 描述/部署路由拒绝该新能力。

提交前校验 Plan9 与关系图一致，指纹同时绑定原始 SQL、计划、Source 描述、Sink 身份和时区。恢复使用存储的计划，不重新编译当前 SQL 代替旧状态。恢复前检查配置、状态文件和 Source 位点，并取得同一恢复链的独占写锁。所有活跃读取器校验真实文件指纹与位置、输出轮次打开之后，才上报恢复就绪；输入已改变时 Restore 操作本身失败。

SQL 作业调用既有应用端口和原生操作资源。快照尝试按同一编号报告准备、已决定、完成或失败/需要恢复；手动操作的关联标识不被周期点覆盖。先持久化决定，再幂等发布日志，最后报告完成。Savepoint、Stop 与 Final 恢复复用这一规则。

同一恢复链只允许从最新决定继续。恢复创建新的管理 Job，沿用原状态链与输出前缀；旧点不重新分叉写入原输出。Final 重放只协调既有提交，不重开原输入。

## Console 与部署

使用 --local，Console 显示“关系变更状态恢复”，支持解释、提交、作业图、变化物化结果、Savepoint、保存并停止和恢复。新路径保留全部决定；界面明确显示此策略并关闭手动释放入口。

默认完整计划布局后续已通过 [Worker25](worker-changes.md) 开放 Plan9；流水、持久远程 Coordinator 与批 Stage 仍在准入前拒绝。旧 Worker 的能力端点仍只声明原计划版本，旧恢复描述路由也拒绝新 SQL profile。

Kafka Source、外部变更 Sink、网络输入/输出、窗口撤回、共享流生产者、Upsert、分布式状态和长期保留/回收继续实现。当前为一个本地或独立 Worker Task 内的多个有状态算子。

## 本地验收

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo fmt --all --check
python3 scripts/check_architecture.py
cargo build -p lume-cli
cargo build -p lume-engine --example change_sql_process --example change_task_process --example change_graph_oracle
npm --prefix web/lume-console run build
python3 scripts/flink_change_sql_acceptance.py
python3 scripts/change_sql_acceptance.py
python3 scripts/change_sql_process_acceptance.py
python3 scripts/change_sql_legacy_acceptance.py
python3 scripts/change_sql_browser.py
python3 scripts/change_sql_regressions.py
python3 scripts/change_sql_summary.py
```

固定 Flink 2.0.0 的 14 个查询在流批两模式共 28 项比较结果多重集、类型、nullable 与列名，覆盖重复/NULL、外连接残余条件、USING/NATURAL、嵌套、私有聚合、HAVING、UNION 和聚合输出裁剪。

公开接口验证只读 EXPLAIN、Savepoint/Stop/恢复、完整物理变更日志、重复 Final、正确摘要下的非法元数据、九种旧 Worker 恢复描述拒绝与五种布局准入拒绝。六组实际 SIGKILL 覆盖初始、处理中、决定后、发布后、Stop 与 Final 决定后；旧 CLI 不提前发布新决定，当前 CLI 可重放新终态。

真实历史版本1任务写入程序经强杀后由当前程序恢复，再由历史程序重放当前版本1终态。Console 使用真实浏览器验证解释、提交、保存点、两次停止与恢复、结果及桌面/窄屏显示。原生任务、关系图、既有 SQL、历史 Worker 和内连接进程故障保留独立回归。

首次接口验收发现 Savepoint 尝试编号未上报，已修复并增加生命周期回归。恢复就绪事件也已后移到活跃输入校验之后，通过真实 SQL 进程强杀、修改输入与 HTTP Restore 验证操作失败且不读取新数据。另一次与全量磁盘测试并发的运行在60秒观察期限内推进到144/240行；与该测试分开后，相同240行输入在约8秒的恢复阶段内完成。原始状态与进度证据保留，未将该观察解释为已证明的耗时根因或性能保证。

证据汇总见 test-results/change-sql-summary.json。完整目标、未完成边界与后续交付见 [实现进度](progress.md)。
