# 分区 SQL 全局决定与恢复

状态：生产切面/提交组件已实现；真实 Source 与三个关系 Stage 的本地串行编排、进程强杀恢复已验收。尚未接入公开 Worker 并行部署、持久 Job/SQL 配置或 Console；完整 P0–P7 继续推进。

## 独立格式与参与者

新增 `sql_keyed_change_stages/version1`，对应清单 `sql_keyed_change_stages_manifest/version1` 和释放凭据 `sql_keyed_change_stages_release/version1`。旧 `sql_change_stages/version1` 仍保持单实例 Stage 的解释，不接受新格式伪装或扩展其旧字段。

`Spec` 冻结 SQL、Plan9、作业身份、配置、固定组数和输出根目录；`Round` 固定本轮 epoch、目的、控制身份、Coordinator、执行并行度及完整参与者。改变归属只改变后续 Round 的并行度与 Attempt，不重新解释 SQL 或固定组身份。首轮必须为零输入、零输出的 Checkpoint，后续 epoch 严格递增。

参与者按规范编译结果登记，顺序为原始 Source，随后逐 Stage 的宿主和各 Owner。宿主持有 Router 与 Merge；全局聚合/非等值等单实例 Stage 沿用编译器推导的实际并行度。调用者不能省略空 Owner、重复参与者或重新定义拓扑。每轮不超过 4096 个参与者，单份清单不超过 16 MiB。

准备记录绑定完整 Round 指纹和确切 Task/Worker/Attempt。相同准备可重试，冲突、旧轮次、错 Owner、错角色和缺失参与者均拒绝。准备状态采用外部枚举标签，使嵌套的数字键快照能直接从 JSON 解码；实际清单读回属于验收要求。

## Source、状态与输出的一致切面

原始 Source 准备完整 `StreamLeafCut`，在批次边界保证 `delivered == state.offset`。其位点、EOF 与 Router 的原始端口逐项对应；目前接收原始追加 Source，不包含时间状态或 CDC Source。共享 Source 的文件选择必须一致。

宿主准备原始账本、分发/过滤历史、Merge 各 Owner 收据及组输出游标；Owner 独立准备自身组状态及收据。Collector 按规范计划重新组装每 Stage，再组装 `keyed_change_stages1`。完整导入校验审核原始账本、每组实际程序状态、多重集、组身份、EOF 与所有 Stage 边的精确 RowOp 历史。

所有状态文件必须为决定目录内的规范路径，长度和 SHA 与准备记录一致。根输出复用 `StageOutput` 的原生变更日志，只有根 Stage 可以持有输出。日志文件、类型、变更历史必须与根 Merge 完全一致；准备者不能自行发布输出。

历史核对禁止输入位点、EOF、组内游标、过滤历史或输出回退。输入/输出计数未变化时，其散列也必须不变；已出现的组不能丢失。Kafka 历史还核对集群、Topic、分区集合、逐分区位点和固定终点，不能用总读取数增长掩盖某个分区回退。Kafka 连接器在这条新链路上的真实 Broker 验收仍待接入。

## 持久化与释放

`keyed_sql_commit::Lineage` 使用本地排他锁和不可覆盖的原子发布。提交顺序为：审核完整准备集、持久化决定、报告 decided、幂等发布根输出、报告 committed/reported，最后发布绑定确切决定 SHA 和 Round 指纹的释放凭据。

准备齐全或决定文件存在都不足以释放输入。任何回调失败都不会产生释放凭据；重新取得租约后必须先重读并协调最新决定，才能开始下一轮。发布结果不确定时必须重新打开日志。接收方读取释放凭据时重新核对决定及已发布输出。

恢复必须指定最新持久 epoch，不能默默退回更旧位置。恢复可以使用新的 Owner 数，组输入/输出逻辑游标持续，Attempt 收据重新计数。Final 是终态：可在新的执行归属下读取已完成结果，不为同一个 Final 创建新决定或再次输出。该本地排他锁不构成跨机器 HA 或共识机制。

## 本地验收

```sh
cargo test --locked -p lume-engine --test keyed_sql
python3 scripts/keyed_sql_acceptance.py
python3 scripts/keyed_sql_flink.py
python3 scripts/keyed_sql_summary.py
```

专项覆盖真实文件 Source、SUM → FULL Join → COUNT/SUM 三个 Stage、NULL、组状态准备、3→5 恢复及 EOF 后以 7 个 Owner 打开终态，核对独立整图执行器和实际日志。缺失/冲突/错误准备、回调失败、损坏输出/释放凭据和非最新恢复均拒绝；另有逐 Kafka 分区历史的纯状态测试。

进程专项分别在读取后未准备、准备后未发布、决定持久化、输出已发布和 Final 阶段强杀，覆盖内存和磁盘后端。强杀前固定已核验身份的内核进程句柄；恢复前丢弃工作缓存，终态恢复前删除原始输入文件。10 组案例保留 34 个真实全局决定、590 份状态产物，并通过固定 Flink 2.0 的 68 项流/批切面对照。验收脚本冻结专用测试二进制；正常 Rust 回归忽略该进程驱动入口，由脚本明确调用。

这轮进程编排在本地串行运行各 Stage/Owner。前一轮独立 Owner/data31 的真实 TCP 验收仍保留；两项证据不合并宣称已经完成公开多 Worker 的全局切面。下一步必须把新 Collector/Lineage 与实际 Source21、Owner31、宿主的逐通道 Barrier/EOF、Worker 票据/预算/租约/退役和持久 Job 接起来，再通过原生 API/Console 的真实并行故障与扩缩容验收。
