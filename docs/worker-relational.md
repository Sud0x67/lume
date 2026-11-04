# 独立 Worker 的有界关系计划

状态：独立 Worker 完整单任务布局已完成本文限定范围验收。完整 P0–P7 与流式 Join 仍未完成；跨 Worker 批 Stage 已见 [关系批 DAG](relational-dag.md)。SQL 是 Flink 2.0 的兼容面，RPC 与管理 API 均由 Lume 定义。

## 运行

从项目目录分别启动：

```bash
./target/debug/lume worker --rpc-address 127.0.0.1:8082
./target/debug/lume start --worker http://127.0.0.1:8082 \
  --web-address 127.0.0.1:8111 --data-dir .lume/relational-worker
./target/debug/lume sql --endpoint http://127.0.0.1:8111 \
  --file examples/join-batch.sql
```

Console 使用同一个原生入口。可配置多个 Worker，不同作业可分布到不同 Worker；同一关系查询的左右输入、Join 和输出核当前在一个 Worker 内执行。多个输入的 Source 与存储原理见 [关系输入与批 Join](relational-batch.md)。

当前要求显式 `execution.runtime-mode=batch` 和 SQL 并行度 1。SQL `automatic` 仍明确拒绝；内部 Auto 配置按有界性核对已解析的物理模式。任务预算至少 2 MiB，不接受周期 Checkpoint；批作业只持久化 Final。与其他完整计划任务一样，Coordinator、Worker 需能访问相同的本地路径。

## 版本化边界

新 Worker 广告 v11、关系批执行、WirePlan v2 和 Checkpoint payload v6。旧能力广告与 RPC v1–v10 的 DTO 保持不变。Coordinator 根据能力选择 Worker，并递归检查所有叶 Source 的计算列要求；混合集群中的旧 Worker 继续执行原有任务。

v11 部署显式携带完整版本化计划、任务身份、配置、状态后端、恢复路径和保留策略。线上计划包含完整关系树，不把 Join 替换为 Singleton、第一张表或连接器参数。解析完成后，内部复用已有准入、租约、执行线程、幂等身份和控制状态机；实际执行器收到的仍是完整关系计划。

部署前校验输入结构、端口 Schema、投影与谓词类型、配置、身份和资源。非法请求不占槽、不增加已准入 Task。相同 Attempt 与相同内容重试只返回原准入；修改内容会冲突。i128 Decimal 通过类型化编码与显式版本读取，避免中间 JSON 数值缓冲丢失精度。

Coordinator 递归固定所有叶文件路径，并固定 Sink、状态目录、恢复根与恢复点。Worker 使用这些路径，不能依赖 Worker 当前工作目录。

v11 提供独立的恢复 Descriptor 和只读 Join 指标查询。前者使用版本化计划，可读取 CPF6，也能读取旧单输入恢复点；后者受 Worker 实例和 Coordinator 所有权校验，只读查询不续租。控制与结果事件复用原有版本，不扩展旧事件枚举。

## 最终提交与恢复

CPF6 记录每个叶 Source 的实际切面，以及派生关系行数和原始输入总数。外层核拥有唯一 Sink prepare/决定/提交协议，私有子查询不会发布用户数据。Final 之后错误仍报告需要恢复协调，不能伪报成功或重新选择输入。

显式 Restore 可在新 Worker、新 Coordinator 和不同工作目录执行。恢复先协调已决定的 Sink，再返回持久结果；两侧输入和临时 Join 表均可不存在。Console 将这次执行显示为 Finalize，不把原输入树渲染为重新计算的算子。

本文描述非持久 Coordinator 的完整单任务布局。`--batch-stages` 已通过独立 v12 部署与 v5 关系日志开放 [跨 Worker 批 DAG](relational-dag.md)。`--durable-jobs` 和 `--pipeline` 仍在准入前拒绝，需要补齐对应关系日志或多输入对齐。不会静默绕过持久化或将多输入压进旧日志。

## Console

首次执行的所有关系节点标注实际 Worker PID，Join 保持两条真实输入边。详情显示 Hash/分区 Hash/倾斜回退、输入输出行数和 Spill；恢复能力标注“多输入批最终提交”。终态重放只显示 Finalize，Join 指标留空。

取消可中断私有输入物化并清理工作目录，不发布部分用户结果。控制连接失效后，5 秒租约取消实际内核；只读资源轮询不会延长其生命周期。

## 验证入口

```bash
cargo build --workspace
cargo build --workspace --examples
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/join_acceptance.py
python3 scripts/worker_join_acceptance.py
LUME_JOIN_REMOTE=1 python3 scripts/flink_join_acceptance.py
LUME_KAFKA_JOIN=1 python3 scripts/kafka_acceptance.py
```

协议/规范化/模式新增 4 项 Rust 测试。9 项真实进程检查覆盖：混合能力与真实 PID、丢失部署响应、宽 Decimal、无效 DTO/旧入口拒绝、不同 cwd 与嵌套计算列、Final 回调故障、无输入重放、取消、只读轮询不续租与真实 Console。既有 Join 浏览器用例增加 Worker 模式，保持 30 个具名浏览器用例。

同一 16 组实际 Flink 2.0.0 批 Join 对照已在 Worker 上运行，比较结果、类型、可空性和指定排序。Kafka 扩展覆盖两个两分区 Source、事务 Sink、Final 的决定/提交阶段 Worker SIGKILL，以及新 Worker/Coordinator 重放两次；读取 read_committed 验证输出只出现一次。该验证不代表跨 Worker Join 或流式多输入恢复。

证据入口：`test-results/worker-join-acceptance.json`、`flink-worker-join-acceptance.json`、`kafka-join-acceptance.json` 与 `console-worker-join.png`。
