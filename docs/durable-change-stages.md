# 多 Compute 流作业的持久协调

状态：已实现，进程故障与 Console 专项通过；最终构建、固定 Flink 对照及旧路径回归由 `test-results/durable-stages-summary.json` 绑定。完整 P0–P7 仍未完成。

本文记录原Worker29与作业6/SQL5契约。当前新目录默认使用 [Worker30准入保护](admission-fencing.md) 和作业7/SQL6；旧目录仍固定原协议。历史部署可显式添加 `--change-stages-version 29`，无需改写旧快照。

在 [Worker29 多 Stage](worker-stages.md) 上增加可选 `--durable-jobs`，复用已有应用层 Job、Operation、SQL 会话、幂等提交和重启用例。SQL 仍以固定 Flink 2.0.0 为基线，REST 与部署协议均为 Lume 原生。

## 运行

五个独立终端分别启动 Worker；随后启动 Coordinator。也可以在槽位足够时合并进程，但当前每个状态 Stage 只有一个实例。

```sh
lume worker --rpc-address 127.0.0.1:8182 --slots 1
lume worker --rpc-address 127.0.0.1:8183 --slots 1
lume worker --rpc-address 127.0.0.1:8184 --slots 1
lume worker --rpc-address 127.0.0.1:8185 --slots 1
lume worker --rpc-address 127.0.0.1:8186 --slots 1
lume start --change-stages --durable-jobs \
  --worker http://127.0.0.1:8182 --worker http://127.0.0.1:8183 \
  --worker http://127.0.0.1:8184 --worker http://127.0.0.1:8185 \
  --worker http://127.0.0.1:8186 \
  --restart-attempts 3 --restart-delay-ms 100 \
  --data-dir .lume/durable-stages --web-address 127.0.0.1:8181
lume sql --endpoint http://127.0.0.1:8181 --file examples/stream-change-stages.sql
```

Coordinator 重启沿用同一数据目录；重启参数不会重置已经持久化的作业重试预算。有限输入在流模式下完成 EOF、全局 Final 和输出提交后成功；删除示例两张表的 `number-of-rows` 可持续运行。

本布局接受已开放的流式 Plan9。批 SQL 继续使用既有批执行布局，本开关不代表自动路由任意 SQL。只使用 `--change-stages` 时仍是显式恢复模式，非零自动重启次数继续拒绝。

## 版本和兼容边界

| 契约 | 版本与含义 |
| --- | --- |
| SQL 方言 | 固定 Flink 2.0.0 子集；本次没有增加语法 |
| 计划、Task 准入与数据 | Plan9、Worker29、原始 Arrow21、RowOp28，保持原解释 |
| 全局 SQL 恢复点 | `sql_change_stages/version1`，程序状态2、释放凭据1，保持原解释 |
| 持久作业日志 | `durable-job.json/version6`，明确多个 Source 和多个 Compute |
| SQL 注册表 | `sql-registry.json/version5`，明确 `execution_layout=change_stages` |
| 管理接口 | Lume Native API，版本与 SQL/内部日志分别演进 |

作业日志摘要域为 `[6,"raw_sources_multiple_change_computes",job,controls]`。SQL 注册表摘要域为 `[5,"sql_change_stages",registry]`；即使只创建会话或 SQL 事务尚未发布作业，版本5也已限定布局。

旧 v1–v5 作业日志、旧 v1–v4 SQL 注册表保持原编码和摘要。新增可选布局字段在旧注册表中省略；不能将已有旧布局注册表静默认领为多 Stage。新读取器拒绝校验和正确但版本、Task 角色、重复/缺失 ID 或拓扑不一致的日志。

Worker29 本身已经具备固定 Source、初始零切面、所有者心跳、Task 写锁和精确释放能力，持久日志由 Coordinator 持有，因此无需虚构新的 Worker 数据版本。真实上一轮 Worker29 可以承载新 Coordinator；旧 Coordinator 拒绝新作业/SQL 日志且不改写其 JSON。

## 启动恢复协议

1. 获取 Coordinator 数据目录租约，读取冻结的 SQL/计划、配置、作业、控制和 SQL 提交身份。
2. 补齐已持久 SQL 事务中尚未发布的 Job，保持原 Job ID 和原回执，不重新解析或执行 SQL 脚本。
3. 按持久化的部署意图退役旧 Attempt；实例已替换时核对新实例身份。
4. 同时取得原全局 writer lease 和所有 Task writer lease，再读取最新全局决定。不能只因租约时间已过就假定旧 writer 已退出。
5. 校验冻结规格与已记录的最新决定；缺失已知决定、损坏状态或来源不符均失败，不回退成新 Source 读取。
6. 协调原输出及可失败回执；需要继续计算时部署新 Attempt，所有输入、状态、根输出和恢复就绪回执完成后才释放 Ready。

没有任何已决定切面且原作业未显式 Restore 时，可以复用已固定的 genesis，重新建立读取前零切面。已经记录过决定就不能再走这条路径。

Final、已决定 Stop 和 Cancel 的输出协调不部署新的 Source/Compute。需要继续的 Stop 意图则先恢复原切面，再于 Ready 释放前安装 Stop；读取前收到 Stop 的情况仍保持两个 Source 都为0。

## 自动重启与 fencing

活跃作业的可恢复 I/O 失败与 Coordinator 丢失共享持久重试预算。重试先持久记录原因、编号、原部署和恢复路径，随后退役原图并恢复同一个 Job。Stop/Cancel 抑制新的自动重启；作业的终态历史与原控制回执保持原身份。

Worker 被替换时，旧实例/Attempt 仍被拒绝。Coordinator 通过实例查询确认替换后，将该传输身份失效归为可恢复 I/O；不会把任意 SQL、状态或控制冲突都当作重试理由。

部署和释放包含完整状态验证，使用独立的30秒元数据 RPC 预算且每次调用只保持一个请求在途，调用端约30毫秒轮询取消。状态和 Round 等控制请求保留短时限；独立心跳不确认数据、事件或事务。不能通过跳过状态校验来缩短恢复时间。

## 控制操作、SQL 与 Console

SQL Session、脚本回执/key、控制 Operation/key、Stop/Cancel 意图和部署前意图均由原有端口持久化。HTTP 响应丢失后可用原实例和原 key 查询/重放原操作，不能因此生成第二个 Job；不同 payload 复用 key 仍拒绝。

多语句 SQL 的待发布事务可包含两个独立执行规格。首个 Job 发布后退出时，重启补齐另一个 Job，原语句结果和 Job ID 不变。未能证明的普通 Savepoint 请求不自动变成一个新请求。

Console 继续展示真实五 Worker、Arrow/RowOp 图、原生恢复能力、持久管理和重试信息。浏览器专项在保存并停止后强杀/原址重启 Coordinator，刷新并查询原 Savepoint，再从原恢复点继续并再次停止；桌面与窄屏均验证。

## 验收与复现

```sh
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all -- --check
python3 scripts/check_architecture.py
cargo build --workspace --locked
(cd web/lume-console && npm run build)
python3 scripts/durable_stages_acceptance.py
python3 scripts/durable_stages_interop.py
python3 scripts/durable_stages_browser.py
# 另可用已启动的专属预览执行 CLI 验收。
python3 scripts/durable_stages_cli.py
python3 scripts/durable_stages_flink.py
python3 scripts/durable_stages_regressions.py
python3 scripts/durable_stages_summary.py
```

当前401项 Rust 通过。11项真实进程/管理场景包含 SQL 事务发布、首 Job 发布、Checkpoint/Savepoint/Stop 决定、Stop/Cancel 意图、释放前零 Stop、历史回执和两种 Worker 自动重启。系统调用 gate 只在真实发布及目录 fsync 后阻塞写入线程，不修改日志或模拟 ACK；保留故障点原始 JSON 与进程身份。

另有三项真实历史 Worker/旧 Coordinator/决定丢失检查，以及实际 Console Coordinator 重启链路。固定 Flink 对照以实际 Source 切面和物化日志为输入；没有把中间 RowKind 顺序当作 Flink 兼容承诺。

新预览为 [8181](http://127.0.0.1:8181)，确切六进程句柄和构建保存在 `test-results/durable-stages-preview-fleet.json`。此前8171及更早预览保留原验收构建。

## 剩余范围

当前依赖共享本地文件系统和 OS 租约，不是跨机器持久状态或 HA 共识。尚需补齐验证期间尚未准入请求的退役与迟到部署覆盖，以及状态分区/扩缩容、Hash/Broadcast、共享流生产者、Upsert、Kafka/外部变更 Sink、窗口撤回、长期回收、通用自动布局选择和完整 SQL/P0–P7 能力。恢复点仍全部保留，未开放该布局的周期回收或手动释放。

当前固定 Flink 2.0 对照审核54个实际全局决定、324份状态产物，并对20种实际输入切面分别执行流和批查询，共40项结果/逻辑类型/列名/可空性验证。CLI在独立预览上提交同一多Stage示例，再以同key重复Final恢复，验证没有新增Task或输出。历史报告按原字节保留，当前回归另存 `durable-stages-*`。
