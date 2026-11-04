# SQL 会话关闭、空闲过期与持久回执

状态：已实现并完成下述本地验收。会话生命周期使用 Lume 原生 API；Flink 兼容边界仍为 SQL。关闭/过期释放会话 Catalog 与配置，不取消已准入 Job，不删除 SQL Operation 或撤销已执行的 DDL/外部效果。

## 操作与过期策略

```bash
# 默认不设置空闲期限。该选项仅影响此后新建的 SQL 会话。
./target/debug/lume start --local --web-address 127.0.0.1:8081 \
  --sql-session-idle-timeout-ms 1800000

./target/debug/lume session status <session-id> --endpoint http://127.0.0.1:8081
./target/debug/lume session close <session-id> --endpoint http://127.0.0.1:8081
```

完整 Worker / v3 Source-Compute 的持久会话需启用 `--durable-jobs`。本地与批 Stage 布局也可关闭/过期，但这些布局当前的 SQL 注册表仅驻留进程；此功能没有扩大其跨 Coordinator 持久范围。运行作业的冻结计划、源切面、状态、Sink 和控制 Operation 继续按原运行时恢复机制处理。

空闲期限按 `last_activity_at + idle_timeout_ms` 计算，边界时刻即过期。新的 SQL 脚本准入更新活动时间，包括返回部分失败回执的脚本；读取 Catalog、状态、Operation、轮询页面或重放原 SQL/key 都不延长期限。Clock 端口注入时间，活动时间不因时钟回退而减小，期限求和饱和处理。

期限随会话保存。Coordinator 重启不重置旧期限，改变启动参数也不覆盖已创建会话的策略。旧 v1 注册表迁移时保留无期限状态，时间元数据为未知旧值 0，不凭当前配置推造历史活动时间。

独立维护任务每秒批量处理到期项；创建、读取、提交和 EXPLAIN 入口也检查到期状态。后台任务只调用应用用例，HTTP 层不持有过期决策。持久发布发生 I/O 不确定性时，Store 封闭后续写入，维护任务停止并报告错误；重启从磁盘确定结果，不将未确认的关闭当作成功。

## 原生 API 与 UI

| 方法与路径 | 行为 |
| --- | --- |
| POST /api/v1/sql/sessions | 创建，返回状态、期限与持久能力 |
| GET /api/v1/sql/sessions/{id} | 返回 open/closed 元数据；closed 的 tables 为空 |
| DELETE /api/v1/sql/sessions/{id} | 关闭，返回稳定的关闭时间与 manual/idle_timeout 原因 |
| POST /api/v1/sql/sessions/{id}/statements | open 接受新意图；closed 新意图返回 409，已登记的同 key/同 SQL 仍返回原回执 |
| GET /api/v1/cluster | capabilities.sql_session_lifecycle=true；sql_sessions 提供 active、retained_closed 数量 |

响应包括 `created_at`、`last_activity_at`、`idle_timeout_ms`、`expires_at`、`closed_at`、`close_reason`、`persistent` 和服务实例。未知身份为 404。重复关闭仍保留相同事实，不把先前的过期改成手动关闭。旧实例发起新的关闭意图返回 409；已关闭身份的只读幂等确认可以返回原事实。

Console 提供关闭与新建按钮，显示过期状态；关闭后编辑器文本和已提交作业保留，新会话从空 Catalog 开始。页面不通过状态轮询续租。存在未确认 SQL 票据时，暂不开放新的会话操作；其他客户端已关闭该会话时，原票据仍能确认，页面刷新不自动重发 SQL。

## 架构与发布

领域中的 `SqlSessionLease`、`ClosedSqlSession` 定义时间、关闭原因和不变量，不依赖网络、文件系统、serde 或异步框架。应用层在同一注册表互斥区串行决定提交、关闭和过期；副作用通过 `SqlJournal` 端口完成。后台与 HTTP 都使用这些用例。

SQL 注册表使用 v2，将活动 Catalog、租期、关闭事实与脚本记录分开保存。适配器验证 Catalog/租期键集合一致、活动/关闭身份不重叠、时间合法、所有回执引用活动或关闭身份，以及原租期的创建时间/策略不能由提交或关闭重写。

关闭先在一个同步的原子替换中移除 Catalog、发布关闭事实与必要的墓碑回收，成功后更新内存。关闭和脚本准入只有两个合法顺序：先准入的冻结 Job 保留；先关闭则后续新脚本拒绝。SQL 两阶段发布的事务锁也覆盖关闭，不能在未完成的脚本准入中途删除其会话。

新读者严格校验 v1 原形状与原校验和，再映射到无期限会话；后续写入使用 v2。v2 不放宽旧计划、Worker 或 Checkpoint 编码。实际旧 executable 产生 v1 的迁移、v2 写入后的旧读者拒绝均有进程验收。

活动会话最多 512 个，关闭立即释放活动名额。保留关闭事实最多 4096 个；超过时只回收最早且未被任何 SQL 回执引用的事实。已有回执保护其会话身份，不能因回收导致重放变成新执行。被回收且从未有回执的旧身份返回 404。Operation/Job 容量和 32 MiB 注册文件上限仍生效；长期归档、回执销毁、存储配额及更多布局的持久 SQL 管理继续推进。

## 验收

```bash
cargo test --workspace
python3 scripts/sql_session_acceptance.py
python3 scripts/sql_session_browser.py
LUME_KAFKA_SQL_SESSIONS=1 python3 scripts/kafka_acceptance.py
python3 scripts/sql_journal_acceptance.py
python3 scripts/sql_journal_browser.py
python3 scripts/browser_acceptance.py
```

新增 8 项 Rust 测试，全工作区 229 项。覆盖虚拟时钟的期限边界/回退、读取及原 key 不续租、关闭后部分失败回执与排队 Job、32 次并发提交/关闭竞态、512 活动名额与 4100 次回收、原租期不可替换、关闭写失败封闭、v1 迁移和有效校验和下的非法寿命/重标版本。

13 项实际进程检查包含本地、完整 Worker、v3 流水、批 Stage 的关闭/CLI；持久布局重启后 Catalog 不复活、原回执不重执行；超过期限后无原参数重启仍过期；两个持久布局各自的真实 rename 前、目录 fsync 后 SIGSTOP/SIGKILL；活动名额回收；无会话访问时后台计数变化；真实 v1 生产者、v2 迁移和旧读者拒绝。故障钩子只暂停实际系统调用，不修改日志或伪造事件。Worker 在结束时核对活跃任务、预留与队列均归零。

3 项实际浏览器检查关闭/新建与编辑器/作业保留、页面轮询期间过期，以及响应丢失后会话被关闭仍能用原身份确认一次 SQL。检查桌面与窄屏，截图为 `console-session-closed.png`、`console-session-expired.png`、`console-session-lost-reply.png`。当前共 41 项浏览器用例，常规 12 项，专用环境 29 项由各自脚本执行。

Kafka 共 19 项，其中 4 项关闭扩展分别在完整 Worker/v3 的初始与提交决定切点实际杀死 Coordinator。恢复后使用同 Job、原 latest 位点和重试预算，Catalog 保持关闭，原 SQL/key/实例仍返回同回执；事务 Sink 最终只有 id 1..40 各一次。

回归还通过原 12 项 SQL 注册表进程、4 项原 SQL 浏览器、常规浏览器、HTTP、格式、Clippy 与架构检查。报告见 `test-results/sql-session-acceptance.json`、`sql-session-browser.json`、`kafka-sql-sessions-acceptance.json` 与 `session-summary.json`。这些证据不表示完整 P0–P7、Flink SQL、流式多输入或 HA 已完成。

物理 EXPLAIN 回执已独立持久保存：关闭会话后仍可按原 key 核对，重启及布局变化不重新规划。含该类结果的注册表显式使用 v3，其余仍使用 v2，见 [物理 EXPLAIN](physical-explain.md)。
