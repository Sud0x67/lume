# SQL 会话与脚本提交的持久恢复

这是 `--durable-jobs` 的实现能力，适用于完整计划和 v3 Source/Compute 布局。Lume 继续只以 Flink 2.0 SQL 为兼容目标，HTTP、会话和 Operation 使用原生协议。

## 保存的内容

会话保存当前 Catalog（包括计算列、Watermark、连接器属性）和 SessionConfig。脚本保存原 SQL、Session ID、Operation ID、原请求 key/实例、确认或静态结果、EXPLAIN 计划、错误及语句位置，以及已接受前缀的 Job ID/冻结执行规格。

恢复不重新解析或执行原 SQL，也不重新应用 DDL/SET。重放早先的建表请求不会撤销此后已经完成的 DROP。脚本后段失败时，已接受前缀仍保持原结果和关联作业；整个脚本回执可为 HTTP 400，不能据此推断前面的语句没有执行。

普通查询的运行结果仍从 Job 读取，SQL Operation 状态从原回执与作业实际状态推导。SHOW 等静态行和 EXPLAIN 直接保存在提交记录中。会话、脚本 Operation、Job 和控制 Operation 保持不同职责。

## 端口与发布协议

应用层声明 `SqlJournal`，负责 Session 创建、整次 `SqlTransaction` 的准入及启动重建。序列化与文件操作属于集群适配器；领域与应用不引用 HTTP、文件系统或 serde。SQL 编译在会话副本上进行，持久发布失败不将修改暴露到内存 Catalog，也不排队执行任务。

`checkpoints/sql-registry.json` 当前使用独立版本 2 和 SHA-256，兼容读取严格校验的 v1，保存会话集合与脚本准入记录。每个脚本的 `published` 标记管理跨文件发布：

1. 生成原回执、会话结果和全部冻结执行规格，校验容量及可准入性。
2. 同步提交日志，记录 `published=false`。这一步决定原提交身份，尚不允许部署。
3. 为各 Job 发布原有 `durable-job.json` v2 日志；SQL 与 Job 的不可变规格必须一致。
4. 同步 `published=true`，然后注册内存记录、排队部署并返回回执。

每次发布使用临时文件、文件 sync、rename 及目录 sync。中间 I/O 失败封闭当前 Store，客户端保留未确认票据。启动时，未发布事务可补齐尚未建立的 Job 日志，然后完成发布；若已经标记发布成功的事务丢失了 Job 日志，则拒绝启动，不能把丢失历史当作首次执行。

启动先验证全部日志与身份，再重建会话、脚本、幂等键和控制记录，最后恢复作业。没有旧 SQL 日志的目录可以升级，但不会补造旧 SQL 回执。Job v1/v2 的读取、WirePlan v1、Checkpoint v4 及 Worker 消息形状保持不变。

路径在提交时固定为绝对路径。后续验证直接比较冻结规格，不因输出目录后来出现、当前工作目录改变而重新规范化计划。会话中新定义使用其提交进程的当前目录；原表定义和已准入 Job 保留原路径。

SQL 注册文件上限 32 MiB、活动会话上限 512；SQL 与控制 Operation 合计上限 4096，Job 上限 1024。编码超限在发布前拒绝；这些不是进程 RSS 硬上限。当前使用有界全量快照；[关闭/过期](sql-session-lifecycle.md) 已开放并释放活动 Catalog，保留受回执保护的关闭身份。长期归档、增量元数据和配额回收仍待完善。

## API、CLI 与 Console

Cluster 声明 `capabilities.durable_sql=true`。Session 响应含 `persistent` 和当前 `instance_id`；SQL 回执还含 `origin_instance_id` 和 `request_instance_id`。SQL 与控制的持久能力分别声明。

同 Session、同 key、同 SQL 返回原回执。携带旧 `Lume-Instance-Id` 时，只有已登记的原 Session/key/实例/SQL 完全一致才允许重放。未知旧 key 返回 409，不执行 SQL；修改 SQL 也返回 409。新意图使用当前实例和新 key。

```bash
# 首次提交输出 session-id、request-key、instance-id，用于核对丢失响应。
lume sql --endpoint http://127.0.0.1:8081 --file query.sql

# 使用同一文件文本及首次记录的三个身份重试。
lume sql --endpoint http://127.0.0.1:8081 --file query.sql \
  --session <原session-id> --request-key <原key> --instance-id <原实例>

lume operation status <原operation-id> --endpoint http://127.0.0.1:8081
```

指定 SQL request-key 必须同时指定原 Session 与实例。离线执行不接受远程会话/重试参数。

Console 在 sessionStorage 保存会话 ID，刷新先查询原会话；持久服务重启后可继续使用同一 Catalog。提交前保存原 Session/SQL/key/实例；响应丢失后暂停新提交，允许查看原 SQL、显式核对原请求或仅移除本地记录。刷新不自动 POST。核对已接受的部分失败回执时，同时展示原诊断和已接受前缀的结果。

非持久服务在同一实例内也能核对原 SQL 请求；实例改变后禁用旧请求重放。仅移除本地记录不会撤销服务端已发生的效果。

## 本地验收

```bash
cargo test --workspace
python3 scripts/sql_journal_acceptance.py
python3 scripts/sql_journal_browser.py
python3 scripts/browser_acceptance.py
```

真实进程套件覆盖完整计划与 v3 各 6 组：Catalog/配置与更换工作目录、16 次并发原请求、部分失败的多作业脚本、提交日志同步后/首个 Job 日志同步后 SIGKILL、真实响应丢失、发布后的 Job 缺失与 SQL 校验损坏。同步切点使用测试进程的 libc syscall 拦截器暂停真实 Coordinator，不改写日志、不伪造进度；确认停止时 Worker 尚无任何准入。

浏览器包含实际 Coordinator 重启后的 SQL 重试与未知旧请求拒绝，以及同实例丢响应/刷新和部分失败回执核对。Rust 测试另外检查原子失败、静态行/错误位置、非有限浮点与 signed zero、冻结路径及 v7 的宽 Decimal。v7 保持原 JSON 形状，修正内部标记枚举缓冲不支持 i128 导致的部署拒绝。

报告：`test-results/sql-journal-acceptance.json`；截图：`test-results/console-sql-journal.png`。共享本地目录与单写者锁不提供 HA 共识 fencing；其他执行布局的 SQL 注册表仍仅驻留进程。完整 SQL 兼容、历史归档和多分区执行继续按实施计划推进。

含新物理 EXPLAIN 回执的注册表使用 v3，保存不可变诊断结果；没有该类结果时仍使用 v2。旧 v1/v2 的解释回执保持原逻辑图，见 [根据部署布局生成 EXPLAIN](physical-explain.md)。
