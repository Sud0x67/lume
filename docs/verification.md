# 本地完整验证

本文件描述交付前的本地完整验证矩阵、运行方式、判定规则与当前结果。验证脚本都在仓库内，
证据写入被忽略的 `test-results/`，因此仓库本身保持轻量，任何机器都可以重新生成证据。

## 分层矩阵

| 层 | 内容 | 命令 |
| --- | --- | --- |
| static | `cargo fmt --all --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`scripts/check_architecture.py`、Console `npm run build` | `python3 scripts/verify_all.py --tier static` |
| smoke | 11 个快速核心套件（单机链路、恢复、控制、批、CTE/UNION、EXPLAIN、会话、流式 Join） | `python3 scripts/verify_all.py --tier smoke` |
| standard | 72 个非 Kafka、非 Flink 的本地验收套件（单机、恢复、状态、批/流、分布式进程、Kafka 组件外的全部公开链路） | `python3 scripts/verify_all.py --tier standard` |
| kafka | 真实隔离 Docker Kafka Broker 上的 26 组矩阵（流/批、流水、持久协调、Hash/并行、连接器、窗口、JOIN/UNION/CTE、Keyed raw33） | `python3 scripts/verify_all.py --tier kafka` |
| flink | 固定 Flink 2.0.0 Java oracle 的 18 个差分套件 | `python3 scripts/verify_all.py --tier flink` |
| browser | 默认 Playwright Console 套件（不需要专项夹具的用例） | `python3 scripts/verify_all.py --tier browser` |

一次性运行全部层：`python3 scripts/verify_all.py`。只列出矩阵而不运行：`--list`。
`smoke` 不包含在默认全量运行中（避免重复执行），用于本地迭代和 CI 的快速回归；
`make verify-static`、`make verify-smoke` 等目标是对应的快捷入口，
`.github/workflows/ci.yml` 在 push/PR 上运行 static + smoke，长层通过 workflow_dispatch 手动开启。

## 判定规则

- 每个套件以**进程退出码**判定：验收脚本内部用断言表达期望，`rc != 0` 即失败。
- `scripts/run_local_acceptance.sh` 把标准层结果逐行写入 `test-results/local-acceptance-run.jsonl`，
  失败套件的完整输出保留在 `test-results/failed-<脚本>.log`。
- `scripts/verify_all.py` 把每一层每个套件写成 `test-results/verify-all.jsonl`，并生成
  `test-results/verify-all-summary.json`（含 git 提交、二进制 SHA-256、失败清单）。
- Kafka 层需要可用的 Docker daemon；Flink 层需要 Java 21 与 Maven（oracle 依赖已固定在
  `compatibility/flink-2.0-runner`）；Console 层需要 `npx playwright install chromium`。
- 检查在 Linux 本地进行，不包含跨机器、HA、对象存储或生产环境验证。

## 当前结果

2026-11-05 用一次 `python3 scripts/verify_all.py` 完整运行（约 2.5 小时）：

| 层 | 套件数 | 结果 |
| --- | --- | --- |
| static | 5（fmt、clippy、Rust 测试、架构、Console 构建） | 5/5 passed |
| standard | 72 个本地验收套件 | 72/72 passed |
| kafka | 26 组真实 Docker Broker 矩阵 | 26/26 passed |
| flink | 18 个固定 Flink 2.0.0 差分套件 | 18/18 passed |
| browser | 1 个默认 Playwright 套件 | 1/1 passed |

合计 51 条套件记录、0 失败；Rust 侧 448 个 `#[test]`（447 通过，1 个显式忽略）。
权威证据：`test-results/verify-all.jsonl`、`test-results/verify-all-summary.json`
（`passed: 51, failed: 0`）、`test-results/local-acceptance-run.jsonl`（72/72）。
运行提交 `63a3d7e`，`target/debug/lume` SHA-256 为
`9796c7e04a3cd3fb395571ba0ac192515d3822652b6d449f3f1ce1c2e56bb1da`。
交付标签：`v0.1.0-verified`。

## 本轮验证修复的产品缺陷

- **Keyed 恢复期保留清理会删除在途快照状态**：`keyed_disposal::sweep` 只按已发布决定判断孤儿
  产物，但恢复流程可能在同一个恢复步骤里先请求 Stop/Savepoint 的第一轮（participant 正在写
  `cut-<新 epoch>` 状态），随后才执行恢复清理。于是清理把尚未被决定引用的新 epoch 状态文件
  当成孤儿删除，Stop 在发布前校验时以 `Io: No such file or directory` 失败。
  修复：清理只回收 `epoch <= 已确认切面` 的产物，更新的 epoch 视为在途状态保留；新增
  `sweep_keeps_in_flight_recovery_artifacts_of_newer_epochs` 单测。该缺陷由
  `durable_keyed_acceptance.py` 的“P5 restored job 再 Stop”场景稳定复现，修复后该场景通过。
- **Keyed 保留清理会删除空输出根与 staging 目录**：同一个 sweep 会删除 lineage 内的空目录，
  但 keyed 布局的输出根 `change-output` 与私有 staging 目录在零输入 / 两轮之间是合法为空的。
  零输入 latest-offset 作业在 Stop 校验时因输出根已不存在而失败
  （`keyed decision output validate: No such file or directory`）。修复：sweep 只在
  `keyed-worker-tasks` 命名空间内清理空目录；新增
  `sweep_preserves_empty_output_and_staging_directories` 单测。该缺陷由
  `keyed_kafka_acceptance.py` 的“latest-start 零输入 Stop/恢复”场景稳定复现，修复后 5/5 场景通过。
- 作为诊断辅助（非语义修改），keyed 决定校验的状态/运行时/输出错误现在带有具体 artifact 路径，
  便于定位真实缺失文件。

## 本轮验证修复的验收脚本问题

这些脚本在交接时已经与当前规划器不一致，修复只改验收脚本/驱动，不改生产语义：

- `run_local_acceptance.sh` 曾用 stdout 是否包含 `"status": "passed"` 判定，导致 43 个 rc=0
  的成功套件被误标失败；现改为退出码判定，并补上 `durable_keyed_acceptance.py`、
  `keyed_disposal_acceptance.py`，移除不存在的 `change_stages_acceptance.py`。
- `keyed_disposal_acceptance.py` 曾把释放回执当成决定清单、从控制回执顶层读取
  `location`、并且在墓碑落盘后立刻断言视图已经收敛；现跳过 `keyed-sql-release-*`、
  读取嵌套 `snapshot.location`、等待视图收敛，并在释放第二个 Savepoint 前等待更新的决定。
- `cte_acceptance.py` 曾假设 `UNION DISTINCT` 在并行度 4 下仍是 v15 串行拓扑；该布局现在会被
  规划为 v17 分区并行 DISTINCT。套件改为固定验证 v15 串行契约（并行度 1），v17 行为由
  `parallel_distinct` 专项覆盖。
- `global_change_stages_acceptance.py` / `mixed_stages_acceptance.py` 的组件用例数断言
  从 9/5 更新为当前 11/8。
- Kafka 的 CTE / UNION 专项（`kafka_acceptance.py` 的 `LUME_KAFKA_CTE`/`LUME_KAFKA_UNION`）
  此前以 parallelism 4 运行，但 harness 只记录 v15 部署；当前规划器会把 `UNION DISTINCT`
  改写成 v17 分区并行 DISTINCT，导致部署记录为空。两个专项改为固定 parallelism 1 的
  v15 串行契约，v17 路径仍由 `LUME_KAFKA_PARALLEL_DISTINCT` 专项覆盖。
- `keyed_disposal_acceptance.py` 对应的最新一轮证据（`test-results/keyed-disposal-summary.json`）
  在交接时缺失；本轮重新生成并通过（4 个阶段、6 进程 fleet）。
