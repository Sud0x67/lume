# 本地完整验证

本文件描述交付前的本地完整验证矩阵、运行方式、判定规则与当前结果。验证脚本都在仓库内，
证据写入被忽略的 `test-results/`，因此仓库本身保持轻量，任何机器都可以重新生成证据。

## 分层矩阵

| 层 | 内容 | 命令 |
| --- | --- | --- |
| static | `cargo fmt --all --check`、`cargo clippy --workspace --all-targets -- -D warnings`、`cargo test --workspace`、`scripts/check_architecture.py`、Console `npm run build` | `python3 scripts/verify_all.py --tier static` |
| standard | 73 个非 Kafka、非 Flink 的本地验收套件（单机、恢复、状态、批/流、分布式进程、Kafka 组件外的全部公开链路） | `python3 scripts/verify_all.py --tier standard` |
| kafka | 真实隔离 Docker Kafka Broker 上的 26 组矩阵（流/批、流水、持久协调、Hash/并行、连接器、窗口、JOIN/UNION/CTE、Keyed raw33） | `python3 scripts/verify_all.py --tier kafka` |
| flink | 固定 Flink 2.0.0 Java oracle 的 18 个差分套件 | `python3 scripts/verify_all.py --tier flink` |
| browser | 默认 Playwright Console 套件（不需要专项夹具的用例） | `python3 scripts/verify_all.py --tier browser` |

一次性运行全部层：`python3 scripts/verify_all.py`。只列出矩阵而不运行：`--list`。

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

（见交付提交中的 `test-results/verify-all-summary.json`；本节在完整运行后由交付提交更新。）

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
- `keyed_disposal_acceptance.py` 对应的最新一轮证据（`test-results/keyed-disposal-summary.json`）
  在交接时缺失；本轮重新生成并通过（4 个阶段、6 进程 fleet）。
