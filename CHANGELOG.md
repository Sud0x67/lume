# Changelog

本文件记录交付级别的变更。日期为本地工作区时间（Asia/Shanghai）。

## [v0.1.0-verified] — 2026-11-05

首个完成本地完整验证的交付标记。

### 已交付

- 6 crate 的 Rust 工作区（core / application / sql / engine / cluster / cli）：Flink 2.0 SQL 子集的
  解析、绑定、流批物理计划、本地执行、独立 Coordinator/Worker、批 Stage、Keyed 状态与恢复。
- 单机与多进程恢复链路：Checkpoint、Savepoint、Stop/Restore、自动重启、持久作业/控制/SQL 会话、
  文件 Sink 暂存与保留/释放、真实 Kafka Source/Sink（exactly-once 事务提交）。
- 关系与批能力：JOIN（本地/分区 Hash/Broadcast）、UNION、CTE（含共享生产者）、DISTINCT、外部排序、
  计算列、窗口（TUMBLE/HOP/CUMULATE）、流式无状态 UNION 与增量流式 Join。
- 原生 Lume Console（React 19 + Vite）、原生 HTTP API、CLI 与物理 EXPLAIN。
- 分层本地验证驱动 `scripts/verify_all.py`、[docs/verification.md](docs/verification.md) 与
  [docs/evidence/2026-11-05-verification](docs/evidence/2026-11-05-verification/) 证据快照。

### 验证

- 一次完整运行：51/51 条套件记录通过、0 失败。
  - static 5/5：fmt、`clippy -D warnings`、448 个 `#[test]`（447 通过、1 个显式忽略）、架构断言、Console 构建
  - standard 72/72、真实 Kafka 26/26、固定 Flink 2.0.0 差分 18/18、默认浏览器 1/1
- 运行提交 `63a3d7e`，`target/debug/lume` SHA-256 `9796c7e0…bb1da`，标签 `v0.1.0-verified`。

### 修复

- keyed 保留清理在恢复期删除在途 epoch 状态产物，导致 P5 恢复后再 Stop 以 Io/ENOENT 失败。
- keyed 保留清理回收合法的空输出根/私有 staging 目录，导致零输入 latest-offset 作业 Stop 失败。
- 修复一批与当前规划器不一致的历史验收脚本，并把标准套件驱动改为退出码判定。

### 已知边界

- 完整 P0–P7 尚未完成：完整 Flink SQL/函数/类型与 TIMESTAMP_LTZ、HA/共识/Kubernetes、CEP、
  连接器生态、跨机器状态、任意分布式 DAG 与优化器、流式窗口撤回、外部变更 Sink 等仍在路线图上。
- 验证为 Linux 本地验证；不包含跨机器、对象存储、生产负载或 Flink REST 兼容验收。
- 本仓库不承诺 Flink REST API、Java 二进制状态或 JAR 兼容。
