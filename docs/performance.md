# 本地性能基线

本文件记录 `docs/implementation-plan.md` 第 7 节要求的本地性能基线方法与当前机器上的
一组可复现数字。**这些数字是基线，不是 SLO**：它们包含当前机器、本地磁盘、构建 profile
和系统负载，只用于同机器、同构建、同参数的前后对比。

## 测量方法

驱动脚本：[scripts/perf_baseline.py](../scripts/perf_baseline.py)。它只通过公开 CLI 与
原生 API 驱动已构建的二进制，不修改引擎状态文件，也不依赖测试专用开关。

| 场景 | 输入与计划 | 指标 |
| --- | --- | --- |
| batch | 20 万行有界 datagen，`GROUP BY id % 64` 聚合 + `ORDER BY`，Sink 为 `blackhole` | 子进程墙钟时间、`/proc/<pid>/status` 的峰值 RSS |
| streaming | 无界 datagen（200,000 rows/s 目标）→ 投影 → `blackhole`，先预热再取 5 秒窗口 | 原生 API `metrics.input_rows` 的增量 rows/s |
| control | 空载本地服务，100 次新建连接的 `GET /api/v1/jobs` | p50 / p95 / max 毫秒 |

运行：

```bash
cargo build --release --locked --workspace --bins
python3 scripts/perf_baseline.py --binary target/release/lume
# 或
make bench
```

结果写入 `test-results/perf-baseline.json`（含机器、构建 SHA-256、git 提交和参数），
本次快照同时提交为 [docs/evidence/2026-11-06-perf-baseline.json](evidence/2026-11-06-perf-baseline.json)。
可用 `--rows`、`--stream-seconds` 调整规模；比较时必须保持参数一致。

## 2026-11-06 基线

环境：12th Gen Intel Core i7-12700F（20 逻辑核）、31,907 MiB 内存、Linux 6.12；
`target/release/lume`，SHA-256 `75f12b01…61b44`，引擎提交 `5d8ff69`；机器空载。

| 场景 | 参数 | 结果 |
| --- | --- | --- |
| batch | 200,000 行、单任务、无 Spill | **0.171 s**，约 **1,167,191 rows/s**，峰值 RSS **12.7 MiB** |
| streaming | 5 s 采样窗口、目标 200,000 rows/s | 718,848 行增量，约 **143,745 rows/s** 持续吞吐 |
| control（空载） | 100 次新建连接 GET `/api/v1/jobs` | p50 **0.105 ms**，p95 **0.156 ms**，max 6.885 ms |

## 解读与边界

- batch 数字对应“小数据量、无外存、单并行度”的形状；它验证执行链路与 debug/release
  差异量级，不代表大状态、Spill、Shuffle 或分布式批的吞吐。
- streaming 低于 datagen 目标速率（200k → 约 144k rows/s），差距来自 Source 生成、
  逐批 Arrow 转换、Compute 调度和 blackhole 写入；后续优化应以该基线做相对对比。
- control 数字是**新建 TCP 连接**的端到端 Python 客户端耗时；keep-alive 连接的实际
  handler 时间更低（同环境 curl 约 0.2–0.9 ms）。
- 尚未覆盖：事件端到端延迟分位数、Watermark 延迟、背压、状态体积、Checkpoint/Restore
  耗时、Spill/Shuffle、多 Worker 扩展性、UI 查询负载。这些在实施计划第 7 节中列出，
  是后续扩展 `perf_baseline.py` 的方向，不能由本表推断。
- debug 构建未测量；不要跨 profile 比较。
