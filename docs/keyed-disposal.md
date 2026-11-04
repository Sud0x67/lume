# 分区 SQL 决定的周期保留与手动释放

[Worker32 分区状态 SQL](keyed-worker.md) 与其 [持久作业管理](durable-keyed.md)、[Kafka 分区切面](keyed-kafka.md) 此前的全局决定全部保留在 `keyed-change-task` 目录,没有周期回收,也没有手动释放。本轮补齐该布局的维护能力:周期决定按保留窗口退役、手动 Savepoint/Stop 决定可显式释放,退役以严格墓碑登记,恢复链把"维护产生的间隙"与"损坏"区分开。

SQL 方言、Worker/数据协议与全局决定/释放凭据格式保持不变;本能力不新增任何执行协议版本,只增加维护事实文件。完整 P0–P7 仍未完成。

## 保留与释放范围

| 对象 | 周期保留(`collect`) | 手动释放(`dispose`) |
| --- | --- | --- |
| 最新决定 | 永不退役 | 拒绝(409) |
| 周期 Checkpoint | 保留最新 N 个(默认 3,沿用全局 `--checkpoint-retain`) | 拒绝(400) |
| Savepoint/Stop | 保留,等待显式释放 | 允许,需有更新决定存在 |
| Final | 保留 | 拒绝(400) |
| 状态产物 `state-*` | 无人引用即回收 | 仅回收被释放决定独占的文件 |
| 根变更日志/输出 | 保留 | 保留 |
| 源文件选择 | 保留 | 保留 |

退役顺序为先写墓碑并 fsync,再删除 manifest 与释放回执,最后清扫无引用状态文件;任意时点崩溃都不会让决定链看起来像损坏。手动释放沿用既有意图/回执协议:先持久化不可变意图(含候选文件清单与校验和),目录 fsync 后才执行删除,完成后写入幂等回执;同一 key 重放返回原回执,key 换目标返回冲突。

## 墓碑与恢复链

`Lineage::acquire` 现在接受维护间隙:每个缺失 epoch 必须有 `keyed-retired-{epoch:020}.json` 墓碑(version1、`sql_keyed_change_stages_retired`、kind ∈ checkpoint/savepoint/stop、原 manifest 摘要)。间隙可以出现在链条任意位置,包括最早保留决定之前。没有墓碑的缺失 epoch 仍然是硬错误;墓碑存在而 manifest 复现(崩溃于两步之间)时以 manifest 为准,维护稍后重试。身份、输出前缀、单调进度与 `final` 终止校验全部保持。

`latest_sql` 发现、显式 Restore(必须指名最新 epoch)、持久作业日志的 last_point 与本能力正交:回收只发生在已确认的更新决定之后。

维护事实文件(`keyed-retired-*`、`keyed-disposal-*`、`keyed-maintenance.lock`)刻意不使用 `keyed-sql-` 决定前缀:历史二进制的决定扫描会忽略它们,但历史 `follows` 仍会拒绝间隙链,不会把退役目录当成完整历史。

## 并发与锁

- 运行中的 Coordinator 在取得 keyed writer 租约后注册 `CheckpointMaintenance` 句柄;手动释放在独立的 `keyed-maintenance.lock` 下执行,绝不占用 writer 租约,也不会与在途全局轮次互斥。
- 周期回收与手动释放共用该维护锁;两者都只删除"没有任何保留决定引用"的文件。
- 离线路径(`lume checkpoint dispose` 不带 endpoint,或作业终态后的原生 API 回退)先取得 `keyed-sql-writer.lock`,证明上一个写入者已退出;维护清扫只回收无引用文件,不需要各角色租约。

`state-*.jsonl` 清扫按规范文件名与内容摘要匹配,仅限 lineage 目录内的 Worker 命名空间;链接、未知文件名、根变更日志与源输入一律不动。清扫后删除因此变空的 `cut-*` 目录。

## 本地验收

可复现入口:

```bash
cargo test --locked --workspace
cargo clippy --locked --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/keyed_disposal_acceptance.py
```

Rust 专项覆盖:墓碑校验/篡改拒绝、非法文件名不进入决定扫描、清扫只回收无引用恢复文件、维护间隙下的 `Lineage::acquire` 与继续提交、无墓碑缺失 manifest 的硬错误、维护句柄在 writer 租约持有期间的释放/拒绝(最新、周期 kind、key 冲突、重放)、`disposed` 视图过滤,以及终态校验。

进程验收脚本 `scripts/keyed_disposal_acceptance.py` 使用真实四 Worker 与持久 Coordinator:周期退役与墓碑、运行视图只含在盘决定、维护统计、存活 writer 下的手动释放回执/重放/冲突/拒绝、Coordinator 强杀后同 Job 跨间隙恢复、停止后的离线 CLI 释放,以及终态物理输出核对。证据写入 `test-results/keyed-disposal-summary.json`。

## 边界

- 回收的物理空间是逻辑 unlink 统计,不是文件系统块的承诺。
- 维护锁与 writer 租约是本地 OS 锁,不是 HA 共识 fencing。
- 整链退役、无归属 pending 清理、维护日志长期归档与空间配额仍未实现;Final 决定不可释放。
- 快照长期回收之外的完整目标(跨机器状态/HA、Kafka 并行 Split、时间/窗口、外部变更 Sink 与完整 SQL)继续推进。
