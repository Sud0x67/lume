# 本地恢复点生命周期与回收

当前实现适用于本地、完整 Worker 和 v3 Source/Compute 的单 writer 恢复链。SQL 兼容范围保持不变；以下部署选项、HTTP 字段和状态名称均为 Lume 原生接口。

## 保留策略

```bash
lume start --local --web-address 127.0.0.1:8081 --checkpoint-retain 3
```

默认保留最近 3 个周期 Checkpoint，可配置 1 至 1000 个。Savepoint、保存并停止产生的 Stop，以及最终提交持续保留。部署策略不写入冻结的 SQL 配置或快照；恢复使用当前服务的策略。离线 CLI 使用默认值 3。

自动回收不删除手动保存点，也不删除已经发布的文件输出、输入文件、Kafka 输出数据或 Kafka 提交标记。可以显式释放非最新 Savepoint/Stop，见 [手动保存点释放](savepoint-disposal.md)。最新决定、Final、输入与已发布输出继续受保护；字节配额、整链退役、跨作业清理与远端对象存储回收尚未实现。

保留一个历史点不表示当前支持从该点向原输出分叉。当前仍只有恢复链最新决定可以继续；Native API 的 restorable 标记和 Console 按此限制恢复入口。同一进程中的旧作业视图会随着新决定和回收同步更新。

## 回收协议

1. 持有恢复链的 OS 写锁，先固定状态、准备 Sink、持久化新决定。
2. 完成外部提交及确认。决定发布或提交仍不确定时，不开始回收。
3. 校验该目录中所有受管理的 manifest 和手动维护意图，逐份解码，确认最新 ID 与已确认提交一致。
4. 删除超出策略的周期 manifest，并 fsync 恢复目录。
5. 重新读取保留 manifest 的引用，保留共享外部状态文件和 Kafka 日志，也保护 manifest 中登记的输入与输出文件。
6. 只删除恢复链根目录内、符合引擎保留命名格式、没有剩余引用的普通状态归档或 Kafka 日志文件，再 fsync。

删除 manifest 后退出，最多留下孤立文件；下一次成功提交会重试清理。状态文件删除前，manifest 的删除必须已持久化。目录扫描不跟随符号链接，不向恢复链之外删除文件，不按“看起来较旧”的时间戳猜测所有权。

损坏的受管理 manifest、ID 不匹配、目录/文件访问失败会阻止后续回收。维护错误单独报告，不把已经完成的提交改写为失败；下一次提交后重试。已经删除的 manifest 会立即从运行视图移除，即使随后回收部分文件失败。

恢复链目录属于引擎协议空间，不能把任意其他作业的恢复材料放进其保留命名空间。复制单个 manifest 不构成独立备份：外部状态、日志、身份文件及 Source 保留条件同样必要。跨目录分叉与完整备份导入仍未开放。

## 孤立工作缓存

取得恢复链写锁后，在打开本次状态实例之前，清理该链默认 working-state 目录内的 attempt-<128-bit-id>.redb 普通文件。SIGKILL 遗留的工作数据库不作为恢复材料。未知文件、符号链接及重定向目录保留；自定义 lume.state.local-dir 可能由多个作业共享，因此不自动清理其中的旧实例。

快照导出和 Kafka 日志的不可变孤立文件由引用回收处理。具备恢复上下文的新文件 Sink 已有专属暂存归属与启动孤立 pending 清理，见 [文件 Sink 暂存](file-sink-staging.md)。旧版无归属 pending、其他维护 scratch、无恢复链的临时缓存、整条终态恢复链及 Kafka 标记索引的回收尚需补齐。

## 快照尝试与故障

| Native phase | 含义 | 恢复操作 |
| --- | --- | --- |
| preparing | 正在固定状态、导出或准备 Sink | 等待或取消作业 |
| commit_decided | manifest 已发布，正在完成外部提交 | 等待确认 |
| completed | 外部提交及确认完成 | 作业停止后可从最新点恢复 |
| failed | 发布决定之前准备失败 | 没有新的可恢复决定；查看错误 |
| recovery_required | 发布决定已尝试，或者之后提交/确认失败 | 决定可能已持久化，先校验路径并协调原决定 |

recovery_required 不能解释为可以撤销外部输出。原决定可能已经成功提交；恢复按 File/Kafka 协议幂等完成，再恢复 Source 与算子状态。若决定文件没有成功写出，恢复校验会明确失败。快照准备或提交失败会终止当前任务；可选的应用层 I/O [自动重启](automatic-restart.md) 从磁盘最新决定恢复。尚未实现不退出任务的周期失败容忍。

Job 详情返回 snapshot_attempts，包含 id、kind、phase、started_at、finished_at、location 与结构化 error。保留最近 100 次尝试，运行中 finished_at 为 null。GET /api/v1/jobs/{id}/checkpoints 同时返回 items、attempts、retain_periodic 和 cleanup。

手动释放使用独立、不可变的完成回执，不叠加到下面的累计维护指标。Job 详情会根据已持久化释放意图和 manifest 缺失状态过滤历史点。

checkpoint_cleanup 返回本次作业累计 unlinked_files、unlinked_bytes 与最近维护错误。计数按十进制字符串编码；字节数是被解除链接文件的逻辑大小，不代表磁盘实际归还的块数。尝试、指标和运行视图仍在进程内，重启后不自动重建历史；可恢复状态以持久 manifest 为准。

控制操作另有独立的 Operation 和幂等请求；它们不通过猜测新增快照或作业状态来认定完成，见 [原生控制 Operation](control-operations.md)。

Console 在恢复点页面展示进行中/失败记录、耗时、错误、待协调决定路径、保留策略和回收错误。原提交决定不确定时提供恢复入口，恢复仍执行后端校验。

## 验收

```bash
cargo test --workspace
python3 scripts/retention_acceptance.py
python3 scripts/disk_state_acceptance.py
python3 scripts/kafka_acceptance.py
python3 scripts/browser_acceptance.py
```

覆盖固定数量、手动点与共享引用保护、损坏 manifest 的保守处理、孤立缓存与链接保护、旧作业视图、准备失败和两处提交确认故障。真实进程验收经过 Stop、继续、SIGKILL、新进程恢复与终态重放后，物理输出包含 120 个唯一事件。Kafka 验收同时检查旧日志已回收且三处强制终止后的提交没有重复。

报告位于 test-results/retention-acceptance.json；截图为 console-snapshot-failure.png 和 console-checkpoint-cleanup.png。浏览器验收脚本使用隔离的 trace 目录，可并行运行。
