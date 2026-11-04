# 手动保存点释放

当前支持显式释放恢复链中**非最新**的 Savepoint 和 Stop。适用于本地执行、完整 Worker 和 v3 Source/Compute 流水布局，包括对应的 `--durable-jobs` 模式。SQL 兼容范围不变，接口、回执和 Worker v18 均为 Lume 原生协议。

最新决定仍受保护；周期 Checkpoint 由保留策略管理，Final 不接受此操作。只支持从最新决定继续运行，因此释放历史点不代表新增了从任意历史点分叉的能力。批 Stage 的中间产物和整条终态恢复链不在本功能范围。

## 使用

```bash
# 先从作业恢复点列表取得一个非最新的手动点路径。
lume checkpoint dispose --from /absolute/lineage/checkpoint-00000000000000000001.json \
  --endpoint http://127.0.0.1:8081 --request-key release-old-savepoint-1

# 恢复链没有活跃 writer 时，也可显式离线维护。
lume checkpoint dispose --from /absolute/lineage/checkpoint-00000000000000000001.json \
  --request-key release-old-savepoint-1
```

CLI 在发送之前输出请求 key；未指定时生成一个。请求超时或响应丢失后，沿用原路径与原 key 重试，不能换 key 推断前次是否成功。离线与远程返回相同的完成回执结构。

原生 HTTP：

```http
POST /api/v1/checkpoints/dispose
Content-Type: application/json
Idempotency-Key: release-old-savepoint-1

{"location":"/absolute/lineage/checkpoint-00000000000000000001.json"}
```

应用层通过有界后台执行端口完成工作；HTTP 异步等待，持久化完成后返回 200：

```json
{
  "state": "disposed",
  "key": "release-old-savepoint-1",
  "location": "/absolute/lineage/checkpoint-00000000000000000001.json",
  "checkpoint_id": "1",
  "completed_at": 1793460000000,
  "reclaimed_files": "2",
  "reclaimed_bytes": "12942",
  "retained_files": []
}
```

这里的数量是原意图中已确认不存在的文件及逻辑字节大小。同 key 返回原回执，不累计重试次数，也不表示本次请求才删除这些文件或磁盘已归还同等块数。`retained_files` 是仍被其他决定或受保护输入/输出引用的候选文件名；后续自动回收不改写这个历史事实。

缺少 key、非法路径或非手动点会被拒绝；最新点、key 绑定另一目标或没有 writer 所有权时返回冲突。每个应用服务最多同时准入 32 项释放请求。每链最多保存 4096 个意图，每份维护文件最多 2 MiB；到达上限明确拒绝新 key，不自动丢失旧回执。长期归档与维护日志回收尚未实现。

## Clean Architecture 边界与运行中维护

`lume-application` 定义 `CheckpointMaintenance`、结果类型、准入和用例。引擎实现本地存储与引用校验，集群适配器实现 v18 RPC，HTTP 和 CLI 只负责请求与结果转换。核心执行计划、Checkpoint 格式、原有控制 Operation 与 SQL 日志不因维护增加版本。

运行时通过 observer 注册恢复链维护句柄。句柄持有 writer 的弱引用，不延长作业生命周期或永久占用文件锁。释放操作与状态导出、Sink prepare、决定发布、外部提交、ACK 和保留回收共用链内维护互斥锁，避免新决定尚未发布时误删其共享文件。应用不持有 Job 注册表锁等待磁盘或 RPC。

活跃远程 writer 使用独立的 `/rpc/v18/info` 能力和 task 维护请求。Worker 验证版本、实例、Coordinator 所有者和租约，维护请求不续租。已启动的恢复任务在第一个新 Checkpoint 前即可登记句柄；v3 只有 Compute writer 发布该能力，Source 和批私有内核不冒充根 writer。

无活跃句柄时，新的或尚未完成的释放必须取得恢复链已有 `writer.lock` 的 OS 排他锁。旧 Worker 没有 v18 能力时，需先停止原 writer，再离线维护。API 仅允许配置的数据目录及已登记恢复链；离线 CLI 使用用户显式给出的路径。默认非持久模式重启后，外部导入链的授权记录可能丢失，需重新登记或使用离线 CLI。

完成回执是不可变的过去事实。校验原意图、回执和请求身份后，即使原 Job 历史消失、其他 writer 已经运行，也可以返回原回执；这不授权新的删除。可选临时文件清理仍需当前维护锁或离线写锁。

## 持久化顺序

1. 校验链中全部受管理 manifest、校验和与 ID，确认目标是非最新的 Savepoint/Stop。
2. 固定目标 manifest 摘要、最多两个自有状态/日志候选及受保护 Source/输出名。
3. 发布不可变 `savepoint-disposal-<key-sha256>.intent.json` 并 fsync 目录，才允许解除 manifest 链接。重试读取旧意图也先补目录同步。
4. 再次确认存在更新的持久决定、目标摘要未变；删除目标 manifest，fsync 目录。
5. 重新扫描剩余 manifest 和全部维护意图的受保护引用。只删除本链根目录中、命名/大小/摘要均匹配且没有引用的普通状态归档或 Kafka 日志，再 fsync。
6. 发布不可变 `.complete.json` 并 fsync。回执绑定原意图摘要、路径、key 和计数；相同请求只返回原结果。

维护文件使用独立版本和 SHA-256 信封。损坏或歧义文件阻止新的删除；自动保留也在删除任何周期 manifest 前校验维护意图。已经确认完成的回执不因后来无关 manifest 损坏而失效。跨阶段退出后，原 key 可以继续；manifest 删除已持久化后才能删共享数据。

不会删除 Source、已经发布的文件输出、Kafka 消息、提交标记或身份文件；关系输入切面和准备中的文件 Sink 句柄也参与保护。符号链接、外部路径、未知文件保留。该协议面向引擎拥有的目录和合作式 writer，共享本地文件系统与 OS 锁不构成跨机器 HA fencing 或恶意文件系统隔离。

完成后只尝试清理**同 key**、符合精确维护命名格式且未受保护的 `.pending-*` 普通文件。其他 key、未知临时文件和链接保留；文件 Sink 的专属暂存清理由另一生命周期协议负责，见 [文件 Sink 暂存](file-sink-staging.md)；旧版无归属 pending、整链退役、字节配额及对象存储 GC 仍未实现。

## Console

恢复点表以独立的 `is_latest` 判断保护；非最新 Savepoint/Stop 提供“释放保存点”。缺少该字段的旧服务不会开放按钮。请求前将路径与 key 写入 sessionStorage，响应丢失后保留票据，刷新后由用户核对原请求。待核对票据独立于 Job 页面：默认模式重启后即使作业列表为空，仍可核对原完成回执。

成功后移除对应恢复点并显示原回执；作业详情刷新失败不覆盖已确认的完成事实。主动放弃本地票据只移除浏览器记录，不撤销服务端已发生的维护。

## 本地验收

```bash
cargo test --locked --workspace
LUME_DISPOSAL_FAULTS=1 python3 scripts/disposal_acceptance.py
python3 scripts/disposal_browser.py
LUME_KAFKA_DISPOSAL=1 python3 scripts/kafka_acceptance.py
```

原生 15 组覆盖五种本地/远程/持久布局、活跃 writer、共享引用、CLI、旧 Worker、丢响应及无 Job 历史回执核对。其中五组通过 LD_PRELOAD 在真实系统调用边界强杀拥有的 Worker：意图链接后、manifest 删除前、删除后的目录同步、完成发布前、完成链接后，再以原 key 重试并恢复到 120 条唯一物理事件。

Kafka 新增三组覆盖完整 Worker、流水图与丢响应；清理旧提交日志后，恢复输出仍为 40 条唯一 read_committed 记录。Console 三组实际浏览器测试覆盖运行中释放、持久模式重启及默认模式无历史核对。专项报告见 `test-results/disposal-acceptance.json`、`kafka-disposal-acceptance.json` 和 `disposal-summary.json`。完整 P0–P7 目标与全部 Flink SQL 兼容仍未完成。
