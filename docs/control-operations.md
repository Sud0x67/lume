# 原生控制 Operation 与幂等请求

Lume 的 Savepoint、Checkpoint、保存并停止、取消和恢复使用独立 Operation。HTTP 接收请求、快照提交、恢复就绪和作业终态分别表示不同事实。以下均为 Lume Native API，不兼容 Flink REST。

## 请求与查询

```text
GET  /api/v1/cluster
POST /api/v1/jobs/{job-id}/actions
POST /api/v1/jobs/restore
GET  /api/v1/operations/{operation-id}
GET  /api/v1/operations/{operation-id}/results
```

cluster 返回 instance_id。控制请求可以携带 Idempotency-Key 和 Lume-Instance-Id。第一次接受请求返回 HTTP 202，包含 id/operation_id、kind、state、job_id/job_ids、instance_id、revision 和时间字段。查询 Operation 获得其真实进度、完成结果与结构化错误。

作业操作请求体为 `{"action":"savepoint"}`、`{"action":"checkpoint"}`、`{"action":"stop"}` 或 `{"action":"cancel"}`。恢复请求体为 `{"location":"/absolute/path/checkpoint-....json"}`。revision 是按十进制字符串编码的单调版本，用于拒绝客户端乱序响应；时间是 UTC epoch 毫秒，尚未开始/完成的时间为 null。

示意请求：

```http
POST /api/v1/jobs/job-id/actions
Content-Type: application/json
Idempotency-Key: user-command-1
Lume-Instance-Id: value-from-cluster

{"action":"savepoint"}
```

控制结果的 snapshot 描述当时完成的快照，不表示它永远保留或仍可用于恢复。当前保留与最新决定限制从作业恢复点视图查询，参见 [恢复点生命周期](checkpoint-lifecycle.md)。重复已完成的请求始终返回原 Operation，即使其结果路径后来不可用，也不会重新执行。

## 幂等范围与准入

| 入口 | 幂等范围 | 必须保持不变的内容 |
| --- | --- | --- |
| SQL statements | 会话与 key | SQL 文本 |
| Job actions | 作业与 key | action |
| Restore | 恢复入口与 key | location 文本 |

key 必须为 1 至 200 个可见 ASCII 字符。同范围、同 key、同内容返回原操作的当前状态；改变内容返回 HTTP 409。无 key 的每次请求是独立意图，不能获得重复投递保证。无效请求在准入之前拒绝，不创建控制记录。恢复路径不存在返回 404，文档格式或校验错误返回 400，均不创建作业。

准入在应用服务中原子执行，同一恢复请求的并发副本只创建一个 Job。只读 manifest 校验在准入锁之外执行，创建作业前再次核对 key；重放已接受的恢复请求优先返回原记录，不重新读取原恢复点。已有恢复记录失败后，修复原因并重新执行需要一个新的 key。

每个作业至多存在一个排队或执行中的快照请求。运行时领取请求并不释放这个占用；只有该请求完成或任务终止才释放。其他 key 的快照请求在此期间返回 409。取消可以与快照并存，最终结果按真实执行顺序分别记录。

SQL 与控制 Operation 合计最多 4096 条，控制幂等映射最多 8192 条；达到容量后拒绝新准入，已有 key 的重放与查询继续有效。内部服务关闭取消不依赖这些容量，避免容量用满后无法退出。当前未自动淘汰记录，也不将这些计数限制声称为全进程内存硬限制。

## 完成语义

| 操作 | 成功完成时刻 |
| --- | --- |
| Savepoint / Checkpoint | 对应请求的快照已持久化，外部提交及确认完成；作业可以继续运行 |
| Stop | 对应快照已完成，任务实际进入 Stopped |
| Cancel | 任务实际进入 Cancelled；若请求时已经终态，返回 already_terminal，不宣称再次取消 |
| Restore | 旧提交决定已协调，Source、状态和结果视图已经恢复，尚未消费新的输入；流作业可以继续运行 |

恢复回调是执行端口的 readiness 约定。运行时返回成功却未报告恢复就绪，会将 Restore 标记为失败，不把一般任务返回当作恢复证明。恢复成功后发生的新任务故障或取消，不改变已完成的 Restore 结果。

本地运行与 v3 Worker 使用明确的请求关联标识：只有运行时报告该请求实际开始，才将 snapshot_id 绑定到手动 Operation。即使命令已经投递，在途的同种周期 Checkpoint 也不会使它提前成功。Source/Compute v3 在 Barrier 及对应 Preparing 事件上保留关联标识；只支持 v1 的旧 Worker 保留旧控制模式。自然 EOF 的 Final 提交不冒充手动 Savepoint。Stop 的快照已提交但任务尚未退出时，Operation 仍处于运行中，具体见 [一致切面](aligned-checkpoints.md)。

## Operation 状态与结果

| state | 含义 |
| --- | --- |
| accepted | 已准入，尚未开始执行 |
| running | 正在执行；不是作业全生命周期的同义词 |
| succeeded | 操作目标已达到；outcome 指明 snapshot_created、stopped、cancelled、already_terminal 或 restored |
| failed | 操作失败，error 给出原因 |
| cancelled | 操作随任务取消，未达到原目标 |
| superseded | 作业终态先到达，例如最终提交赢得取消竞态，或 EOF 先于手动快照请求 |
| recovery_required | 原结果无法充分证明或提交仍需协调，保留诊断，不自动重新执行原请求 |

终态不可重新进入 running。准备失败与决定后的失败分开记录；提交决定后出错或 panic 仍保留 attempt/location，不能将其解释为外部输出已撤销。job_state_at_completion 是操作结束时观察到的作业状态，不替代实时作业查询。

SQL Operation 保持脚本/关联作业的结果语义；控制 Operation 独立跟踪控制动作。例如 Cancel 成功的 Operation 是 succeeded，其 Job 是 cancelled；Restore 可以 succeeded，而其 Job 仍是 running。

## 服务实例与浏览器重试

CLI 组装入口每次启动生成新的 128 位随机 instance_id，资源 ID 包含实例身份。非持久 SQL/控制请求携带旧 Lume-Instance-Id 时返回 409。开启 `--durable-jobs` 的控制请求只允许已持久登记的原范围/key/实例/内容完全一致的重放，未知旧 key 仍拒绝。这不是认证凭据，而是跨进程核对意图的保护。

Console 在发送控制请求之前将原 path、body、key 和 instance_id 放入 sessionStorage，最多 64 个待确认票据。控制请求使用 15 秒网络超时；丢失响应时保留票据，重试使用原 key。已知 Operation 持续通过 GET 查询，按 revision 接收新状态。页面刷新不会自动 POST；用户可查询或重试原请求。

检测到服务实例变化时，Console 保留原记录。非持久服务禁用旧请求重放；持久服务允许显式重试原 key 或查询原操作，由服务验证磁盘登记记录。移除浏览器记录不会撤销原操作。控制失败后可以发起新的明确操作；不会把未知结果自动变成另一次恢复。

## CLI

```bash
lume job savepoint <job-id> --endpoint http://127.0.0.1:8081 --wait
lume job stop <job-id> --endpoint http://127.0.0.1:8081 --wait
lume job cancel <job-id> --endpoint http://127.0.0.1:8081 --wait
lume job restore --from /absolute/path/checkpoint.json --endpoint http://127.0.0.1:8081 --wait
lume operation status <operation-id> --endpoint http://127.0.0.1:8081
```

CLI 在请求之前向 stderr 输出 request-key 与 instance-id。需要重试时同时传入 `--request-key <原 key> --instance-id <原实例>`，不要替换为新实例；单独传入 request-key 会被拒绝。默认返回接收凭据；--wait 默认最多等待 30 秒，可用 --timeout-seconds 调整，等待超时不取消服务端操作。失败、取消、被终态取代或需要恢复协调时，--wait 返回非零退出状态。

离线 restore 没有 Operation Registry，仍直接执行本地恢复；幂等请求选项需要 --endpoint。

## 验收与边界

```bash
cargo test --workspace
python3 scripts/control_acceptance.py
python3 scripts/browser_acceptance.py
```

虚拟端口测试覆盖周期/手动快照错序、Stop 提交与退出间隔、EOF 取代、取消竞态、提交后错误/panic、恢复 readiness、并发恢复及容量用满后的关闭。真实服务验证并发重试、原恢复路径消失后的重放、CLI 等待与真实进程重启。浏览器还实际丢弃已执行请求的响应，验证 Savepoint 和刷新页面后的 Restore 均使用原 key，且不会增加第二个效果。

报告为 test-results/control-acceptance.json；截图为 console-control-retry.png 和 console-control-instance.png。

默认记录和幂等映射驻留本进程。开启 `--durable-jobs` 后，控制 Operation 与原 key 可跨 Coordinator 查询及核对，详见 [持久控制](durable-controls.md)。该模式的 SQL 会话、脚本 Operation 与提交 key 也有[持久注册表](sql-journal.md)；完整事件历史、HA fencing、异步编译/校验预算仍属于后续要求。
