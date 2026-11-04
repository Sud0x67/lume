# 在线状态后端与磁盘快照

Lume 的单机聚合可选择内存或磁盘状态。磁盘后端在线存取分组、累加器、DISTINCT 成员和窗口定时器，状态总量可以超过内存预算；快照按页导出，不将全部状态重新加载到内存。批排序通过独立的 [外部排序适配](batch-sort.md) 溢写。当前不包含分布式状态、增量快照、异步状态、远程存储、Join Spill 或全进程内存硬限制。

## 配置与运行

```sql
SET 'lume.state.backend' = 'disk';
SET 'lume.memory.limit' = '4194304';
SET 'lume.state.cache.bytes' = '262144';
-- 可选：工作文件目录。默认位于恢复链的 working-state 目录。
-- SET 'lume.state.local-dir' = '/tmp/lume-state';
```

这些是 Lume 原生设置，不冒充 Flink RocksDB/ForSt 配置。默认 backend 为 memory，默认磁盘缓存为 256 KiB。缓存至少 64 KiB，且必须落在 Task 内存预算的一半以内。工作目录支持本地路径或绝对 file URI，不支持远程 URI。

```bash
lume start --local --web-address 127.0.0.1:8081
lume sql --endpoint http://127.0.0.1:8081 --file examples/disk-state-batch.sql
lume sql --endpoint http://127.0.0.1:8081 --file examples/disk-state-stream.sql
```

Console 的作业详情显示后端、状态内存估算、逻辑状态大小和工作文件大小；恢复点显示包含外部状态和待提交数据的总大小。可以通过界面保存并停止，再从最新恢复点继续；CLI 和 API 使用同一恢复协议。

## 访问边界与数据布局

应用层定义 KeyValueState 端口，提供 get、put、remove、有界分页、批完成和统计，不依赖 redb、Arrow 或序列化框架。引擎适配器负责状态编码、存储、快照和导入。内存后端保留原生聚合对象，避免为每行执行序列化。

本地 Task 驱动组装算子、状态与 Sink，并调用快照协调器。共享文件持久化和输入帧位于下层；状态与算子接收目录或端口，不反向依赖协调器。架构脚本同时校验 Cargo 依赖及引擎内部模块依赖无环。

磁盘适配器使用固定 redb 3.1.3，与工作区 Rust 1.89 基线一致。缓存通过 Builder::set_cache_size 配置；工作文件是可丢弃的本地 B+ 树，不作为永久恢复格式。[redb 3.1.3](https://docs.rs/redb/3.1.3/redb/)、[缓存配置接口](https://docs.rs/redb/3.1.3/redb/struct.Builder.html#method.set_cache_size)。

| 命名空间 | 存储内容 | 访问方式 |
| --- | --- | --- |
| g | 一个分组的代表行、累加器、上次输出与窗口结束时间 | 按完整分组键读取和更新 |
| d | 分组、累加器编号、一个 DISTINCT 值的成员标记 | 独立点查，不在一个 Group 中累积大集合 |
| t | 排序后的关闭时间与分组键 | 顺序读取到期项，支持负时间戳 |

当前只有一个本地聚合算子，不将该命名空间声明为分布式 Operator UID/Key Group 格式。编码版本为 1，未来布局变化需要显式迁移。

每批输入完成后提交工作事务；Checkpoint 前处理完前序状态和窗口关闭操作，再固定切面。批最终输出、过期窗口和 DISTINCT 删除均分页处理，删除前面的键不会使后续分页跳过记录。内存后端的 DISTINCT 大小使用增量计数，不因统计内存而反复遍历整个集合。

## 一致性快照与恢复

1. 完成当前工作批，固定 Source、算子和事件时间切面。
2. 按有界页写出可移植状态文件，计算记录数、逻辑大小和 SHA-256。
3. fsync 状态文件并原子发布不可变名称，之后才发布主快照。
4. 主快照保存状态文件句柄、原生后端配置、Source 位置、结果视图和 Sink 提交决定。
5. 文件或 Kafka Sink 沿用持久决定完成提交，成功后通知应用服务。

恢复先协调已决定的 Sink 提交，再从完整状态文件建立新的工作数据库，最后恢复 Source 执行。工作文件即使包含更新的数据、被中断写入或已损坏，也不会被当作恢复点复用。

导入校验版本、大小、校验和、键顺序、条目大小、分组 Schema、DISTINCT 成员数量和窗口索引关系。校验失败不会继续读取 Source。状态复制、校验、导入和大集合删除支持取消；发布决定前取消不会生成可恢复的主快照。决定持久化后的外部提交仍按原决定协调。

主快照 payload v4 增加独立的 state_backend 与 disk_state 字段。磁盘状态放在外部文件，内联 groups 为空；内存后端仍使用原有 Group 编码。v1–v3 通过冻结格式显式迁移，保留 Decimal 的 i128 精度和旧 File/Kafka 提交句柄，不把新字段当作旧协议的隐含扩展。

## 资源统计与限制

- 分页最多 256 条，并受 Task 内存预算的四分之一限制；单条状态最多为预算的八分之一且不超过 1 MiB，超限明确失败。大 DISTINCT 集合通过独立键扩展；超大的单个代表行或累加器仍可能超限。
- state_bytes 是聚合状态工作内存估算；磁盘模式包含配置缓存和两个条目缓冲的预算估算。它不是进程 RSS。state_logical_bytes 是逻辑状态量，state_disk_bytes 是工作数据库文件大小，包含分配与空闲空间，不等于有效数据量。
- Task 内存配置尚未形成覆盖所有线程、SDK、Arrow、Parquet writer、结果视图和 Checkpoint 编解码的统一硬限制。本次大状态验收证明状态不必整体驻留内存，不证明整个进程 RSS 小于 4 MiB。
- 当前是完整外部快照。周期恢复点、无引用状态/日志及默认目录中的孤立工作缓存已有回收，见 [恢复点生命周期](checkpoint-lifecycle.md)。手动点释放、共享自定义工作目录的清理、增量快照与空间配额仍需推进。
- 内存状态与磁盘状态之间的保存点迁移、修改 SQL 后的状态映射、扩缩容、跨机器恢复与远程状态后端尚未开放。

## 本地验收

```bash
cargo test --workspace
python3 scripts/disk_state_acceptance.py
python3 scripts/browser_acceptance.py
```

Rust 验收包含 4 万分组、单键 10 万项 DISTINCT、AVG/SUM/MIN/MAX、HOP、窗口恢复、负时间戳、分页删除、快照固定性、取消和预算负例。真实进程脚本在 4 MiB 配置下强制结束一个状态超过预算的流作业，损坏工作缓存与外部快照，验证拒绝损坏快照并正确重建工作状态；最终物理 Parquet 输出包含 3 万个唯一窗口行，重放终态不新增文件。

报告为 test-results/disk-state-acceptance.json；Console 截图为 console-disk-state.png。测试创建并清理自己的进程与临时目录，截图路径不作为长期恢复入口。
