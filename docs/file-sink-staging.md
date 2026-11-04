# 文件 Sink 暂存归属与崩溃清理

具备恢复链上下文的文件 Sink 使用本链专属暂存目录。它覆盖 JSON、CSV、Parquet，本地、完整 Worker 和 v3 流水 writer，以及相应的持久作业模式。已发布文件仍是输出根目录中的 `part-*.<format>`；读取输出目录的文件 Source 会跳过隐藏暂存目录。

这项能力补齐进程强杀后、尚未进入持久提交决定的文件回收。已有提交决定仍优先按原 FileSink 协议协调，不能把待完成提交误当成孤立文件。

## 持久归属

恢复链目录新增不可变 `file-sink-staging.json`，使用版本 1 的维护信封、严格字段与 SHA-256。其 payload 固定本链规范绝对路径、输出根规范绝对路径和随机 128 位 ID；每链仅一份，不随 Checkpoint 数量增加。

```text
checkpoints/job-.../
  writer.lock
  file-sink-staging.json
  checkpoint-00000000000000000001.json

output/
  .lume-staging-<128-bit-id>/
    .pending-<pid>-<nanoseconds>
  part-<pid>-<nanoseconds>.json
```

先发布归属记录并同步恢复链目录，再创建专属暂存目录并同步输出根，之后才创建待写文件。读取一份可能在 link 后被中断的旧记录时，也先补目录同步。记录绑定本链，不能复制另一作业的记录来取得清理权。暂存目录尚不存在时，下一次打开沿用原 ID 重建，不发明新归属。

不同恢复链可共用输出根，各自写入自己的暂存目录。清理不遍历其他链的目录，也不根据 PID 是否存活、文件时间或全局 `.pending-*` 模式推断所有权。此目录属于引擎保留空间，不用于放置外来恢复材料。

## 提交与恢复顺序

1. 写完待提交文件，关闭格式 writer，fsync 文件及其暂存父目录，确保决定中引用的目录项可恢复。
2. 发布 Checkpoint/Savepoint/Stop/Final 的提交决定并同步恢复目录。
3. 以 no-overwrite hard link 将准备文件发布到输出根，校验内容摘要，fsync 输出根。
4. 删除暂存链接并 fsync 暂存目录，然后报告外部提交完成。

重试发现输出已存在时，先核对原摘要，再同步输出父目录，最后才能删除暂存链接。原发布者可能刚完成 link 就退出，因此“路径存在”本身不足以跳过这一步。输出与暂存位于同一输出文件系统，Checkpoint 元数据可以位于另一文件系统；不支持对象存储或不提供所需本地持久化语义的文件系统。

`PreparedFile` 仍只保存 pending、published 和 sha256。执行计划、Checkpoint payload、控制 Operation、SQL 日志和 Worker 执行协议不增加版本。旧版程序仍能协调新格式中的绝对文件路径；旧 writer 新产生的无归属临时文件不自动获得本清理能力。

## 启动清理

只有取得恢复链 OS 写锁的 writer 能执行。清理与手动保存点释放共用链内维护互斥锁，并且只在本 Attempt 第一个文件 Sink epoch 打开之前运行：

1. 恢复先协调原决定的 Sink 提交。
2. 非终态任务初始化输入，固定当前 Source 文件清单；当前输入、关系输入切面和保留 manifest 中的 Source/输出都参与保护。终态恢复直接使用持久切面，无需重新打开原 Source。
3. 验证归属、输出根、暂存目录和所有受管理 manifest/维护意图。损坏、重定向、歧义或访问失败会阻止清理。
4. 保留尚未发布的决定所引用的 pending。对于已发布的冗余暂存链接，只有发布文件是普通文件且摘要符合决定，才允许将它视作可清理候选；任何其他 Source/输出引用仍可保护它。
5. 同步恢复链目录和经校验的输出父目录，再删除本链专属目录中、名称符合精确格式且无引用的普通待提交文件，最后同步暂存目录。

未知名称、目录、符号链接保留。Source 通过符号链接指向暂存文件时，其真实目标也受保护。输出根或暂存目录被重定向时拒绝维护。已经删除但目录同步尚未完成时退出，最多遗留冗余暂存链接；重试不会删除仍需完成的提交。

旧 v2 流水输入在开始时尚无固定 Source 清单，因此不执行此启动清理；其原有执行能力保持不变。无法初始化的非终态 Source 也不会绕过输入保护强行清理。没有恢复上下文的直接执行、旧版输出根中的无归属临时文件、归属元数据发布前遗留的维护 scratch 文件、整链退役、空间配额与远端存储 GC 仍需后续处理。

清理结果通过原有 `checkpoint_cleanup` 上报逻辑文件数、逻辑字节数及维护错误，Console 沿用真实维护视图。维护失败不改写已经成功的外部提交；归属损坏或目标根改变也不会被默默忽略后继续向错误位置写入。

## 架构与验收

`file_staging` 是归属存储适配器，`sink` 只使用它选择暂存位置；`file_cleanup` 协调持久决定与引用保护，调用方持有恢复链 lease。三者位于执行/存储外层，未把文件系统类型引入领域或应用端口，也未让 Sink 反向依赖 Checkpoint，模块依赖检查仍无环。

```bash
cargo test --locked --workspace
python3 scripts/file_staging_acceptance.py
python3 scripts/recovery_acceptance.py
python3 scripts/retention_acceptance.py
python3 scripts/pipeline_acceptance.py
python3 scripts/barrier_acceptance.py
LUME_DISPOSAL_FAULTS=1 python3 scripts/disposal_acceptance.py
```

专项包含五种运行布局 × 三种格式的 Stop/恢复与精确物理结果、真实旧版终态读取、共享输出根中的活跃兄弟 writer，以及完整 Worker/流水图在决定前、决定 link 后、输出 link 后、暂存 unlink 后的真实 SIGKILL。恢复时额外拦截暂存删除，直接检查输出目录已经 fsync，再继续完成到 120 条唯一结果。Rust 另外覆盖未决决定引用、冗余链接、输入/输出与别名保护、损坏记录、跨链归属复制、目录重定向和缺失目录重建。

可重建报告为 `test-results/file-staging-acceptance.json` 与 `file-staging-summary.json`。这项验收不代替全部 Flink SQL 对照、完整资源生命周期或 P0–P7 验收。
