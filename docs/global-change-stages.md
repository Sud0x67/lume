# 多 Stage 全局 SQL 决定组件

后续公开部署见 [独立 Worker 关系变更 Stage](worker-stages.md)；本文的原组件验收范围和历史构建证据保持原记录。
状态：本文保留原组件范围的本地验收；该验收当时未开放独立 Compute 进程部署。Worker27 的多 Source→单 Compute SQL 路径保持原语义。Lume 仅兼容固定 Flink 2.0 SQL，管理和部署协议为原生协议。

## 全局切面的身份

此前的 `ChangeStagesSnapshot/version1` 只有各程序的关系状态，不能恢复真实 SQL 作业。本轮新增独立 `sql_change_stages/version1` 决定和 `sql_change_stages_manifest/version1` 校验封装，路径为 `change-stages-{epoch:020}.json`。它不是旧 `sql_change_task/version2` 的扩展，也不是 CPF；旧读取器拒绝新文件。

`Spec` 冻结原 SQL、Plan9、执行/状态配置、Job ID 与规范输出根目录。由规范编译器重新生成 Stage 归属，不接受参与者提供的替代拓扑。当前子集采用单并行度与追加文件/datagen/VALUES Source、SELECT/print/blackhole 结果；改变外部 Sink 需要另行定义变更提交契约。

每轮保存全局 epoch、用途、关联操作、Coordinator 身份和有序参与者。原始 Source 的 Task ID 等于端口 ID，Compute 的 Task ID 等于 Source 数量加 Stage ID；Worker 实例和 Attempt 不能重名或为空。轮次摘要同时绑定完整 Spec 与这些身份。恢复后新 Attempt 在新轮次中登记，不能复用旧回执冒充新参与者。

## 独立准备与统一校验

`Collector` 接收 `SourcePrepared` 和 `StagePrepared`。Source 报告真实文件选择、原始位点、交付数和 EOF；Compute 报告自己的程序 version2 状态。仅根 Compute 附带输出准备描述。完全相同的回执可重试，冲突、旧轮次、错误角色或旧 Attempt 不覆盖已收集结果。

缺少任何参与者时不能发布决定。准备齐备后，校验会：

1. 验证 Source 拓扑、固定共享输入选择、原始位点与接收程序账本一致。
2. 验证每份不可变状态的规范路径、目录归属、长度和 SHA，再实际恢复全部程序，审核状态内部不变量。
3. 核对每条 Stage 边的输出/输入数量、EOF、RowOp 余额和按顺序累积的精确变更摘要。
4. 核对根程序的输出摘要与根日志，Final 要求所有程序和真实 Source 均已结束。

首轮必须是零输入、零输出的 Checkpoint。后续决定连续编号，保留同一查询/配置和已发布文件前缀，Source 位点、EOF 与 Compute 计数不能倒退。相同计数下的精确传输历史不能改变。恢复只允许最新决定。

## 根日志与提交边界

`StageOutput` 使用已有的所有者 staging 和文件 Sink 写入 lossless RowOp JSON，保留日志格式 version1。旧 `change_task::ChangeRecord` 通过重导出保持原 Rust 入口和文件编码。

根输出按有界记录逐条审核：重算每个文件 SHA，再从记录重建完整顺序摘要，与根程序状态比较。仅重算文件 SHA 无法把重排、丢失或篡改的变更变成有效全局切面。审核中的单条记录受预算限制；输出路径与 pending 路径必须归属约定根和 staging。

`Lineage` 持有独立 OS 写锁及持久身份。所有准备校验成功后，先持久化唯一全局决定，再进行下列步骤：

```text
checkpoint_decided 回执
 → 幂等发布根输出
 → checkpoint_committed 回执
 → checkpoint_reported 回执
 → 返回 CommittedRound 释放令牌
```

任何回执拒绝都不返回释放令牌。新轮次必须等待上一决定协调成功。发布尝试发生 I/O 错误时，将当前租约标记为不确定，必须退休后从磁盘重新发现；不能直接继续输入。每次新租约都重新校验并协调最新决定，已发布文件使用相同摘要幂等确认，避免 ACK 丢失导致重复输出。

这是本地共享持久存储上的协议。OS 锁不提供跨机器共识 fencing；历史扫描与根日志审核尚未压缩，较长历史会增加恢复成本。

## 本地验收

```sh
cargo test --workspace --locked
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo fmt --all -- --check
python3 scripts/check_architecture.py
python3 scripts/global_change_stages_acceptance.py
python3 scripts/global_change_stages_flink.py
python3 scripts/global_change_stages_regressions.py
python3 scripts/global_change_stages_summary.py
```

结果为388项Rust通过。新专项有九个测试入口，其中一个为仅由父进程显式调用的强杀子入口。进程场景对内存/磁盘后端各执行五次 SIGKILL：输入消费后、决定发布前、决定落盘后、外部提交后及最终上报时。父进程持有并核验确切的活跃 Child handle/PID，再终止自己的子进程；从原目录重新打开程序、真实文件 Source 和根输出，直到最终完成。

独立 Python 审核保留的26个全局决定和156份不可变状态，重算轮次/Spec 摘要、Source 与边界精确历史、文件身份和物化结果。固定 Flink2.0.0 对三个输入前缀分别运行流批参考，52个决定/模式检查验证结果、类型和可空性。专项还拒绝回执冲突、缺失参与者、部分Final、混合状态、错误Source位点、状态损坏、作用域逃逸及输出重排后重算SHA。

五组当前构建回归覆盖原Worker27、真实历史Worker25非终态恢复、原生任务强杀、实际版本1任务读取和原关系图对照。汇总为 `test-results/global-change-stages-summary.json`；证据保留在 `test-results/global-change-stages-*`。本轮没有修改 UI 或启动新预览。

## Worker 接入继续推进

后续已完成[混合输入 Compute 执行器](mixed-stage-compute.md)及持久释放凭据的组件验收；其全局准备、原始21/RowOp28对齐和真实TCP恢复仍未作为公开Worker布局开放。本文388项/九入口与旧报告属于前一固定构建，新构建证据独立记录。

本轮 harness 在同一进程推进三个独立程序并导出各自准备状态，边界实际经过 RowOp Arrow 编解码。真实 SIGKILL 覆盖该执行/协调进程；这些测试不能证明独立 Compute 进程之间的网络部署已完成。

接下来需要新增明确的 Worker 准入能力和全局恢复描述，将原始协议21与RowOp协议28驱动组合到各Stage。初始化需从Source向根验证并保持Ready，根输出打开、全局决定及全部回执成功后才释放；恢复同样保持新输入。原始批的固定结束位点与RowOp片段的变更序号分别使用对应输入门控，Boundary关闭无末尾输出的过程。

还需把实际参与者准备RPC、全局Barrier、读前Stop排队、任务退休/重启、持久部署与控制日志接入同一个决定，并通过公开SQL/Restore、真实多进程故障和Console验收后开放。当前不将该组件格式作为公开Savepoint，也不把组件验收计为完整P0–P7完成。
