# 有界关系输入与批 Join

状态：已完成本文限定范围的本地验收。SQL 以 Flink 2.0.0 为对照，管理接口使用 Lume 原生 API。本文不代表 P0–P7 或完整 Flink SQL 已完成。

## 运行

在项目根目录执行：

```bash
cargo build --workspace
./target/debug/lume sql --file examples/join-batch.sql

# Console 中执行相同 SQL；此命令使用本地布局。
./target/debug/lume start --local --web-address 127.0.0.1:8111 --data-dir .lume/relational-local
```

示例返回 Alice 的两笔订单、没有客户记录的订单，以及没有订单的 Carol，共四行。`execution.runtime-mode=batch` 可执行。内部 Auto 模式遇到有界输入选择批模式；SQL 入口当前要求显式 batch，SQL automatic 仍明确拒绝。当前 Join 不支持 Streaming。

## 实现边界

支持 INNER、LEFT、RIGHT、FULL、CROSS、逗号 Cross Join、ON 条件、重复键、NULL、剩余条件和非等值连接。支持限定列、限定通配符、派生查询、派生表聚合/DISTINCT/ORDER BY/LIMIT，以及多层本地 Join。重复限定名、未知限定列、歧义列和非法 ON 在规划阶段拒绝。有界批 [USING/NATURAL](using-join.md) 已开放，合并键、限定列与子句命名空间按固定版本验收。

限定 ORDER BY 必须绑定到正确的输入侧，并可映射到已经投影的输出。当前不支持用未投影输入列排序。带点号的关系输出列名暂不支持；完整结构化标识符和完整表达式可空性推导仍需推进。

本地与独立 Worker 完整单任务布局均已开放。后者使用显式 v11 部署与版本化恢复 Descriptor，详见 [独立 Worker 关系执行](worker-relational.md)。阻塞批 Stage 已接入 [树形跨 Worker 关系批 DAG](relational-dag.md)，包括独立 Input/Kernel/Join/Finalize 和同 Job 恢复。Source/Compute 流水与 --durable-jobs 全计划日志仍在准入前拒绝。[分区并行 Hash Join](parallel-join.md) 已在 v13 批布局开放；显式 [Broadcast Join](broadcast-join.md) 也已开放，包含非等值与外连接全局匹配；有界批 [UNION](union.md) 已开放；流式多输入对齐尚未实现。

## 计划与依赖

核心 `RelInput` 表示有类型的输入树：

- Kernel 持有查询核、限定名与有序列选择，支持零列但保留行数。
- Join 持有左右输入、连接类型和已绑定谓词，并推导外连接两侧的 NULL 扩展。
- 校验限制深度、宽度、节点数、投影位置、限定名和输入 Schema。

应用层负责名称/类型绑定、按需求裁剪、端口可空性及执行图。未使用的计算列不会在 Source 上额外求值；DISTINCT、排序和 LIMIT 等查询语义不会因零列裁剪而丢失。新关系端口为 VALUES、直接列、COUNT 和部分表达式推导可空性；完整函数推导仍未完成。

执行适配器通过 `materialize::Kernel` 与 `BatchOutput` 复用已有核。私有子查询写不可变临时表，不向用户发布 Change 或写外部 Sink；只有最外层拥有输出和最终提交决定。共享端口抽出后，Join、已有分区 Compute 和运行时组装之间没有模块依赖环，架构脚本覆盖这些模块。

这是一种支持本地有界关系计算的输入树，尚不是任意分布式 SQL DAG 的最终实现。

## 物理执行

所有叶 Source 在计算开始前分别固定文件清单/内容身份或 Kafka 批边界。各 Source 的边界不等于跨系统事务快照。文件读取完成后再次校验内容；新增文件不进入已固定的输入集合。

左右查询先分别物化到私有磁盘表。可提取且逻辑类型一致的等值键使用 Hash Join，剩余 ON 条件仍逐对求值。不同数值类型使用完整比较语义的块嵌套循环，避免 Hash 键编码改变比较结果。

Hash 构建估算不超过任务预算的一半，超出时用固定 FNV 路由生成 32 个磁盘分区。每个分区独立构建，严重倾斜分区回退为有界块嵌套循环。右/全外连接使用磁盘匹配位图，保留重复行和未匹配行。当前最小预算为 2 MiB，临时表单行限制 128 KiB；这些是算子预算，不是全进程 RSS 硬限制。

默认工作目录位于恢复链的 `working-relations`。正常完成、失败和取消释放临时目录；持有恢复链写锁时，清理带有效引擎名称、已释放活动锁且内容可识别的孤立目录，保留活跃目录、符号链接与外来条目。无持久上下文时使用系统临时目录，进程崩溃后的全局临时目录回收尚未实现。

## 计划和恢复格式

原 WirePlan v1、Checkpoint v1–v5 保持其原有边界。v1 编码器对关系输入返回错误，不能把 Join 伪装成 Singleton 或第一张表。

新计划使用显式 WirePlan v2：版本、旧查询核和完整关系输入分别存储。查询核的 Singleton 是无独立 Source 的核标记；解码必须结合有类型的输入树，并校验批模式和端口 Schema。

Checkpoint v6 仅用于关系输入的有界批 Final 决定。它保存完整版本化计划、各叶 Source 的路径身份和实际位置、原始输入总数、派生关系行数、最终结果预览及 Sink prepare 句柄。派生关系位置与原始 Source 位置分别记录，不能相互替代。读取校验叶拓扑、顺序、位置、Connector 状态、汇总和版本；旧 payload 即使附加 `relation_cut:null` 也拒绝。

Final 恢复先协调旧 Sink 决定，再直接返回持久结果，不打开 Source 或临时 Join 表。故障测试在决定持久化后注入错误，删除两侧输入和所有临时表后恢复两次，文件输出保持一份，宽 Decimal 不丢精度。未完成 Join 需要重新提交；中间 Stage 恢复尚未实现。

## Console 和验收

Console 使用实际输入边绘制双输入/多层关系图；作业详情显示各 Join 的算法、阶段、左右行数、输出行数、分区、Spill 与估算构建峰值。Final 恢复只显示 Finalize，不伪造重新执行的 Join 指标。恢复点的输入计数显示原始 Source 总数，Kafka 分区身份附带叶路径。

```bash
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/join_acceptance.py
python3 scripts/flink_join_acceptance.py
python3 scripts/browser_acceptance.py
```

新增 15 项 Rust 测试、4 项原生真实进程检查和 1 项浏览器用例。16 组批查询使用实际 Flink 2.0.0 比较结果多重集、逻辑类型、可空性与指定排序，覆盖四类外/内连接、重复与 NULL、剩余条件、非等值、零列、分组/DISTINCT/LIMIT 派生表、多层关系及宽 Decimal。参考程序只用于测试，不参与 Lume 规划或执行。

证据为 `test-results/relational-batch-tests.log`、`native-join-acceptance.json`、`flink-join-acceptance.json` 与 `console-join.png`。旧 HTTP、真实进程恢复、Forward 批布局和常规浏览器已回归；此前的 18 项专项浏览器由各自脚本运行，不能计为本轮全部重跑。
