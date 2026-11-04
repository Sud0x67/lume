# 批 ORDER BY 与外部排序

批物理计划的 ORDER BY 已使用有界缓冲、排序段和四路归并，可以处理大于排序缓冲的数据。该算子运行于本地、完整计划 Worker 或 Source/Compute 图中的单个 Compute，也用于新增的 [阻塞批 Stage](batch-stages.md)。排序段与可重用的封存 Shuffle 分区采用独立格式和生命周期。

## 执行

SQL 沿用 Flink 方言，不新增排序语法：

```sql
SET 'execution.runtime-mode' = 'batch';
SET 'lume.memory.limit' = '4194304';

CREATE TABLE events (id BIGINT, k BIGINT, amount DECIMAL(38, 2)) WITH (
  'connector' = 'filesystem', 'path' = '/absolute/input.csv',
  'format' = 'csv', 'csv.ignore-first-line' = 'true'
);
CREATE TABLE sorted_events (id BIGINT, k BIGINT, amount DECIMAL(38, 2)) WITH (
  'connector' = 'filesystem', 'path' = '/absolute/output', 'format' = 'json'
);
INSERT INTO sorted_events
SELECT * FROM events ORDER BY k ASC NULLS FIRST, amount DESC, id;
```

Source 先固定文件清单，批算子消费全部输入；投影后的行和已求值的排序键进入算子缓冲。ORDER BY 表达式按推导类型转换，不把 Decimal 转为浮点数比较。相同键保留输入序号作为内部稳定次序，但 SQL 使用者仍需显式增加唯一键才能要求跨不同输入枚举次序的确定排序。

缓冲满时按键排序并写出有序段。每层累积四段即合并，限制活跃段的元数据；最终最多四个 Reader 共同归并。归并每个 Reader 只保留一个头记录，不将全部文件重新读回内存。LIMIT 在全局有序结果上截取，仍扫描全部输入，不将前 N 条输入误当作前 N 个排序结果。

## 预算与格式

- 排序缓冲估算上限为 Task 配置的四分之一。估算包含行、排序键、字符串容量和容器开销；显示实际达到的估算峰值。
- 单条行加键的估算上限为 Task 配置的三十二分之一且不超过 1 MiB。编码帧上限为配置的十六分之一且不超过 2 MiB；超限明确失败。
- 每次归并最多四个 Reader，文件缓冲各 4 KiB；最多 64 层，每层不足四段，限制元数据数量。最终多轮归并仍保持固定 Reader 数。
- 结果预览最多 10000 行，并受 Task 配置的八分之一估算预算限制。配置 Sink 时还限制为 128 KiB，截断预览并继续写完整结果，避免宽行结果在成功写入后超出远程报告帧；无 Sink 时超过预览预算明确报错。
- 这些是算子缓冲与记录的预算，不是进程 RSS 硬上限。Source/Arrow、连接器、预览、框架、归并瞬时对象和存储缓存仍需纳入未来统一预算。

临时文件使用独立 LUMESRT1 格式：版本 Magic、行数、逐记录长度和 SHA-256。二进制值编码保存 i128 Decimal、Float 原始位、UTF-8 和负时间戳，不经过 JSON 数值舍入。读前检查文件大小、头、帧长度，解码前检查列数与字符串预算，解码后检查 Schema 和条目预算；行数、尾部或校验不符即失败。

临时格式不复用或修改已冻结的 Checkpoint/WirePlan。排序段只在当前 Attempt 中有效，不能作为已封存的 Shuffle 分区或恢复点。

## 清理与提交

默认段目录是恢复链下的 working-sort/attempt-<随机标识>。正常完成、取消和错误均清理当前算子的目录。Coordinator 启动时扫描默认恢复根，为每条链非阻塞取得 writer.lock 后清理遗留目录；活跃写入者、重定向目录、符号链接、未知文件和命名不符的目录保留。

自定义 lume.state.local-dir 下的 working-sort 是共享自定义根，正常退出清理自己的 Attempt；启动扫描不跨链清理该根。没有恢复根的直接执行使用系统临时目录，崩溃遗留的全局临时目录尚无跨进程回收。

旧快照恢复也会按现行预算裁剪 Sink 预览，不改变计算状态、输入切面或已发布文件。

排序完成后沿用文件/Kafka Sink 的 prepare → 持久化 Final 决定 → 幂等发布协议。普通布局在没有 Final 决定时重新提交批 SQL；阻塞批布局可在存活 Coordinator 内从封存分区重新部署 Compute，分区损坏则从固定原输入重新生产。有 Final 决定时先协调原输出，终态重放无需重新读取 Source 或排序段。在途排序状态不参与恢复。

## SQL 对照

默认 NULL 顺序已修正为 ASC 在前、DESC 在后，与固定 Flink 2.0.0 的 [NullCollation.LOW 定义](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-table/flink-table-planner/src/main/scala/org/apache/flink/table/planner/calcite/FlinkPlannerImpl.scala#L359) 一致。显式 NULLS FIRST/LAST 独立于升降序。

真实 Flink 对照使用 12 个批案例，按有序数组比较而非多重集：11 项结果和归一化逻辑类型匹配，1 项常量 CAST/VALUES 的 signed-zero 表示差异被明确验证。该案例中 Flink 返回正零，Lume 保留负零；不通过忽略符号或修改公共归一化函数宣称位级等价。通用常量折叠、完整类型/nullable 与 SQL 覆盖仍需推进。

有界流的 ORDER BY 继续使用已有内存缓冲与 v4 sort_buffer 快照，不将批临时段混进流 Checkpoint；超过预算仍失败。更新聚合的全局排序、无界全局排序、外部 Join 与分布式全局归并仍未实现。批 SELECT DISTINCT 已复用分段归并并在输出时去重，具体语义、预算与恢复见 [批外存去重](batch-distinct.md)。

## 指标与验收

应用端口 SortProgress 报告阶段、输入/输出、缓冲预算/峰值、累计写出段字节/数量、归并次数和活动段字节。merge_passes 当前表示归并操作次数，不是对整个输入扫描的轮数。排序完成与 Job 外部提交完成分别呈现。

Worker 通过新增的原生 v4 resources 查询提供最新诊断，不修改 v1/v2/v3 的执行/控制字段。请求检查 Worker 实例和 Coordinator 所有者；查询不 ACK 事件、准入命令或续租。Coordinator 缓存观察结果，Console 的“运行指标”展示它。旧 Worker 或终态恢复未重建诊断时不填充虚假零值；统计不是持久历史。

```bash
cargo test --workspace --locked
python3 scripts/check_architecture.py
python3 scripts/sort_acceptance.py
python3 scripts/flink_sort_acceptance.py
```

原生验收使用 30000 条、约 18 MB 的 Unicode/NULL/宽 Decimal CSV，在 4 MiB 配置下验证三种执行布局的真实 Spill、归并、物理文件顺序、LIMIT、预览截断和 UI。还验证排序段/最终归并前、持久决定后、外部发布后的真实 SIGKILL，Source 缺失时的终态重放、损坏/缺失段失败，以及 Coordinator 死亡后持续诊断读取不会保活旧 Task。

报告为 test-results/sort-acceptance.json 和 flink-sort-acceptance.json，截图为 console-external-sort.png。测试恢复路径随临时目录清理。P4 的 Shuffle、Stage 调度、Join、批失败重算和统一进程预算尚未完成。
