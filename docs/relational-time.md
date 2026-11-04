# 关系输入的事件时间、流式 WITH 与窗口

状态：实现及本地验收。适用于下述子集，完整 P0–P7 仍未完成。SQL 以固定 Flink 2.0.0 为对照；REST 继续使用 Lume Native API。

## 流批运行

```bash
./target/debug/lume sql --file examples/relational-window-stream.sql
./target/debug/lume sql --file examples/relational-window-batch.sql

# 已启动且支持 Worker22 的持久流水与完整 Worker 预览。
./target/debug/lume explain --endpoint http://127.0.0.1:8091 --file examples/relational-window-stream.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8091 --file examples/relational-window-stream.sql
./target/debug/lume sql --endpoint http://127.0.0.1:8111 --file examples/relational-window-batch.sql
```

两份脚本仅修改执行模式。两个确定性 Lume datagen Source 各 20 行，事件时间从 2025-01-01 00:00:00 每行递增一秒；每个 Source 得到两个 10 秒窗口，分别 COUNT=10/SUM=55 与 COUNT=10/SUM=155，共四个窗口结果。该数据分布是 Lume 测试 Source 的行为，不是 Flink datagen 的随机分布兼容承诺。

流式窗口支持本地、完整 Worker、多个 Source/一个 Compute 的网络图，以及对应完整任务/流水的可选持久作业管理。批关系窗口支持本地与完整 Worker，包含共享批 CTE；后续已增加独立 Worker23/profile7 的 [分布式批 Stage](batch-relational-time.md)，其图、日志与故障证据单独登记。

## 时间属性与 SQL 语义

时间属性不等同于 TIMESTAMP 值。核心的 `SourcePlan/PhysicalPlan/RelInput::rowtime_columns` 按列位置推导事件时间属性，名称绑定和别名在应用层完成，不把 Arrow、HTTP 或解析器 AST 放进核心。

- Source 的 WATERMARK 声明建立时间属性。
- 直接投影、过滤、别名和 CTE 列名列表保留属性；裁剪/列重排同步重写位置。
- 显式 CAST，即使目标仍是 TIMESTAMP(3)，以及 COALESCE 等计算，产生普通时间戳。不能靠字段名称或相同物理类型恢复为时间属性。
- 固定 Flink 2.0.0 的 UNION 时间属性取决于首输入的结果类型：首支保留属性、另一支是普通时间戳时，本轮对照中窗口被接受；交换输入顺序则被拒绝。这是实际 2.0.0 验证结果，不能用“任意一支”或“所有支”的未经验证规则替代。
- 流式关系窗口的 DESCRIPTOR 必须指向上述属性；批窗口可使用普通时间戳。当前执行精度为毫秒 TIMESTAMP(0..3)，不包含 LTZ/时区。

官方[时间属性说明](https://nightlies.apache.org/flink/flink-docs-release-2.0/docs/dev/table/concepts/time_attributes/)描述直接转发和计算物化的区别；该维护文档显示 v2.0.1，本项目的具体接受/拒绝与结果仍以锁定 2.0.0 的实际参考程序为准。

窗口根节点支持 TUMBLE、HOP、CUMULATE 的既有毫秒、日时间隔与偏移规格，复用已有分配、聚合、迟到和 Sink 逻辑。Source 计算列在源端执行，私有分支投影/过滤、Union、窗口及根状态由唯一 Compute 持有。

流式 WITH 使用已有词法作用域解析器，保留声明顺序、遮蔽、列名校验和复杂度限制。当前无状态 CTE 引用展开为独立输入与映射；重复逻辑表复用最初的源选择，之后独立消费与保存位点。这不表示已实现流式共享生产者、状态分支或任意非确定性函数复用。批 WITH 继续使用原有共享 DAG 与单次扫描。

## 水位与一致切面

合并水位为活跃输入水位的最小值，EOF 输入退出约束。一个 Source 推进到 14 秒、另一个仍在 9 秒时，窗口只能按 9 秒关闭。没有水位的活跃分支会阻止推进；不通过轮询超时推测空闲。

源 Watermark 生成独立于输出时间戳是否被私有投影物化，因此流分支裁剪仍保留源 Watermark 所需列及计算依赖。网络接收端以完整原始批为边界累计观察到的最大事件时间；Kafka 帧声明的水位不能超过已观察时间减延迟。错误绑定、序号、摘要、批边界和 Barrier 的原有校验继续生效。

CPF10 同时保存逐叶原始位点、映射行数、最大事件时间/水位/EOF、根水位和窗口状态。恢复先协调原提交，再打开活跃 Source，恢复后的水位不因快 Source 领先而越过慢 Source。写入决定前校验根水位受 Source 向量约束；读取时还校验指标水位与恢复水位一致，摘要正确也不能绕过这些约束。

累计窗口的迟到判定逐端点执行：水位已到 14 秒时，时间 13 秒的事件仍可进入 16/18/20 秒端点，14 秒端点被丢弃。保存并停止保留尚未关闭的窗口；不隐式 Drain。

## 格式与兼容边界

- Plan7 显式保存窗口规格和原始关系输入，树与共享批注册表分别编码，虚拟 window_start/end/time 字段校验为不可空 TIMESTAMP(3)。旧 Plan6 继续只接收无窗口的流式关系根。
- Worker22 负责 Plan7 准入和恢复描述。网络数据与全局 Barrier 继续使用冻结的 v21；完整任务沿用已有相关控制协议。未声明 Worker22 能力的节点在输入和任务准入前被拒绝。
- 流窗口使用 CPF10，批窗口使用只含 Final 的 CPF11。旧程序明确拒绝；将 Plan7/CPF10 降标签为 Plan6/CPF9 也被拒绝。
- 批共享 CTE 的输入注册表复用既有 v4 编解码的内部校验，旧 Plan4 的字段、字节解释与根约束保持不变。
- 持久 Whole/流水继续使用已有作业日志 v2/v3；新能力由内嵌 Plan7/CPF10 明确隔离，不新增不受版本保护的作业字段。终态 Stop/Cancel 协调使用无图 task_id 的单个 Compute，不部署 Source。

Console 仍使用“多 Source 一致切面”，展示实际 Source/Compute PID、逐边 Exchange、Window 与根聚合；恢复前后的窗口结果、水位和保存点由真实 API 提供。

## 本地验收

```bash
cargo test --workspace
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
python3 scripts/check_architecture.py
python3 scripts/flink_relational_time_acceptance.py
# 已生成且摘要完整匹配时，可用 LUME_REL_TIME_REUSE_REFERENCE=1 复用参考结果。
python3 scripts/relational_time_acceptance.py
LUME_KAFKA_REL_TIME=1 python3 scripts/kafka_acceptance.py
python3 scripts/relational_time_browser.py
```

固定 Flink 的 17 个案例覆盖直接/别名/列名列表、相同及不同精度 CAST、COALESCE、左右 UNION 顺序、无水位分支、重复 CTE、三种窗口和原始 TVF。五种布局共 119 项接受/拒绝、结果多重集、列名、类型与 nullable 对照。真实进程另验证三种窗口的内存/磁盘状态、五布局 Stop/恢复、七类正确摘要的畸形切面、批共享/非共享 CPF11 在删除输入后终态重放、Coordinator 未上报决定强杀和 Stop/Cancel 仅提交协调。

Kafka 验证两个 Source/四个分区的最小水位、恢复后的部分迟到、停机期间追加消息和 read_committed 精确 63 行事务输出，另拒绝有合法绑定、序号和数据摘要的未来源水位帧。参考、原生、Kafka、浏览器与回归记录和当前二进制摘要见 `test-results/rel-time-summary.json`。

流式外连接、状态私有分支、窗口链的 window_time 血缘、共享流生产者、多 Compute、配置化输入空闲策略、HA 与完整 SQL 等仍需继续实现；本项不关闭完整 P0–P7。

后续 [增量流式 INNER/CROSS JOIN](stream-join.md) 已通过独立 Plan8/Worker24/CPF12 复用原 v21 传输，状态与恢复证据单独登记。
