# CUMULATE 累计窗口与整数 AVG

状态：限定范围实现与本地验收。基线为 Flink 2.0.0 固定提交 `cc017da9ae12ea58d473d730a84d39440ef928a3`。SQL 是兼容面；管理接口、Worker RPC 与 Console 使用 Lume 自有契约。

## 运行流作业与批作业

从项目根目录执行：

```bash
./target/debug/lume sql --file examples/cumulate.sql
./target/debug/lume sql --file examples/cumulate-batch.sql
./target/debug/lume explain --file examples/cumulate.sql

# 提交至已启动的 Coordinator；也可把同一脚本粘贴到 Console 工作台。
./target/debug/lume sql --endpoint http://127.0.0.1:8081 --file examples/cumulate.sql
```

两份脚本使用同一订单文件，只改变 `execution.runtime-mode`。步长为 15 秒，最大窗口为 1 分钟；用户 1 在窗口结束 12:00:15 的金额为 10.00，在结束 12:00:30、12:00:45、12:01:00 的金额均为 30.00；用户 2 在结束 12:00:45、12:01:00 的金额均为 7.00。最终结果共 6 行，无 ORDER BY 时不保证顺序。有限流在 EOF 关闭剩余窗口；持续 Kafka/datagen 流依靠 Watermark 推进关闭窗口，需要主动 Stop/Cancel 才结束作业。

原始 TVF 可直接查询：

```sql
SELECT order_id, window_start, window_end, window_time
FROM CUMULATE(
  DATA => TABLE orders,
  TIMECOL => DESCRIPTOR(event_time),
  STEP => INTERVAL '15' SECOND,
  SIZE => INTERVAL '1' MINUTE,
  `OFFSET` => INTERVAL '0' SECOND
);
```

同时支持 `TABLE(CUMULATE(...))` 包裹形式和位置参数。命名参数 DATA 必须首先出现，其他参数可换序；重复参数按固定基线的首项生效规则处理。命名 OFFSET 必须引用，因为它是保留字；位置参数的可选 OFFSET 无此限制。

## 流批共用的语义与不同执行策略

领域层用 `WindowKind::Cumulate { step_ms }` 表示累计窗口，不以 HOP 的 slide 字段隐式推断类型。对于 `STEP=2s, SIZE=10s, OFFSET=0`，时间 5 秒被分配到 `[0,6)`、`[0,8)`、`[0,10)`，6 秒则进入 `[0,8)`、`[0,10)`。窗口左闭右开，`window_time = window_end - 1ms`；负时间和负偏移采用向下对齐。

STEP 和 SIZE 必须为正，SIZE 必须是 STEP 的整数倍。每条输入最多分配 10,000 个窗口，超过时返回资源错误；分配器逐个产出窗口，避免一次分配全部扩展行。时间算术使用较宽中间值，超出可表示端点时返回错误。

流模式要求 DESCRIPTOR 引用实际声明 WATERMARK 的时间列，即使输入文件有界也如此。累计聚合按组和各窗口端点维护独立状态；水位到达 `end - 1ms` 时关闭窗口，迟到行只丢弃已关闭的端点，仍可进入同一累计区间尚未关闭的较大窗口。原始 TVF 按行转发分配结果，不因为水位已经越过某个端点而丢弃该行；这与 [固定基线的原始 TVF 算子](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-table/flink-table-runtime/src/main/java/org/apache/flink/table/runtime/operators/window/tvf/operator/AlignedWindowTableFunctionOperator.java) 一致。

批模式接受普通 TIMESTAMP，无需 Watermark；只在输入完成后生成最终聚合结果。流批复用同一个窗口规格、关系计划、表达式和聚合状态实现，选择不同的输出时机与调度。原始 TVF 在批模式同样逐行分配。当前 SQL 流链路遇到 NULL 时间失败，批模式跳过该行；这是固定参考程序对含 Watermark 的实际 SQL 链路观察到的行为，不等同于独立 TVF 算子对 NULL 的处理。

当前支持 TIMESTAMP 精度 0..3，不支持 TIMESTAMP_LTZ、处理时间与亚毫秒时间。后续阶段已补齐窗口和 Watermark 中的 [小数秒与复合日时间隔](intervals.md)，归一化成既有毫秒计划；独立 INTERVAL 值与通用时间算术仍未开放。TABLE 参数当前为已登记的表；流式别名/任意派生关系及多输入图仍受原有规划边界限制。

## 部署、状态与版本

本地、完整 Worker、v3 Source/Compute 流水、相应持久作业模式，以及阻塞批与并行批布局共用该窗口实现。批模式还可在有界派生查询、Join、UNION 和共享 CTE 的叶查询核中使用 CUMULATE。该支持不意味着流式 Join/CTE 或通用多输入 Barrier 已完成。

新查询核使用显式 **Plan v5**，携带 time_index、STEP、SIZE、OFFSET；旧 TUMBLE/HOP 和其他平面计划仍保持原 v1 字节布局。关系 Plan v2/v3/v4 可嵌入新的查询核。Checkpoint payload 仍使用现有 v4/v5/v6/v7/v8，plan 字段自行标明版本，不复用旧窗口字段表示不同含义。SQL、流作业与批图日志的 plan 字段同样保存独立版本计划。

Worker 新增可选 `/rpc/v19/info` 和 v19 准入/描述能力。Coordinator 在规划与任务选择时递归检查累计窗口能力，旧 Worker 在读取输入之前被排除；v3 流水要求两个合格 Worker。v19 承载完整 Plan v5，沿用既有执行控制、Arrow 传输和 v3 Barrier 协议；旧 v2 流水不开放 CUMULATE。

已有内存/磁盘聚合状态、去重集合、窗口定时器、Source 位点和 Sink 提交决定参与 Stop/恢复。真实旧版程序会拒绝新计划与含新计划的日志，不会将它误读成 TUMBLE/HOP。实际旧版生成的 AVG 检查点仍按其冻结语义恢复。共享本地存储、单链 writer 锁和最新决定限制继续成立，详见 [状态后端](state-backends.md)、[一致切面](aligned-checkpoints.md) 与 [持久恢复](coordinator-recovery.md)。

## 整数 AVG 的 SQL 修正

新 SQL 的 `AVG(INT)` 返回 INT，`AVG(BIGINT)` 返回 BIGINT，复现 64 位带符号求和环绕和向零截断；DISTINCT、NULL 与空输入分别验证。规则依据 [固定 Flink AVG 实现](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-table/flink-table-planner/src/main/java/org/apache/flink/table/planner/functions/aggfunctions/AvgAggFunction.java)。例如两个 BIGINT 最大值附近的数 `9223372036854775807`、`9223372036854775805` 的 AVG 为 `-2`。

绑定器将新 SQL 降为现有精确 Decimal SUM、COUNT、取余与 CAST，先复现环绕，再去除余数后除法。重复聚合子表达式共用状态；没有在冻结执行协议中加入语义不同的同名 AVG。历史未降级 AVG 计划仍返回 DOUBLE；实际历史 Worker 可以执行新生成的整数 AVG 计划，而历史 Stop 在升级后恢复仍得到原 DOUBLE 结果。该变化不宣称全部整数运算、类型重载和溢出行为已经与 Flink 一致。

## 可重建验收

```bash
cargo test --locked --workspace
python3 scripts/check_architecture.py
python3 scripts/cumulate_acceptance.py
python3 scripts/flink_cumulate_acceptance.py
for layout in whole pipeline durable durable-pipeline blocking fanout; do
  LUME_CUMULATE_LAYOUT="$layout" LUME_CUMULATE_REUSE_REFERENCE=1 \
    python3 scripts/flink_cumulate_acceptance.py
done
LUME_KAFKA_CUMULATE=1 python3 scripts/kafka_acceptance.py
python3 scripts/cumulate_browser.py
```

固定 Flink 参考程序包含 36 个案例、68 个模式/案例。七种布局合计 404 项检查，其中 392 项直接对照接受/拒绝、类型、nullable 与物化行多重集；12 项命名参数换序加引用 OFFSET 的参考规划器异常，改用已执行的等价位置参数结果核对并单独登记，不算参考执行匹配。参考 SQL、输入、Java 程序、class、依赖 JAR 和结果都有摘要绑定；复用前逐项校验，禁止把过期结果当作当前参考。

原生验收 14 组，包括五种布局的 Stop/恢复、完整 Worker/流水 Compute 强杀、持久 Coordinator 在决定已写但尚未上报时强杀、阻塞/四分区/共享批图 Coordinator 强杀、终态重放、真实历史程序拒绝新计划及历史 AVG 恢复。每个非共享输出逐行验证 360 个物理窗口，重复共享引用验证 720 行，并检查原发布文件未变。

Kafka 专项包含原有 15 项与新增 5 项：完整 Worker、流水、持久流水各验证 120 个精确窗口；部分迟到聚合验证 33 行，原始迟到 TVF 验证 34 行。两分区水位、磁盘状态、原 offset 恢复、不完整末段和重复 Stop/恢复共同验证，最终读取 read_committed 的实际输出，禁止以 Console 预览代替物理结果。

真实浏览器验证工作台物理/逻辑计划、双 Worker PID、Stop/恢复、整数 BIGINT 结果、窄屏与无页面错误。该阶段普通浏览器套件登记 47 项，本地环境运行 12 项，35 项需要专用环境；专项另外运行。当时完整 Rust 工作区为 268 项。该阶段报告、二进制和源码摘要见 `test-results/cumulate-summary.json`，当前数量见 [实现进度](progress.md)。

后续仍需完整 SQL 对照、SESSION、TIMESTAMP_LTZ/时区、独立间隔值与时间算术、流式多输入和 Barrier、自动成本优化、完整资源回收、HA、Kubernetes 及其余 P0–P7 能力。累计窗口的局部验收不代表完整目标完成。
