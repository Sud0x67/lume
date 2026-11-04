# SQL 日时间隔

状态：窗口与 Watermark 消费路径已实现并完成限定验收。以固定 Flink 2.0.0 的实际 SQL 执行为准，管理接口沿用 Lume Native API。

## 运行流批示例

```bash
./target/debug/lume sql --file examples/intervals.sql
./target/debug/lume sql --file examples/intervals-batch.sql
./target/debug/lume explain --file examples/intervals.sql
```

两份脚本仅改变执行模式。它们使用同一份含负时间、窗口端点和毫秒事件的数据，累计窗口 STEP 为 250ms、SIZE 为 1000ms、OFFSET 为 -125ms，Watermark 延迟为 125ms。最终均为 7 行聚合结果：窗口 `[-125,125)` 计数 1，`[-125,375)`、`[-125,625)`、`[-125,875)` 各计数 3；`[875,1375)`、`[875,1625)`、`[875,1875)` 各计数 1。这些数值为相对 Unix epoch 的毫秒。

可将同一脚本粘贴到 Console，或通过 `lume sql --endpoint <地址> --file <脚本>` 提交。持续输入时由 Watermark 关闭窗口，有限输入在 EOF 完成剩余结果；原有 Stop、恢复和事务 Sink 规则继续成立。

## 语法与归一化

已接入 `TUMBLE`、`HOP`、`CUMULATE` 的位置/命名参数与 `WATERMARK ... AS ts - INTERVAL ...`：

- 单位 DAY、HOUR、MINUTE、SECOND，支持复数拼写；只有 SECOND 的值可以带小数部分。
- 复合限定符 DAY TO HOUR、DAY TO MINUTE、DAY TO SECOND、HOUR TO MINUTE、HOUR TO SECOND、MINUTE TO SECOND。
- 前导精度与秒小数精度，例如 `DAY(3) TO SECOND(9)`、`SECOND(2,9)`。
- INTERVAL 与引号之间的正负号、字面量内部的正负号；两者相乘。负偏移在归一化后参与窗口对齐。

实现先校验十进制字符、字段数量、分隔符、精度与范围，再精确归一化成 i64 毫秒，不通过 f64。`INTERVAL '1.234567' SECOND` 为 1234ms，`INTERVAL '-0.9999' SECOND` 为 -999ms；向零截断，不四舍五入。正的亚毫秒 SIZE/STEP 会归一化成零，再按窗口正数约束拒绝；同样的零延迟或零偏移可以有效。

默认前导精度为 2，默认小数精度为 6。`INTERVAL '100' SECOND` 被拒绝，`INTERVAL '100' SECOND(3)` 有效。前导字段按数值比较精度，不按前导零的字符数比较；复合字段中的 HOUR 必须小于 24，MINUTE/SECOND 必须小于 60，且最多两位。DAY 后为一个空格，其余字段为冒号；多余空格、制表符、小数分钟、科学计数、空小数部分和内部符号均被拒绝。诊断定位到 INTERVAL 起点。

**TVF 消费路径与独立 INTERVAL 类型不同。** 固定 Flink 的窗口会直接求值限定符，接受 `SECOND(11)`、`SECOND(2,10)` 等独立 INTERVAL 输出类型未必接受的精度；本实现按该消费路径对照。精度参数采用非负 Java int 可表示范围，前导精度和小数精度零均拒绝；前导精度达到 10 后，前导值最多为 2147483647。没有因为大精度参数分配对应大小的数组、整数幂或正则表达式。相关行为参照 [固定 Calcite 1.34 间隔实现](https://github.com/apache/calcite/blob/calcite-1.34.0/core/src/main/java/org/apache/calcite/sql/SqlIntervalQualifier.java)，Flink 使用的版本见 [固定依赖](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-table/pom.xml)，并以实际 Flink 运行结果核对。

原有整数 `INTERVAL '1' MILLISECOND` 保留为 Lume 扩展，不计为 Flink 语法兼容。独立 INTERVAL 结果类型、通用时间加减、YEAR/MONTH/QUARTER、WEEK、时区/夏令时和亚毫秒时间仍需实现；本轮不把这些能力标为完成。固定 Flink 对 WEEK 还存在非预期的小时归一化观察，探测证据保留在 test-results 中，Lume 暂不开放该单位。

## 架构与历史读取

解析和字面量校验位于 `lume-sql::interval`，领域与执行器只接收既有 WindowSpec 和 Watermark 毫秒值。它不改变关系语义、运行时算法、Plan、Worker、Checkpoint 或日志版本。SQL 原文可保留复合限定符，执行与恢复不重新解析该 SQL。

真实 pre-interval Worker 与 CLI 分别验证了新前端生成的 TUMBLE、HOP、CUMULATE；旧版不能解析新字面量原文，但可以执行归一化的计划、停止点和续跑。v3 流水保持 Source/Compute 双 Worker 和原 Barrier 协议；批布局保持原 Stage 与 Final 提交。原生 API 的诊断、作业、快照和 Operation 资源没有增加 Flink REST 适配。

## 可重建验收

```bash
cargo test --locked --workspace
python3 scripts/interval_acceptance.py
python3 scripts/flink_interval_acceptance.py
for layout in whole pipeline durable durable-pipeline blocking fanout; do
  LUME_INTERVAL_LAYOUT="$layout" LUME_INTERVAL_REUSE_REFERENCE=1 \
    python3 scripts/flink_interval_acceptance.py
done
LUME_KAFKA_CUMULATE=1 LUME_KAFKA_INTERVAL=1 python3 scripts/kafka_acceptance.py
python3 scripts/interval_browser.py
```

72 个固定 Flink 案例在七种布局共 864 项检查，全部直接对照接受/拒绝、类型、nullable 与物化行多重集，没有豁免案例。参考程序、源码/class/JAR、SQL、输入与结果按摘要绑定，复用前逐项校验。该阶段 Rust 新增 5 项，当时完整工作区共 273 项；当前数量见 [实现进度](progress.md)。

原生 11 组检查包括五种流布局的 Stop/恢复、持久作业重启、阻塞/四分区批终态重放、三种窗口的真实历史 Worker/CLI 和非法 Watermark 提交前拒绝。累计窗口每个输出逐行验证 480 个物理行；TUMBLE 为 120 行，HOP 为 480 行，并验证原已发布文件未变。

Kafka 原有 15 项、累计窗口 5 项与新增小数间隔 3 项共同验证。新增完整 Worker、流水和持久流水分别在两分区水位、Stop/原位点恢复以及 Coordinator 决定未上报时强杀后，得到 160 个精确 read_committed 窗口。真实浏览器使用历史双 Worker，检查非法字段诊断、毫秒计划/结果、Stop/恢复与窄屏；该阶段常规浏览器为 12 项，另外 36 项需要专用环境。证据与当前二进制/源码摘要见 `test-results/interval-summary.json`。

完整 SQL 与 P0–P7 仍在推进，本项验收只证明上述消费路径。
