# SQL 表达式类型、转换与 Flink 2.0 对照

当前实现覆盖下述标量和条件表达式子集。SQL 方言以固定 Flink 2.0.0 为参照，HTTP、计划编码和运行控制仍使用 Lume 原生接口。

## 编译边界

纯 Rust 的 lume-application/expression 模块负责绑定、校验、公共类型推导与显式转换，不依赖 Arrow、序列化或运行时。SQL 适配器保留字面量信息并生成领域表达式；计算适配器执行已绑定的计划。旧计划 DTO 的字段和枚举保持冻结，新计划复用已有 Cast、Case 和 Call 节点。精确 Decimal 算术采用带版本的编译器专用 Call，拒绝 SQL 直接调用；它与用户显式 CAST 分离，避免重新解释旧计划中的整数除法。

CASE 的所有 THEN/ELSE 分支、COALESCE 的全部参数，以及 VALUES 列的全部行共同确定类型。未指定类型的 NULL 不提供类型约束；CAST(NULL AS ...) 参与推导。全为无类型 NULL 的结果和 VALUES 列在规划时拒绝。所有分支均须通过静态校验，未被选择的值不会运行。

```sql
SELECT CASE WHEN FALSE THEN 0.1 ELSE 0.12 END AS chosen,
       COALESCE(0.1, 0.12) AS fallback,
       NULLIF(0.1, 0.12) AS distinct_value;
```

chosen 与 fallback 的类型为 DECIMAL(3,2)，结果分别为 0.12、0.10；NULLIF 保留第一个参数的 DECIMAL(2,1)，结果为 0.1。比较操作使用公共类型，不能因此把 NULLIF 的返回类型也拓宽。

编译器在分支、比较、IN 和 BETWEEN 需要转换的位置写入 Cast。聚合参数在进入累加器前已具备统一类型，嵌套表达式与 VALUES 同样生效。NULLIF 和简单 CASE 使用当前纯函数表达式集合降低为条件表达式；未来引入非确定性 UDF 时，需要可单次求值的绑定节点，不能直接沿用操作数复制。

公共 Decimal 类型保留最大整数位和可容纳的小数位，总精度不超过 38；它与加法预留进位的规则不同。数值可拓宽到 INT、BIGINT、Decimal 或 DOUBLE；字符串、布尔与数值不做任意隐式混合。TIMESTAMP 与 TIMESTAMP_LTZ 的隐式时区转换仍不支持。

## 字面量、函数与计算

- 整数字面量按值选择 INT 或 BIGINT，负号边界参与推导。超出 BIGINT 的整数字面量与完整科学计数语法仍需补齐。
- 小数字面量保留书写精度，包括小数点前的零。例如 000.12 为 DECIMAL(5,2)，0.00 为 DECIMAL(3,2)。解析阶段拒绝超出当前 Decimal 范围的字面量。
- CASE、COALESCE、NULLIF、ABS、字符串函数和聚合检查参数数量与类型；CAST、IS NULL、COUNT 内嵌套的函数也必须校验。不能通过把错误表达式包在 CAST 或未选择分支中绕过校验。
- 支持搜索 CASE 和简单 CASE；支持 SUBSTRING 的逗号形式及 FROM/FOR 形式、Unicode 字符位置、负起点、零起点、可选长度。负长度返回 NULL；其他位置边界按已对照子集执行。
- CHAR_LENGTH 返回 INT。LENGTH 保留为 Lume 扩展别名，不登记为 Flink 2.0 默认方言兼容项。

```sql
SELECT CASE 2 WHEN 1 THEN 0.1 WHEN 2 THEN 0.123 ELSE 0.12 END,
       SUBSTRING('a😀中文z' FROM 2 FOR 3),
       CHAR_LENGTH('a😀中文z');
-- 0.123、😀中文、5
```

Decimal 算术按计划声明的精度与 scale 计算。引擎适配器使用 num-bigint 0.5.1 的有限宽度中间值，最终仍保存 Decimal128；不把浮点近似用于精确算术。操作数精度至多 38，中间运算规模由输入和结果类型约束，不接受任意精度状态值。

除法先使用 38 位有效数字，再按声明的小数位 HALF_UP 舍入，与固定版本的计算顺序一致。乘法避免中间 i128 溢出造成可表示结果错误失败；取余使用独立的类型规则。例如 0.00000001 / 0.00000003 返回 18 位小数，而不是先截到 8 位后补零。参考 [LogicalTypeMerging](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-table/flink-table-common/src/main/java/org/apache/flink/table/types/logical/utils/LogicalTypeMerging.java) 与 [DecimalDataUtils](https://github.com/apache/flink/blob/cc017da9ae12ea58d473d730a84d39440ef928a3/flink-table/flink-table-runtime/src/main/java/org/apache/flink/table/data/DecimalDataUtils.java)。

## 真实版本对照

```bash
cargo build --locked --workspace --bins --examples
python3 scripts/flink_expression_acceptance.py
```

仅对照验收需要 Java 17/21、Maven 及首次下载依赖的网络；Lume 运行和通常的 Rust/HTTP/浏览器验收不需要 JVM。参考程序位于 compatibility/flink-2.0-runner，固定依赖 Flink 2.0.0，并读取运行库实际版本核对。不会改变 /home/bobo/code/flink 工作区，也不参与 Lume 的解析、规划或计算。

65 个用例分别在 Flink 和 Lume 的流、批模式执行，包含正例和提交前负例。比较逻辑类型及最终行多重集，按 RowKind 物化参考流结果。当前 130 个模式/用例中有 129 个相符，另 1 个设计差异单独验证，不计为兼容通过。

差异是空输入全局聚合：Flink 2.0 流模式没有输出；Lume 在有界 EOF 初始化聚合，保持与自身批模式的最终关系一致。用例固定两端各自的确切结果，任何一端变化都会使验收失败。该差异不是 Flink 原生 REST 或客户端协议适配需求。

报告为 test-results/flink-expression-acceptance.json，包含匹配项、明确差异、未登记失败、用例 SHA-256 与实际使用的 Flink jar 校验和。完整参考输出、构建日志和运行日志同样保留。不会通过忽略未知失败或自动更新期望结果来让验收通过。

## 尚未覆盖的边界

该对照集不证明完整 Flink SQL、连接器、函数集或计划兼容。字符长度和精确 nullable 属性不在本次比较范围内；字符串长度归一化为 STRING，nullable 推导仍需补齐。

Lume 仍允许具有其他类型约束的 VALUES 列包含裸 NULL，也允许 COUNT(NULL)；固定 Flink SQL 校验器在相应位置要求显式类型。兼容脚本示例使用 CAST(NULL AS ...)；这些宽松行为不计为 Flink 校验兼容。

数值越界仍采用 Lume 的明确错误策略，不承诺所有溢出/非法值行为与 Flink 一致。DOUBLE 到 Decimal、全部显式转换、TIMESTAMP_LTZ 会话时区行为、复杂类型、高级函数、所有字面量范围与错误位置还需推进。简单函数签名的支持也不代表其所有重载已实现。

Rust 回归同时覆盖流批条件精度、非法未选分支、空聚合、Unicode、宽 Decimal 中间值，以及内存/磁盘状态下携带显式转换计划的停止恢复。
