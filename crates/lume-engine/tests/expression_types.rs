use lume_application::*;
use lume_core::*;
use lume_engine::LocalRuntime;
use lume_sql::FlinkSqlFrontend;

struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn prepare(sql: &str) -> Result<(PhysicalPlan, SessionConfig)> {
    let mut session = Session::default();
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(p) = session.prepare(statement)? {
            plan = Some(p);
        }
    }
    Ok((
        plan.ok_or_else(|| Error::validation("query required"))?,
        session.config,
    ))
}
fn execute(sql: &str) -> ExecutionResult {
    let (plan, config) = prepare(sql).unwrap();
    LocalRuntime
        .execute(&plan, &config, &Control, &mut NoopObserver)
        .unwrap()
}
#[test]
fn all_conditional_branches_contribute_to_type_and_result() {
    for mode in ["streaming", "batch"] {
        let result = execute(&format!(
            "SET 'execution.runtime-mode'='{mode}'; SELECT CASE WHEN FALSE THEN 0.1 ELSE 0.12 END,COALESCE(0.1,0.12),NULLIF(0.1,0.12),CASE 2 WHEN 1 THEN 0.1 WHEN 2 THEN 0.123 ELSE 0.12 END"
        ));
        assert_eq!(
            result
                .schema
                .iter()
                .map(|f| f.data_type.clone())
                .collect::<Vec<_>>(),
            vec![
                LogicalType::Decimal {
                    precision: 3,
                    scale: 2
                },
                LogicalType::Decimal {
                    precision: 3,
                    scale: 2
                },
                LogicalType::Decimal {
                    precision: 2,
                    scale: 1
                },
                LogicalType::Decimal {
                    precision: 4,
                    scale: 3
                }
            ]
        );
        assert_eq!(
            result.rows,
            vec![vec![
                Value::Decimal(12, 2),
                Value::Decimal(10, 2),
                Value::Decimal(1, 1),
                Value::Decimal(123, 3)
            ]]
        );
    }
}
#[test]
fn literal_widths_and_lexical_decimal_precision_are_preserved() {
    let result = execute("SELECT 000.12,0.00,1,2147483648,-2147483648");
    assert_eq!(
        result
            .schema
            .iter()
            .map(|f| f.data_type.clone())
            .collect::<Vec<_>>(),
        vec![
            LogicalType::Decimal {
                precision: 5,
                scale: 2
            },
            LogicalType::Decimal {
                precision: 3,
                scale: 2
            },
            LogicalType::Int32,
            LogicalType::Int64,
            LogicalType::Int32
        ]
    );
    assert_eq!(
        result.rows,
        vec![vec![
            Value::Decimal(12, 2),
            Value::Decimal(0, 2),
            Value::Int(1),
            Value::Int(2147483648),
            Value::Int(-2147483648)
        ]]
    );
}
#[test]
fn nested_values_and_empty_aggregates_preserve_conditional_scale() {
    for mode in ["streaming", "batch"] {
        let result = execute(&format!(
            "SET 'execution.runtime-mode'='{mode}'; SELECT v FROM (VALUES (CASE WHEN FALSE THEN 0.1 ELSE 0.12 END),(COALESCE(NULL,0.123)),(NULL)) AS t(v)"
        ));
        assert_eq!(
            result.schema[0].data_type,
            LogicalType::Decimal {
                precision: 4,
                scale: 3
            }
        );
        assert_eq!(
            result.rows,
            vec![
                vec![Value::Decimal(120, 3)],
                vec![Value::Decimal(123, 3)],
                vec![Value::Null]
            ]
        );
        let result = execute(&format!(
            "SET 'execution.runtime-mode'='{mode}'; SELECT COALESCE(SUM(v),0.1234),COUNT(NULL) FROM (VALUES (0.1),(0.12)) AS t(v) WHERE FALSE"
        ));
        assert_eq!(
            result.rows,
            vec![vec![Value::Decimal(12, 2), Value::Int(0)]]
        );
    }
}
#[test]
fn only_selected_conditional_values_are_evaluated() {
    let result = execute(
        "SELECT CASE WHEN TRUE THEN 0.12 ELSE 1.0/0.0 END,COALESCE(0.123,1.0/0.0),CASE WHEN FALSE THEN CAST('bad' AS BIGINT) ELSE CAST(7 AS BIGINT) END",
    );
    assert_eq!(
        result.rows,
        vec![vec![
            Value::Decimal(120000, 6),
            Value::Decimal(123000, 6),
            Value::Int(7)
        ]]
    );
}
#[test]
fn invalid_nested_types_functions_and_untyped_nulls_fail_before_execution() {
    for expression in [
        "CASE WHEN 1 THEN 0.1 ELSE 0.12 END",
        "CASE WHEN TRUE THEN 0.1 ELSE 'x' END",
        "CASE WHEN TRUE THEN NULL END",
        "COALESCE(NULL,NULL)",
        "COALESCE(1,BOGUS(2))",
        "CAST(BOGUS(1) AS BIGINT)",
        "CAST(BOGUS(1) AS BIGINT) IS NULL",
        "COUNT(BOGUS(1))",
        "UPPER(1)",
        "UPPER('a','b')",
        "CONCAT('a',1)",
        "CONCAT()",
        "ABS('1')",
        "ABS(1,2)",
        "NULLIF(1)",
        "NULLIF(NULL,1)",
        "NOT 1",
        "CAST(1 AS DOUBLE)+'2'",
        "TRUE=1",
        "SUBSTRING('abc')",
        "SUBSTRING('abc',TRUE)",
        "COUNT(DISTINCT *)",
        "ABS(DISTINCT 1)",
        "NULL",
    ] {
        assert!(
            prepare(&format!("SELECT {expression}")).is_err(),
            "{expression}"
        );
    }
    assert!(prepare("SELECT v FROM (VALUES (NULL),(NULL)) AS t(v)").is_err());
    assert_eq!(
        execute("SELECT CAST(NULL AS BIGINT),NULLIF(0.1,NULL)").rows,
        vec![vec![Value::Null, Value::Decimal(1, 1)]]
    );
}
#[test]
fn substring_handles_unicode_positions_lengths_and_sql_standard_form() {
    let result = execute(
        "SELECT SUBSTRING('a😀中文z' FROM 2 FOR 3),CHAR_LENGTH('a😀中文z'),SUBSTRING('abcd',0,2),SUBSTRING('abcd',-1,2),SUBSTRING('abcd',-9,2),SUBSTRING('abcd',1,-1),SUBSTRING('abcd',2)",
    );
    assert_eq!(
        result.rows,
        vec![vec![
            Value::String("😀中文".into()),
            Value::Int(5),
            Value::String("ab".into()),
            Value::String("d".into()),
            Value::String(String::new()),
            Value::Null,
            Value::String("bcd".into())
        ]]
    );
    assert_eq!(result.schema[1].data_type, LogicalType::Int32);
}
#[test]
fn decimal_arithmetic_uses_declared_scale_and_wide_exact_intermediates() {
    for mode in ["streaming", "batch"] {
        let result = execute(&format!(
            "SET 'execution.runtime-mode'='{mode}'; SELECT 0.00000001/0.00000003,0.00000002/0.00000003,-0.00000002/0.00000003,CAST('0.123456789012345678901234567890' AS DECIMAL(38,30))*CAST('0.123456789012345678901234567890' AS DECIMAL(38,30)),1.25 % 0.2,-1.25 % 0.2"
        ));
        assert_eq!(
            result.rows,
            vec![vec![
                Value::Decimal(333333333333333333, 18),
                Value::Decimal(666666666666666667, 18),
                Value::Decimal(-666666666666666667, 18),
                Value::Decimal(15241578753238836750, 21),
                Value::Decimal(5, 2),
                Value::Decimal(-5, 2)
            ]]
        );
        assert_eq!(
            result.schema[3].data_type,
            LogicalType::Decimal {
                precision: 38,
                scale: 21
            }
        );
        assert_eq!(
            result.schema[4].data_type,
            LogicalType::Decimal {
                precision: 3,
                scale: 2
            }
        );
    }
}
#[test]
fn explicit_cast_in_legacy_plan_preserves_integer_division_semantics() {
    let target = LogicalType::Decimal {
        precision: 10,
        scale: 2,
    };
    let old = Expr::Cast {
        expr: Box::new(Expr::Binary {
            left: Box::new(Expr::Literal(Value::Int(1))),
            op: BinaryOp::Divide,
            right: Box::new(Expr::Literal(Value::Int(2))),
        }),
        data_type: target,
    };
    assert_eq!(
        lume_engine::scalar::eval(&old, &[]).unwrap(),
        Value::Decimal(0, 2)
    );
    let (mut plan, config) = prepare("SELECT CAST(1/2 AS DECIMAL(10,2))").unwrap();
    assert_eq!(
        LocalRuntime
            .execute(&plan, &config, &Control, &mut NoopObserver)
            .unwrap()
            .rows,
        vec![vec![Value::Decimal(0, 2)]]
    );
    plan.projection[0].expr = old;
    assert_eq!(
        LocalRuntime
            .execute(&plan, &config, &Control, &mut NoopObserver)
            .unwrap()
            .rows,
        vec![vec![Value::Decimal(0, 2)]]
    );
    assert!(
        prepare(&format!(
            "SELECT `{DECIMAL_ARITHMETIC_V1}`('divide',10,2,1,2)"
        ))
        .is_err()
    );
}
#[test]
fn coerced_conditional_aggregate_resumes_from_memory_and_disk_snapshots() {
    struct Temp(std::path::PathBuf);
    impl Drop for Temp {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }
    struct Stop;
    impl ExecutionControl for Stop {
        fn cancelled(&self) -> bool {
            false
        }
        fn snapshot_request(&self) -> Option<SnapshotKind> {
            Some(SnapshotKind::Stop)
        }
    }
    struct Observer(Option<String>);
    impl ExecutionObserver for Observer {
        fn changes(&mut self, _: &[Change]) {}
        fn metrics(&mut self, _: &Metrics) {}
        fn checkpoint(&mut self, info: &CheckpointInfo) {
            self.0 = Some(info.location.clone());
        }
    }
    for backend in ["memory", "disk"] {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).unwrap();
        let temp = Temp(std::env::temp_dir().join(format!(
            "lume-conditional-state-{:x}",
            u128::from_le_bytes(id)
        )));
        let sql = format!(
            "SET 'lume.state.backend'='{backend}'; CREATE TABLE t(id BIGINT,amount DECIMAL(18,2)) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COALESCE(SUM(CASE WHEN id>0 THEN amount ELSE 0.0001 END),CAST(NULL AS DECIMAL(38,4))),NULLIF(COUNT(*),CAST(0 AS BIGINT)) FROM t"
        );
        let (plan, config) = prepare(&sql).unwrap();
        let mut context = ExecutionContext {
            job_id: "before".into(),
            checkpoint_root: Some(temp.0.to_string_lossy().into_owned()),
            sql,
            ..Default::default()
        };
        let mut observer = Observer(None);
        let first = LocalRuntime
            .execute_with_context(&plan, &config, &context, &Stop, &mut observer)
            .unwrap();
        assert_eq!(
            first.rows,
            vec![vec![Value::Decimal(100000, 4), Value::Int(4)]]
        );
        context.job_id = "after".into();
        context.restore_from = observer.0;
        let descriptor = LocalRuntime
            .recovery_descriptor(context.restore_from.as_ref().unwrap())
            .unwrap();
        assert_eq!(descriptor.plan, plan);
        let second = LocalRuntime
            .execute_with_context(
                &descriptor.plan,
                &descriptor.config,
                &context,
                &Stop,
                &mut NoopObserver,
            )
            .unwrap();
        assert_eq!(
            second.rows,
            vec![vec![Value::Decimal(360000, 4), Value::Int(8)]]
        );
        assert_eq!(second.metrics.input_rows, 8);
    }
}
