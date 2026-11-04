use lume_application::{
    ExecutionControl, ExecutionResult, ExecutionRuntime, NoopObserver, Prepared, Session,
    SqlFrontend,
};
use lume_core::*;
use lume_engine::LocalRuntime;
use lume_sql::FlinkSqlFrontend;

struct NeverCancel;
impl ExecutionControl for NeverCancel {
    fn cancelled(&self) -> bool {
        false
    }
}

fn prepare(sql: &str) -> Result<(PhysicalPlan, lume_application::SessionConfig)> {
    let mut session = Session::default();
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(sql)? {
        if let Prepared::Plan(prepared) = session.prepare(statement)? {
            plan = Some(prepared);
        }
    }
    Ok((
        plan.ok_or_else(|| Error::validation("no query"))?,
        session.config,
    ))
}

fn execute(sql: &str) -> ExecutionResult {
    let (plan, config) = prepare(sql).unwrap();
    LocalRuntime
        .execute(&plan, &config, &NeverCancel, &mut NoopObserver)
        .unwrap()
}

#[test]
fn decimal_values_keep_every_rows_scale_in_both_modes() {
    for mode in ["streaming", "batch"] {
        for rows in [
            "(0.1),(0.12),(-1.234),(NULL)",
            "(NULL),(-1.234),(0.12),(0.1)",
        ] {
            let result = execute(&format!(
                "SET 'execution.runtime-mode'='{mode}'; SELECT v FROM (VALUES {rows}) AS t(v) ORDER BY v NULLS LAST"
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
                    vec![Value::Decimal(-1234, 3)],
                    vec![Value::Decimal(100, 3)],
                    vec![Value::Decimal(120, 3)],
                    vec![Value::Null]
                ]
            );
        }
    }
}

#[test]
fn values_widen_integers_decimals_and_typed_nulls() {
    let result =
        execute("SELECT v FROM (VALUES (1),(0.12),(NULL),(CAST(NULL AS DECIMAL(25,4)))) AS t(v)");
    assert_eq!(
        result.schema[0].data_type,
        LogicalType::Decimal {
            precision: 25,
            scale: 4
        }
    );
    assert_eq!(
        result.rows,
        vec![
            vec![Value::Decimal(10000, 4)],
            vec![Value::Decimal(1200, 4)],
            vec![Value::Null],
            vec![Value::Null]
        ]
    );
    let result = execute("SELECT v FROM (VALUES (CAST(1 AS INT)),(9223372036854775807)) AS t(v)");
    assert_eq!(result.schema[0].data_type, LogicalType::Int64);
    assert_eq!(result.rows[1], vec![Value::Int(i64::MAX)]);
}

#[test]
fn incompatible_values_fail_during_planning() {
    for rows in [
        "(1),('2')",
        "('2'),(1)",
        "(TRUE),(1)",
        "(CAST(1 AS DOUBLE)),('2')",
    ] {
        let error = prepare(&format!("SELECT v FROM (VALUES {rows}) AS t(v)")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Validation, "{rows}: {error}");
    }
}

#[test]
fn values_must_not_execute_aggregates_without_an_input() {
    for expression in [
        "COUNT(*)",
        "CASE WHEN TRUE THEN COUNT(*) ELSE 0 END",
        "COUNT(*) BETWEEN 0 AND 1",
        "COUNT(*) IN (0, 1)",
    ] {
        let error = prepare(&format!("SELECT v FROM (VALUES ({expression})) AS t(v)")).unwrap_err();
        assert_eq!(error.code, ErrorCode::Validation, "{expression}: {error}");
    }
}

#[test]
fn aggregate_predicates_and_case_materialize_identically_in_both_modes() {
    for mode in ["streaming", "batch"] {
        let result = execute(&format!(
            "SET 'execution.runtime-mode'='{mode}'; SELECT CASE WHEN COUNT(*) > 0 THEN SUM(v) ELSE 0 END AS total, SUM(v) BETWEEN 1 AND 4 AS in_range, SUM(v) IN (2,3) AS member FROM (VALUES (1),(2)) AS t(v)"
        ));
        assert_eq!(
            result.rows,
            vec![vec![
                Value::Int(3),
                Value::Boolean(true),
                Value::Boolean(true)
            ]]
        );
        let result = execute(&format!(
            "SET 'execution.runtime-mode'='{mode}'; SELECT CASE WHEN COUNT(*) > 0 THEN SUM(v) ELSE 0 END AS total FROM (VALUES (1),(2)) AS t(v) WHERE FALSE"
        ));
        assert_eq!(result.rows, vec![vec![Value::Int(0)]]);
    }
}

#[test]
fn aggregate_traversal_rejects_ungrouped_and_nested_references() {
    for projection in [
        "SUM(v), v IN (1)",
        "SUM(v), v BETWEEN 0 AND 2",
        "SUM(CASE WHEN TRUE THEN COUNT(*) ELSE 0 END)",
        "SUM(v BETWEEN 0 AND COUNT(*))",
    ] {
        let error = prepare(&format!(
            "SELECT {projection} FROM (VALUES (1),(2)) AS t(v)"
        ))
        .unwrap_err();
        assert_eq!(error.code, ErrorCode::Validation, "{projection}: {error}");
    }
    let error = prepare("SELECT v FROM (VALUES (1)) AS t(v) WHERE COUNT(*) IN (1)").unwrap_err();
    assert_eq!(error.code, ErrorCode::Validation);
}
