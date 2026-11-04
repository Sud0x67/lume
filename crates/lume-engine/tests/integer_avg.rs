use lume_application::*;
use lume_core::*;
use lume_engine::LocalRuntime;
use lume_sql::FlinkSqlFrontend;

struct Continue;
impl ExecutionControl for Continue {
    fn cancelled(&self) -> bool {
        false
    }
}
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    let mut p = None;
    for stmt in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(plan) = s.prepare(stmt).unwrap() {
            p = Some(plan)
        }
    }
    (p.unwrap(), s.config)
}
#[test]
fn integer_avg_uses_exact_wrapped_sum_and_truncation_for_int_bigint_distinct_and_nulls() {
    for mode in ["streaming", "batch"] {
        for values in [
            vec![1, 2],
            vec![-1, -2],
            vec![i64::MAX, i64::MAX - 2, i64::MAX],
            vec![i64::MIN, i64::MIN],
        ] {
            let data = values
                .iter()
                .map(|v| format!("(CAST('{v}' AS BIGINT))"))
                .collect::<Vec<_>>()
                .join(",");
            let sql = format!(
                "SET 'execution.runtime-mode'='{mode}';SELECT AVG(n) AS a,AVG(DISTINCT n) AS d FROM (VALUES {data}) t(n)"
            );
            let (p, c) = prepare(&sql);
            assert_eq!(p.output_schema[0].data_type, LogicalType::Int64);
            let mut original_avg = false;
            for e in &p.projection {
                e.expr
                    .visit(&mut |e| original_avg |= matches!(e,Expr::Call{name,..} if name=="AVG"));
            }
            assert!(!original_avg);
            let result = LocalRuntime
                .execute(&p, &c, &Continue, &mut NoopObserver)
                .unwrap();
            let distinct = values
                .iter()
                .copied()
                .collect::<std::collections::BTreeSet<_>>();
            assert_eq!(
                result.rows,
                vec![vec![
                    Value::Int(
                        values.iter().fold(0i64, |s, v| s.wrapping_add(*v)) / values.len() as i64
                    ),
                    Value::Int(
                        distinct.iter().fold(0i64, |s, v| s.wrapping_add(*v))
                            / distinct.len() as i64
                    )
                ]]
            );
        }
        let (p, c) = prepare(&format!(
            "SET 'execution.runtime-mode'='{mode}';SELECT AVG(CAST(n AS INT)) AS a FROM (VALUES (1),(2),(CAST(NULL AS INT))) t(n)"
        ));
        assert_eq!(p.output_schema[0].data_type, LogicalType::Int32);
        assert_eq!(
            LocalRuntime
                .execute(&p, &c, &Continue, &mut NoopObserver)
                .unwrap()
                .rows,
            vec![vec![Value::Int(1)]]
        );
        let (p, c) = prepare(&format!(
            "SET 'execution.runtime-mode'='{mode}';SELECT AVG(n) AS a FROM (VALUES (CAST(NULL AS BIGINT))) t(n)"
        ));
        assert_eq!(
            LocalRuntime
                .execute(&p, &c, &Continue, &mut NoopObserver)
                .unwrap()
                .rows,
            vec![vec![Value::Null]]
        );
    }
}

#[test]
fn frozen_unlowered_integer_avg_retains_its_original_double_interpretation() {
    let (mut p, c) = prepare(
        "SET 'execution.runtime-mode'='batch';SELECT AVG(CAST(n AS DOUBLE)) AS a FROM (VALUES (CAST(1 AS BIGINT)),(CAST(2 AS BIGINT))) t(n)",
    );
    p.projection[0].expr = Expr::Call {
        name: "AVG".into(),
        args: vec![Expr::InputRef(0)],
        distinct: false,
    };
    assert_eq!(p.output_schema[0].data_type, LogicalType::Float64);
    let bytes = serde_json::to_vec(&lume_engine::plan_wire::Plan::encode(&p).unwrap()).unwrap();
    let frozen = serde_json::from_slice::<lume_engine::plan_wire::Plan>(&bytes)
        .unwrap()
        .decode()
        .unwrap();
    assert_eq!(
        LocalRuntime
            .execute(&frozen, &c, &Continue, &mut NoopObserver)
            .unwrap()
            .rows,
        vec![vec![Value::Float(1.5)]]
    );
}
