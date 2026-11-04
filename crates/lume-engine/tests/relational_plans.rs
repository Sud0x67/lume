use lume_application::*;
use lume_core::*;
use lume_engine::{plan_wire, wire::v1};
use lume_sql::FlinkSqlFrontend;
fn compile(sql: &str) -> Result<PhysicalPlan> {
    let mut session = Session::default();
    for statement in
        FlinkSqlFrontend.parse(&format!("SET 'execution.runtime-mode'='batch';{sql}"))?
    {
        if let Prepared::Plan(p) = session.prepare(statement)? {
            return Ok(p);
        }
    }
    panic!("no plan")
}
#[test]
fn typed_join_tree_roundtrips_wide_literals_and_legacy_encoding_refuses_it() {
    let p=compile("SELECT a.k,CAST(12345678901234567890.12 AS DECIMAL(38,2)) AS d,b.v FROM (VALUES (1),(2)) AS a(k) LEFT JOIN (VALUES (1,'x'),(1,'y')) AS b(k,v) ON a.k=b.k ORDER BY a.k,b.v").unwrap();
    let SourcePlan::Relational(input) = &p.source else {
        panic!("input")
    };
    input.validate().unwrap();
    assert!(v1::PhysicalPlan::try_from(&p).is_err());
    let encoded = plan_wire::Plan::encode(&p).unwrap();
    let bytes = serde_json::to_vec(&encoded).unwrap();
    assert!(String::from_utf8_lossy(&bytes).contains("\"wire_version\":2"));
    let decoded: plan_wire::Plan = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(decoded.decode().unwrap(), p);
    let mut invalid: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    invalid["wire_version"] = 99.into();
    assert!(serde_json::from_value::<plan_wire::Plan>(invalid).is_err());
    assert_eq!(p.order_by[0].expr, Expr::InputRef(0));
    assert_eq!(p.order_by[1].expr, Expr::InputRef(2));
}
#[test]
fn legacy_plan_bytes_remain_unchanged_under_versioned_wrapper() {
    assert!(matches!(
        compile("SELECT k FROM ((VALUES (1))) a(k)").unwrap().source,
        SourcePlan::Values { .. }
    ));
    let p = compile("SELECT k+1 FROM (VALUES (1),(2)) AS t(k)").unwrap();
    let legacy = v1::PhysicalPlan::try_from(&p).unwrap();
    let bytes = serde_json::to_vec(&legacy).unwrap();
    assert_eq!(
        bytes,
        serde_json::to_vec(&plan_wire::Plan::encode(&p).unwrap()).unwrap()
    );
    let decoded: plan_wire::Plan = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(decoded.decode().unwrap(), p);
}
#[test]
fn qualified_references_are_not_silently_bound_to_the_other_input() {
    let prefix =
        "SELECT a.id,b.id AS other FROM (VALUES (1)) AS a(id) JOIN (VALUES (2)) AS b(id) ON TRUE ";
    let p = compile(&(prefix.to_owned() + "ORDER BY b.id")).unwrap();
    assert_eq!(p.order_by[0].expr, Expr::InputRef(1));
    for query in [
        "SELECT id FROM (VALUES (1)) AS a(id) JOIN (VALUES (2)) AS b(id) ON TRUE",
        "SELECT missing.id FROM (VALUES (1)) AS a(id) JOIN (VALUES (2)) AS b(id) ON TRUE",
        "SELECT a.id FROM (VALUES (1)) AS a(id) JOIN (VALUES (2)) AS b(id) ON a.id=missing.id",
        "SELECT a.* FROM (VALUES (1)) CROSS JOIN (VALUES (2))",
        "SELECT COUNT(*) FROM (VALUES (1)) AS a(k) CROSS JOIN (VALUES (2)) AS a(k)",
    ] {
        assert!(compile(query).is_err(), "{query}");
    }
}
#[test]
fn computed_pruning_keeps_join_predicates_and_outer_nullability() {
    let p=compile("CREATE TABLE l(id BIGINT NOT NULL,bad AS CAST('invalid' AS BIGINT)) WITH ('connector'='datagen','number-of-rows'='2');SELECT a.id FROM l AS a FULL JOIN (VALUES (1)) AS b(id) ON a.id=b.id").unwrap();
    let SourcePlan::Relational(input) = &p.source else {
        panic!("input")
    };
    let RelInputKind::Join { left, right, .. } = &input.kind else {
        panic!("join")
    };
    assert_eq!(input.schema.len(), 2);
    assert!(input.schema.iter().all(|f| f.nullable));
    let RelInputKind::Kernel { plan, .. } = &left.kind else {
        panic!("kernel")
    };
    let SourcePlan::Table(t) = &plan.source else {
        panic!("source")
    };
    assert_eq!(t.schema.len(), 1);
    assert_eq!(right.schema.len(), 1);
}
#[test]
fn derived_queries_and_empty_projections_preserve_relational_cardinality_structure() {
    let p=compile("SELECT COUNT(*) FROM (SELECT DISTINCT k FROM (VALUES (1),(1),(2)) AS t(k)) AS a CROSS JOIN (VALUES (1),(2)) AS b(v)").unwrap();
    let SourcePlan::Relational(input) = &p.source else {
        panic!("input")
    };
    input.validate().unwrap();
    assert!(input.schema.is_empty());
    let encoded = plan_wire::Plan::encode(&p).unwrap();
    let decoded: plan_wire::Plan =
        serde_json::from_slice(&serde_json::to_vec(&encoded).unwrap()).unwrap();
    assert_eq!(decoded.decode().unwrap(), p);
}
#[test]
fn comma_precedence_predicate_types_and_using_constraints() {
    let p=compile("SELECT a.k,b.v FROM (VALUES (1)) AS a(k), (VALUES (2)) AS b(v) JOIN (VALUES (2)) AS c(v) ON b.v=c.v").unwrap();
    let SourcePlan::Relational(input) = p.source else {
        panic!("input")
    };
    assert!(matches!(
        input.kind,
        RelInputKind::Join {
            kind: JoinKind::Cross,
            ..
        }
    ));
    for query in [
        "SELECT * FROM (VALUES (1)) AS a(k) JOIN (VALUES (1)) AS b(k) ON 1",
        "SELECT * FROM (VALUES (1)) AS a(k) CROSS JOIN (VALUES (1)) AS b(k) ON TRUE",
        "SELECT * FROM (VALUES (1)) AS a(k) JOIN (VALUES (1)) AS b(k)",
    ] {
        assert!(compile(query).is_err(), "{query}");
    }
    let using =
        compile("SELECT * FROM (VALUES (1)) AS a(k) JOIN (VALUES (1)) AS b(k) USING(k)").unwrap();
    assert_eq!(using.output_schema.len(), 1);
    assert_eq!(using.output_schema[0].name, "k");
}

#[test]
fn union_plan_v3_preserves_i128_and_rejects_legacy_relabeling() {
    let p=compile("SELECT CAST(1234567890123456789012345678901234.56 AS DECIMAL(38,2)) AS n UNION ALL SELECT CAST(1 AS DECIMAL(38,2))").unwrap();
    assert!(p.contains_union());
    let wire = plan_wire::Plan::encode(&p).unwrap();
    assert!(matches!(wire, plan_wire::Plan::V3(_)));
    let bytes = serde_json::to_vec(&wire).unwrap();
    let decoded: plan_wire::Plan = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(decoded.decode().unwrap(), p);
    // Relabel the exact raw payload, keeping the wide numeric literal intact.
    let text =
        String::from_utf8(bytes)
            .unwrap()
            .replacen("\"wire_version\":3", "\"wire_version\":2", 1);
    let old = serde_json::from_str::<plan_wire::Plan>(&text);
    assert!(old.is_err() || old.unwrap().decode().is_err());
    let SourcePlan::Relational(input) = &p.source else {
        panic!("union")
    };
    assert!(plan_wire::v2::Input::encode(input).is_err());
}
#[test]
fn union_rejects_invalid_shape_and_versions_stateful_streaming_branches() {
    for sql in [
        "SELECT 1 UNION ALL SELECT 1,2",
        "SELECT 1 UNION SELECT TRUE",
        "SELECT 1 AS a UNION SELECT 2 AS b ORDER BY b",
        "SELECT 1 ORDER BY 1 UNION SELECT 2",
        "SELECT 1 UNION ALL DISTINCT SELECT 2",
    ] {
        assert!(compile(sql).is_err(), "{sql}");
    }
    let mut session = Session::default();
    let st = FlinkSqlFrontend
        .parse("SELECT COUNT(*) FROM (VALUES (1)) a(k) UNION ALL SELECT 2")
        .unwrap()
        .remove(0);
    let Prepared::Plan(p) = session.prepare(st).unwrap() else {
        panic!("plan")
    };
    assert!(p.is_streaming_changes());
    assert!(matches!(
        plan_wire::Plan::encode(&p).unwrap(),
        plan_wire::Plan::V9(_)
    ));
    assert!(lume_engine::plan_wire::v6::PhysicalPlan::encode(&p).is_err());
}

#[test]
fn union_large_chains_and_deep_queries_fail_before_recursive_binding() {
    let sql = std::iter::repeat_n("SELECT 1", 48)
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    assert_eq!(
        compile(&sql).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    let sql = std::iter::repeat_n("SELECT 1", 128)
        .collect::<Vec<_>>()
        .join(" UNION ALL ");
    assert_eq!(
        FlinkSqlFrontend.parse(&sql).err().unwrap().code,
        ErrorCode::ResourceExhausted
    );
    let sql = format!("{}SELECT 1{}", "(".repeat(48), ")".repeat(48));
    assert_eq!(
        FlinkSqlFrontend.parse(&sql).err().unwrap().code,
        ErrorCode::ResourceExhausted
    );
}
