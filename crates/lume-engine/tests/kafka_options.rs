use lume_application::{Prepared, Session, SqlFrontend};
use lume_core::*;
use lume_sql::FlinkSqlFrontend;

fn prepare(options: &str, mode: &str) -> Result<PhysicalPlan> {
    let mut session = Session::default();
    let sql = format!(
        "SET 'execution.runtime-mode'='{mode}'; CREATE TABLE events(id BIGINT) WITH ('connector'='kafka','topic'='events','properties.bootstrap.servers'='127.0.0.1:9092','format'='json',{options}); SELECT * FROM events"
    );
    for statement in FlinkSqlFrontend.parse(&sql)? {
        if let Prepared::Plan(plan) = session.prepare(statement)? {
            return Ok(plan);
        }
    }
    panic!("no plan")
}
#[test]
fn kafka_bounds_are_planner_properties_not_limit_guesses() {
    let unbounded = "'scan.startup.mode'='earliest-offset'";
    assert_eq!(
        prepare(unbounded, "streaming").unwrap().boundedness,
        Boundedness::Unbounded
    );
    assert_eq!(
        prepare(unbounded, "batch").unwrap_err().code,
        ErrorCode::Validation
    );
    for options in [
        "'scan.startup.mode'='earliest-offset','scan.bounded.mode'='latest-offset'",
        "'scan.startup.mode'='specific-offsets','scan.startup.specific-offsets'='partition:0,offset:3','scan.bounded.mode'='specific-offsets','scan.bounded.specific-offsets'='partition:0,offset:8'",
    ] {
        assert_eq!(
            prepare(options, "batch").unwrap().boundedness,
            Boundedness::Bounded
        );
    }
}
#[test]
fn kafka_rejects_unknown_and_contradictory_properties_before_io() {
    for options in [
        "'scan.startup.mode'='earliest-offset','properties.enable.auto.commit'='true'",
        "'scan.startup.mode'='earliest-offset','scan.startup.specific-offsets'='partition:0,offset:1'",
        "'scan.startup.mode'='specific-offsets','scan.startup.specific-offsets'='partition:0,offset:1;partition:0,offset:2'",
        "'scan.startup.mode'='specific-offsets','scan.startup.specific-offsets'='partition:0,offset:-1'",
        "'scan.startup.mode'='group-offsets'",
        "'scan.startup.mode'='earliest-offset','properties.isolation.level'='invalid'",
    ] {
        assert!(prepare(options, "streaming").is_err(), "{options}");
    }
}

fn sink_plan(settings: &str, options: &str, query: &str) -> Result<PhysicalPlan> {
    let mut session = Session::default();
    let sql = format!(
        "{settings} CREATE TABLE output(id BIGINT) WITH ('connector'='kafka','topic'='out','properties.bootstrap.servers'='localhost:9092','format'='json'{options}); INSERT INTO output {query}"
    );
    for statement in FlinkSqlFrontend.parse(&sql)? {
        if let Prepared::Plan(plan) = session.prepare(statement)? {
            return Ok(plan);
        }
    }
    panic!("no sink plan")
}
#[test]
fn kafka_sink_table_does_not_require_a_source_group_id() {
    let plan = sink_plan("SET 'execution.runtime-mode'='batch';", "", "SELECT 1").unwrap();
    assert_eq!(plan.sink.unwrap().name, "output");
}
#[test]
fn kafka_exactly_once_requires_durable_epoch_configuration() {
    let tx = ",'sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume','lume.kafka.commit-marker-topic'='lume-commits'";
    assert!(
        sink_plan("", tx, "SELECT 1")
            .unwrap_err()
            .message
            .contains("checkpointing.interval")
    );
    sink_plan(
        "SET 'execution.checkpointing.interval'='1 s';",
        tx,
        "SELECT 1",
    )
    .unwrap();
    sink_plan("SET 'execution.runtime-mode'='batch';", tx, "SELECT 1").unwrap();
    assert!(
        sink_plan(
            "SET 'execution.runtime-mode'='batch';",
            ",'sink.delivery-guarantee'='exactly-once','sink.transactional-id-prefix'='lume'",
            "SELECT 1"
        )
        .is_err()
    );
}
#[test]
fn kafka_json_sink_rejects_updating_relations_and_unrelated_transaction_settings() {
    assert!(
        sink_plan("", "", "SELECT SUM(v) FROM (VALUES (1),(2)) AS t(v)")
            .unwrap_err()
            .message
            .contains("append-only")
    );
    assert!(sink_plan("", ",'sink.transactional-id-prefix'='unused'", "SELECT 1").is_err());
}
