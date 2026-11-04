use lume_application::SqlFrontend;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;
#[test]
fn comments_quotes_and_semicolons() {
    let s=FlinkSqlFrontend.parse("-- 中文\nSET 'table.local-time-zone'='UTC';/* block ; */ SELECT 'a;b', 'it''s', `含;义` FROM `table`;").unwrap();
    assert_eq!(s.len(), 2);
}
#[test]
fn malformed_input_has_position() {
    let err = FlinkSqlFrontend
        .parse("SELECT 1;\nSELECT ('unterminated")
        .unwrap_err();
    assert_eq!(err.span.unwrap().line, 2);
}
#[test]
fn watermark_and_statement_set() {
    let sql = "CREATE TABLE t(id BIGINT NOT NULL, ts TIMESTAMP(3), PRIMARY KEY(id) NOT ENFORCED, WATERMARK FOR ts AS ts - INTERVAL '5' SECOND) WITH ('connector'='datagen'); EXECUTE STATEMENT SET BEGIN INSERT INTO a SELECT * FROM t; INSERT INTO b SELECT * FROM t; END;";
    let statements = FlinkSqlFrontend.parse(sql).unwrap();
    assert_eq!(statements.len(), 2);
    assert!(matches!(&statements[1],Statement::StatementSet(s) if s.len()==2));
}
