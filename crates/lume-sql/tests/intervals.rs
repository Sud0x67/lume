use lume_application::SqlFrontend;
use lume_core::*;
use lume_sql::FlinkSqlFrontend;

fn window(interval: &str) -> Result<i64> {
    let statements = FlinkSqlFrontend.parse(&format!(
        "SELECT * FROM TABLE(TUMBLE(TABLE s,DESCRIPTOR(ts),INTERVAL {interval}))"
    ))?;
    let Statement::Query(query) = &statements[0] else {
        panic!("expected query")
    };
    let Some(Relation::Window { size_ms, .. }) = &query.from else {
        panic!("expected window")
    };
    Ok(*size_ms)
}

#[test]
fn fractional_seconds_and_compound_fields_normalize_exactly_to_milliseconds() {
    for (literal, ms) in [
        ("'1.234567' SECOND", 1234),
        ("'0.000999' SECOND", 0),
        ("'0.123456789' SECOND(2,9)", 123),
        ("'1 2:3:4.567' DAY TO SECOND", 93_784_567),
        ("'1 02:03:04.5678' DAY(3) TO SECOND(4)", 93_784_567),
        ("'2 03' DAY TO HOUR", 183_600_000),
        ("'2 03:04' DAY TO MINUTE", 183_840_000),
        ("'25:59' HOUR TO MINUTE", 93_540_000),
        ("'25:59:59.123' HOUR TO SECOND", 93_599_123),
        ("'1:02.500' MINUTE TO SECOND", 62_500),
        ("'1' DAYS", 86_400_000),
        ("'1' HOURS", 3_600_000),
        ("'1' MINUTES", 60_000),
        ("'1.25' SECONDS", 1250),
    ] {
        // The parser also checks positive window size; sub-millisecond positive
        // intervals normalize to zero and are rejected by the window contract.
        if ms == 0 {
            assert_eq!(window(literal).unwrap_err().code, ErrorCode::Validation);
        } else {
            assert_eq!(window(literal).unwrap(), ms, "{literal}");
        }
    }
}

#[test]
fn signed_offsets_combine_external_and_literal_signs_after_truncation() {
    for (literal, ms) in [
        ("'-1.234567' SECOND", -1234),
        ("- '-1.234567' SECOND", 1234),
        ("+ '-0.9999' SECOND", -999),
        ("- '+1:02.500' MINUTE TO SECOND", -62_500),
        ("'  +1.5  ' SECOND", 1500),
    ] {
        let sql = format!(
            "SELECT * FROM CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '1' SECOND,INTERVAL '10' SECOND,INTERVAL {literal})"
        );
        let statements = FlinkSqlFrontend.parse(&sql).unwrap();
        let Statement::Query(query) = &statements[0] else {
            panic!()
        };
        assert!(
            matches!(&query.from,Some(Relation::Window{offset_ms,..}) if *offset_ms==ms),
            "{literal}"
        );
    }
}

#[test]
fn qualifier_precision_and_component_ranges_are_validated_before_execution() {
    for literal in [
        "'100' SECOND",
        "'000100' SECOND(2)",
        "'1' SECOND(0)",
        "'0.125' SECOND(0)",
        "'1' SECOND(2,0)",
        "'1.23' SECOND(2,1)",
        "'1.0000001' SECOND",
        "'1.' SECOND",
        "'.5' SECOND",
        "'1.2' MINUTE",
        "'1 24' DAY TO HOUR",
        "'1 23:60' DAY TO MINUTE",
        "'1:60' MINUTE TO SECOND",
        "'1:000' HOUR TO MINUTE",
        "'1  2' DAY TO HOUR",
        "'1\t2' DAY TO HOUR",
        "'- 1.5' SECOND",
        "'1' SECOND TO SECOND",
        "'1' HOUR TO DAY",
        "'1' DAY TO MILLISECOND",
        "'1' HOUR(2,3)",
        "'2147483648' SECOND(10)",
        "'9223372036854775808' MILLISECOND",
        "'1' `SECOND`",
        "'1e3' SECOND",
        "'NaN' SECOND",
        "'1' DAY TO HOUR(2)",
    ] {
        let error = window(literal).unwrap_err();
        assert!(error.span.is_some(), "{literal}: {error:?}");
    }
    assert_eq!(window("'100' SECOND(3)").unwrap(), 100_000);
    assert_eq!(window("'1000' SECOND(4)").unwrap(), 1_000_000);
    assert_eq!(window("'1' SECOND(11)").unwrap(), 1000);
    assert_eq!(window("'1.1234567890' SECOND(2,10)").unwrap(), 1123);
    assert_eq!(
        window("'2147483647' SECOND(10)").unwrap(),
        2_147_483_647_000
    );
    assert_eq!(window("'00000000000000000001' SECOND(2)").unwrap(), 1000);
}

#[test]
fn watermark_and_named_window_parameters_share_the_interval_frontend() {
    let sql = "CREATE TABLE s(ts TIMESTAMP(3),WATERMARK FOR ts AS ts-INTERVAL '0:01.9999' MINUTE TO SECOND) WITH ('connector'='datagen');SELECT * FROM TABLE(CUMULATE(DATA=>TABLE s,TIMECOL=>DESCRIPTOR(ts),STEP=>INTERVAL '0.5' SECOND,SIZE=>INTERVAL '0:02.000' MINUTE TO SECOND,`OFFSET`=>INTERVAL - '0.250' SECOND))";
    let statements = FlinkSqlFrontend.parse(sql).unwrap();
    let Statement::CreateTable { table, .. } = &statements[0] else {
        panic!()
    };
    assert_eq!(table.watermark.as_ref().unwrap().delay_ms, 1999);
    let Statement::Query(query) = &statements[1] else {
        panic!()
    };
    assert!(matches!(
        &query.from,
        Some(Relation::Window {
            size_ms: 2000,
            kind: WindowKind::Cumulate { step_ms: 500 },
            offset_ms: -250,
            ..
        })
    ));
}

#[test]
fn native_millisecond_extension_keeps_its_integer_range_and_errors_point_to_the_literal() {
    assert_eq!(
        window("'9223372036854775807' MILLISECOND").unwrap(),
        i64::MAX
    );
    let error=FlinkSqlFrontend.parse("SELECT 1;\nSELECT * FROM CUMULATE(TABLE s,DESCRIPTOR(ts),INTERVAL '1.2345678' SECOND,INTERVAL '2' SECOND)").unwrap_err();
    let span = error.span.unwrap();
    assert_eq!(span.line, 2);
    assert_eq!(span.column, 47);
}
