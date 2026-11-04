use lume_core::*;
#[test]
fn versioned_hash_routing_has_stable_typed_golden_vectors_and_rejects_invalid_keys() {
    let mut routing = HashPartitioning {
        partitions: 7,
        keys: vec![0],
        version: 1,
    };
    for (value, expected) in [
        (Value::Null, 0),
        (Value::Int(-7), 5),
        (Value::String("用户🦀".into()), 2),
        (Value::Decimal(120, 2), 6),
    ] {
        assert_eq!(routing.partition(&[value]).unwrap(), expected);
    }
    routing.keys = vec![0, 1];
    assert_eq!(
        routing
            .partition(&[Value::Int(1), Value::String("x".into())])
            .unwrap(),
        6
    );
    let schema = vec![Field {
        name: "key".into(),
        data_type: LogicalType::Int64,
        nullable: true,
        computed: None,
    }];
    assert!(routing.validate(&schema).is_err());
    routing.keys = vec![0, 0];
    assert!(routing.validate(&schema).is_err());
    routing.keys = vec![0];
    routing.version = 2;
    assert!(routing.validate(&schema).is_err());
    routing.version = 1;
    routing.partitions = 1;
    assert!(routing.partition(&[Value::Int(1)]).is_err());
}
