use lume_core::*;
fn plan() -> PhysicalPlan {
    PhysicalPlan {
        mode: ExecutionMode::Batch,
        source: SourcePlan::Singleton,
        input_schema: vec![],
        window: None,
        projection: vec![],
        filter: None,
        group_by: vec![],
        having: None,
        order_by: vec![],
        limit: None,
        distinct: false,
        output_schema: vec![],
        sink: None,
        nodes: vec![],
        boundedness: Boundedness::Bounded,
        changelog: ChangelogMode::Append,
        aggregate: false,
    }
}
#[test]
fn consumer_requires_seal_and_retries_preserve_or_invalidate_the_partition() {
    let mut s = BatchSchedule::new(&plan(), 2).unwrap();
    assert!(s.consume().is_err());
    s.produce().unwrap();
    assert!(s.consume().is_err());
    s.seal().unwrap();
    s.consume().unwrap();
    s.retry(true).unwrap();
    assert_eq!(s.phase, BatchPhase::Sealed);
    assert_eq!(s.generation, 1);
    s.consume().unwrap();
    s.retry(false).unwrap();
    assert_eq!(s.phase, BatchPhase::Pending);
    s.produce().unwrap();
    assert_eq!(s.generation, 2);
    s.seal().unwrap();
    s.consume().unwrap();
    s.complete().unwrap();
    assert!(s.retry(true).is_err());
    assert_eq!(s.phase, BatchPhase::Completed);
}
#[test]
fn streaming_or_unbounded_batch_cannot_use_blocking_scheduler() {
    let mut p = plan();
    p.mode = ExecutionMode::Streaming;
    assert!(BatchSchedule::new(&p, 2).is_err());
    p.mode = ExecutionMode::Batch;
    p.boundedness = Boundedness::Unbounded;
    assert!(BatchSchedule::new(&p, 2).is_err());
    let mut s = BatchSchedule::new(&plan(), 0).unwrap();
    s.produce().unwrap();
    assert!(s.retry(false).is_err());
    assert_eq!(s.phase, BatchPhase::Failed);
}
#[test]
fn durable_schedule_preserves_retry_budget_and_rejects_impossible_counters() {
    let mut s = BatchSchedule::recover(&plan(), BatchPhase::Consuming, 2, 2, 2).unwrap();
    assert!(s.retry(true).is_err());
    assert_eq!(s.phase, BatchPhase::Failed);
    assert_eq!(s.retry_limit(), 2);
    for (phase, generation, retries, limit) in [
        (BatchPhase::Sealed, 0, 0, 2),
        (BatchPhase::Pending, 0, 1, 2),
        (BatchPhase::Pending, 1, 0, 2),
        (BatchPhase::Consuming, 4, 1, 2),
        (BatchPhase::Pending, 1, 3, 2),
        (BatchPhase::Failed, 1, 0, 2),
    ] {
        assert!(BatchSchedule::recover(&plan(), phase, generation, retries, limit).is_err());
    }
}
