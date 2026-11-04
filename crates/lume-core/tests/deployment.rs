use lume_core::*;
#[test]
fn reservation_checks_slots_bytes_and_retained_admissions_without_overflow() {
    let capacity = WorkerCapacity {
        slots: 2,
        memory_bytes: 100,
        admission_limit: 3,
    };
    assert!(capacity.admit(WorkerLoad::default(), 80, 20).is_ok());
    assert_eq!(
        capacity
            .admit(
                WorkerLoad {
                    active_tasks: 1,
                    reserved_bytes: 61,
                    retained_admissions: 1
                },
                30,
                10
            )
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(
        capacity
            .admit(
                WorkerLoad {
                    active_tasks: 2,
                    ..Default::default()
                },
                1,
                0
            )
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(
        capacity
            .admit(
                WorkerLoad {
                    retained_admissions: 3,
                    ..Default::default()
                },
                1,
                0
            )
            .unwrap_err()
            .code,
        ErrorCode::ResourceExhausted
    );
    assert_eq!(
        capacity
            .admit(WorkerLoad::default(), u64::MAX, 1)
            .unwrap_err()
            .code,
        ErrorCode::Validation
    );
    assert_eq!(
        capacity
            .admit(WorkerLoad::default(), 0, 1)
            .unwrap_err()
            .code,
        ErrorCode::Validation
    );
}
