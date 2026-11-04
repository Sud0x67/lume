use lume_core::*;
#[test]
fn operation_lifecycle_keeps_acknowledgement_distinct_from_completion() {
    assert!(!OperationState::Accepted.terminal());
    assert!(!OperationState::Running.terminal());
    // A process can disappear after accepting an effect but before observing
    // its start. Recovery must preserve that uncertainty without inventing a
    // Running observation or silently resubmitting the request.
    assert!(
        OperationState::Accepted
            .transition(OperationState::RecoveryRequired)
            .is_ok()
    );
    for terminal in [
        OperationState::Succeeded,
        OperationState::Failed,
        OperationState::Cancelled,
        OperationState::Superseded,
        OperationState::RecoveryRequired,
    ] {
        assert_eq!(
            OperationState::Running.transition(terminal).unwrap(),
            terminal
        );
        assert!(terminal.terminal());
        assert!(terminal.transition(OperationState::Running).is_err());
    }
}
