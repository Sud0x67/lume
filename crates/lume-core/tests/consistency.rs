use lume_core::*;
#[test]
fn commit_requires_every_participant_and_cannot_be_aborted_after_decision() {
    let mut checkpoint = Checkpoint::new(7, 3).unwrap();
    checkpoint.acknowledge(0).unwrap();
    checkpoint.acknowledge(0).unwrap();
    assert_eq!(checkpoint.acknowledgements.len(), 1);
    assert!(checkpoint.commit_decided().is_err());
    checkpoint.acknowledge(2).unwrap();
    assert!(checkpoint.complete().is_err());
    checkpoint.acknowledge(1).unwrap();
    assert_eq!(checkpoint.phase, CheckpointPhase::Prepared);
    checkpoint.commit_decided().unwrap();
    assert!(checkpoint.abort().is_err());
    checkpoint.complete().unwrap();
    assert_eq!(checkpoint.phase, CheckpointPhase::Completed);
    assert!(checkpoint.abort().is_err());
}
#[test]
fn invalid_participant_and_terminal_job_transitions_are_rejected() {
    assert!(Checkpoint::new(1, 0).is_err());
    let mut checkpoint = Checkpoint::new(1, 1).unwrap();
    assert!(checkpoint.acknowledge(1).is_err());
    checkpoint.abort().unwrap();
    assert!(checkpoint.acknowledge(0).is_err());
    let state = JobState::Created
        .transition(JobState::Deploying)
        .unwrap()
        .transition(JobState::Running)
        .unwrap()
        .transition(JobState::Cancelling)
        .unwrap()
        .transition(JobState::Cancelled)
        .unwrap();
    assert!(state.terminal());
    assert!(state.transition(JobState::Running).is_err());
}
