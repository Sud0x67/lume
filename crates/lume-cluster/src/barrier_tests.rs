use super::*;
use crate::{channel::Binding, client::Http};
use std::sync::Arc;
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn held() -> RemoteInput3 {
    let binding = Binding {
        job_id: "j".into(),
        edge_id: "e".into(),
        coordinator_id: "owner".into(),
        producer_instance: "p".into(),
        producer_attempt: "pa".into(),
        consumer_instance: "c".into(),
        consumer_attempt: "ca".into(),
    };
    let inner = RemoteInput::new(
        Http::new().unwrap(),
        "http://127.0.0.1:9".into(),
        binding,
        vec![],
        Arc::new(Control),
    );
    let mut input = RemoteInput3::new(inner);
    input
        .gate
        .accept(
            0,
            &InputEvent {
                sequence: 1,
                record_position: 40,
                rows: 0,
                batch_last: true,
                watermark: None,
                kind: InputEventKind::Ready,
            },
        )
        .unwrap();
    let command = SnapshotCommand {
        kind: SnapshotKind::Savepoint,
        correlation_id: Some("operation-a".into()),
    };
    let mark = RemoteInput3::mark(1, &command).unwrap();
    input
        .gate
        .accept(
            0,
            &InputEvent {
                sequence: 2,
                record_position: 40,
                rows: 0,
                batch_last: true,
                watermark: None,
                kind: InputEventKind::Barrier(mark.clone()),
            },
        )
        .unwrap();
    input.pending = Some(command.clone());
    input.held = Some((command, mark));
    input.inner.state = Some(SourceState {
        offset: 40,
        files: vec![],
        kafka: None,
    });
    input.inner.ack = 2;
    input
}
#[test]
fn wrong_snapshot_completion_cannot_ack_or_release_the_held_source() {
    let mut input = held();
    let expected = input.snapshot_command().unwrap();
    assert!(input.snapshot_command().is_none());
    for wrong in [
        SnapshotCommand {
            kind: SnapshotKind::Stop,
            ..expected.clone()
        },
        SnapshotCommand {
            correlation_id: Some("other".into()),
            ..expected.clone()
        },
    ] {
        let before = input.gate.clone();
        let error = input.snapshot_completed(&wrong).unwrap_err();
        assert_eq!(error.code, ErrorCode::Validation);
        assert_eq!(input.gate, before);
        assert_eq!(input.inner.ack, 2);
        assert!(input.held.is_some());
    }
    assert_eq!(input.poll().err().unwrap().code, ErrorCode::Validation);
}
#[test]
fn nonterminal_source_snapshot_must_match_both_kind_and_aligned_row_position() {
    let mut input = held();
    assert_eq!(
        input.snapshot_cut(SnapshotKind::Savepoint).unwrap().offset,
        40
    );
    assert!(input.snapshot_cut(SnapshotKind::Checkpoint).is_err());
    input.inner.state.as_mut().unwrap().offset = 41;
    assert!(input.snapshot_cut(SnapshotKind::Savepoint).is_err());
    assert!(
        RemoteInput3::mark(
            1,
            &SnapshotCommand {
                kind: SnapshotKind::Final,
                correlation_id: None
            }
        )
        .is_err()
    );
}
