use lume_core::*;

fn event(sequence: u64, position: u64, watermark: Option<i64>, kind: InputEventKind) -> InputEvent {
    InputEvent {
        sequence,
        record_position: position,
        rows: if matches!(kind, InputEventKind::Data) {
            1
        } else {
            0
        },
        batch_last: true,
        watermark,
        kind,
    }
}
fn mark(epoch: u64) -> InputBarrier {
    InputBarrier {
        epoch,
        purpose: BarrierPurpose::Savepoint,
        correlation_id: Some(format!("save-{epoch}")),
    }
}
fn ready(gate: &mut InputGate, channel: u32) {
    gate.accept(channel, &event(1, 0, None, InputEventKind::Ready))
        .unwrap();
}

#[test]
fn declared_global_round_resumes_the_decided_floor_and_rejects_first_source_mismatches() {
    let mut gate = InputGate::resume(&[0, 1], 41).unwrap();
    let expected = mark(42);
    let before = gate.clone();
    assert!(gate.expect_barrier(&expected).is_err());
    assert_eq!(gate, before);
    ready(&mut gate, 0);
    ready(&mut gate, 1);
    for epoch in [0, 1, 41, 43] {
        let before = gate.clone();
        assert!(gate.expect_barrier(&mark(epoch)).is_err());
        assert_eq!(gate, before);
    }
    gate.expect_barrier(&expected).unwrap();
    gate.expect_barrier(&expected).unwrap();
    assert!(gate.can_poll(0) && gate.can_poll(1));
    for wrong in [
        mark(1),
        InputBarrier {
            purpose: BarrierPurpose::Stop,
            ..expected.clone()
        },
        InputBarrier {
            correlation_id: Some("another-operation".into()),
            ..expected.clone()
        },
    ] {
        rejected(
            &mut gate,
            0,
            event(2, 0, None, InputEventKind::Barrier(wrong)),
        );
    }
    gate.accept(
        0,
        &event(2, 0, None, InputEventKind::Barrier(expected.clone())),
    )
    .unwrap();
    assert!(!gate.can_poll(0) && gate.can_poll(1));
    assert!(!gate.aligned());
    gate.accept(1, &event(2, 1, None, InputEventKind::Data))
        .unwrap();
    gate.accept(1, &event(3, 1, None, InputEventKind::End))
        .unwrap();
    let cut = gate.aligned_cut().unwrap();
    assert_eq!(cut.barrier, expected);
    assert_eq!(
        cut.inputs
            .iter()
            .map(|i| i.record_position)
            .collect::<Vec<_>>(),
        [0, 1]
    );
    gate.complete(&expected).unwrap();
    assert_eq!(gate.next_epoch().unwrap(), 43);
    assert!(gate.expect_barrier(&expected).is_err());
}

#[test]
fn global_round_can_be_declared_during_a_fragment_but_never_splits_that_batch() {
    let mut gate = InputGate::resume(&[0], 5).unwrap();
    ready(&mut gate, 0);
    let mut fragment = event(2, 2, None, InputEventKind::Data);
    fragment.batch_last = false;
    gate.accept(0, &fragment).unwrap();
    gate.expect_barrier(&mark(6)).unwrap();
    rejected(
        &mut gate,
        0,
        event(3, 2, None, InputEventKind::Barrier(mark(6))),
    );
    gate.accept(0, &event(3, 2, None, InputEventKind::Data))
        .unwrap();
    gate.accept(0, &event(4, 2, None, InputEventKind::Barrier(mark(6))))
        .unwrap();
    gate.complete(&mark(6)).unwrap();
    gate.expect_barrier(&mark(7)).unwrap();
    gate.fail();
    let before = gate.clone();
    assert!(gate.expect_barrier(&mark(7)).is_err());
    assert_eq!(gate, before);
    let exhausted = InputGate::resume(&[0], u64::MAX).unwrap();
    assert!(exhausted.next_epoch().is_err());
}
fn rejected(gate: &mut InputGate, channel: u32, event: InputEvent) {
    let before = gate.clone();
    assert!(gate.accept(channel, &event).is_err());
    assert_eq!(*gate, before);
}

#[test]
fn every_source_ready_precedes_data_and_initial_cut_preserves_separate_positions() {
    let mut gate = InputGate::new(&[9, 2]).unwrap();
    rejected(&mut gate, 2, event(1, 0, None, InputEventKind::Data));
    gate.accept(9, &event(1, 40, None, InputEventKind::Ready))
        .unwrap();
    assert!(!gate.can_poll(9));
    assert!(gate.can_poll(2));
    assert!(gate.initial_cut().is_err());
    rejected(&mut gate, 9, event(2, 41, Some(10), InputEventKind::Data));
    ready(&mut gate, 2);
    assert!(gate.initialized());
    let cut = gate.initial_cut().unwrap();
    assert_eq!(
        cut.iter()
            .map(|c| (c.channel, c.record_position))
            .collect::<Vec<_>>(),
        vec![(2, 0), (9, 40)]
    );
    gate.accept(2, &event(2, 1, Some(10), InputEventKind::Data))
        .unwrap();
    assert!(gate.initial_cut().is_err());
    rejected(&mut gate, 9, event(2, 40, None, InputEventKind::Ready));
}

#[test]
fn partial_batches_cannot_be_split_by_progress_eof_or_barriers_and_errors_are_atomic() {
    let mut gate = InputGate::new(&[0]).unwrap();
    ready(&mut gate, 0);
    let mut fragment = event(2, 20, Some(100), InputEventKind::Data);
    fragment.rows = 10;
    fragment.batch_last = false;
    gate.accept(0, &fragment).unwrap();
    assert_eq!(gate.progress().watermark, None);
    assert!(!gate.at_batch_boundary());
    for kind in [
        InputEventKind::Progress,
        InputEventKind::Idle,
        InputEventKind::End,
        InputEventKind::Barrier(mark(1)),
    ] {
        rejected(&mut gate, 0, event(3, 20, Some(100), kind));
    }
    let mut last = event(3, 20, Some(100), InputEventKind::Data);
    last.rows = 10;
    gate.accept(0, &last).unwrap();
    assert_eq!(gate.progress().watermark, Some(100));
    rejected(&mut gate, 0, event(4, 19, None, InputEventKind::Progress));
    rejected(&mut gate, 1, event(1, 0, None, InputEventKind::Ready));
    rejected(&mut gate, 0, event(3, 20, None, InputEventKind::Progress));
    gate.accept(0, &event(4, 20, None, InputEventKind::Barrier(mark(1))))
        .unwrap();
    assert!(!gate.can_poll(0));
    rejected(&mut gate, 0, event(5, 21, None, InputEventKind::Data));
    assert_eq!(gate.aligned_cut().unwrap().inputs[0].record_position, 20);
}

#[test]
fn watermarks_use_active_minimum_idle_reactivation_does_not_regress_and_idle_still_aligns() {
    let mut gate = InputGate::new(&[0, 1]).unwrap();
    ready(&mut gate, 0);
    ready(&mut gate, 1);
    gate.accept(0, &event(2, 1, Some(100), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, None);
    gate.accept(1, &event(2, 1, Some(20), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(20));
    gate.accept(1, &event(3, 1, None, InputEventKind::Idle))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(100));
    gate.accept(0, &event(3, 1, None, InputEventKind::Barrier(mark(1))))
        .unwrap();
    assert!(!gate.aligned());
    assert!(gate.can_poll(1));
    gate.accept(1, &event(4, 1, None, InputEventKind::Barrier(mark(1))))
        .unwrap();
    assert!(gate.aligned());
    gate.complete(&mark(1)).unwrap();
    gate.accept(1, &event(5, 2, Some(30), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(100));
    gate.accept(0, &event(4, 1, None, InputEventKind::Idle))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(100));
    gate.accept(1, &event(6, 2, None, InputEventKind::Idle))
        .unwrap();
    assert!(gate.progress().idle);
    assert!(!gate.progress().ended);
    gate.accept(1, &event(7, 3, Some(120), InputEventKind::Data))
        .unwrap();
    assert!(!gate.progress().idle);
    assert_eq!(gate.progress().watermark, Some(120));
}

#[test]
fn completion_matches_epoch_purpose_and_correlation_and_cannot_release_partial_alignment() {
    let mut gate = InputGate::new(&[0, 1]).unwrap();
    ready(&mut gate, 0);
    ready(&mut gate, 1);
    gate.accept(0, &event(2, 0, None, InputEventKind::Barrier(mark(4))))
        .unwrap();
    let before = gate.clone();
    assert!(gate.complete(&mark(4)).is_err());
    assert_eq!(gate, before);
    for bad in [
        mark(3),
        mark(5),
        InputBarrier {
            purpose: BarrierPurpose::Stop,
            ..mark(4)
        },
        InputBarrier {
            correlation_id: Some("wrong".into()),
            ..mark(4)
        },
    ] {
        rejected(
            &mut gate,
            1,
            event(2, 0, None, InputEventKind::Barrier(bad)),
        );
    }
    gate.accept(1, &event(2, 0, None, InputEventKind::Barrier(mark(4))))
        .unwrap();
    for bad in [
        mark(3),
        mark(5),
        InputBarrier {
            purpose: BarrierPurpose::Stop,
            ..mark(4)
        },
    ] {
        let before = gate.clone();
        assert!(gate.complete(&bad).is_err());
        assert_eq!(gate, before);
    }
    gate.complete(&mark(4)).unwrap();
    assert!(gate.can_poll(0));
    assert_eq!(gate.next_epoch().unwrap(), 5);
    rejected(
        &mut gate,
        0,
        event(3, 0, None, InputEventKind::Barrier(mark(4))),
    );
    gate.accept(0, &event(3, 0, None, InputEventKind::Barrier(mark(5))))
        .unwrap();
}

#[test]
fn all_three_input_interleavings_preserve_one_cut_and_wait_for_all_eof() {
    let mut traces = [
        vec![
            event(2, 10, Some(100), InputEventKind::Data),
            event(3, 10, None, InputEventKind::Barrier(mark(1))),
            event(4, 20, Some(200), InputEventKind::Data),
            event(5, 20, None, InputEventKind::End),
        ],
        vec![
            event(2, 7, Some(50), InputEventKind::Data),
            event(3, 7, None, InputEventKind::End),
        ],
        vec![
            event(2, 0, None, InputEventKind::Idle),
            event(3, 0, None, InputEventKind::Barrier(mark(1))),
            event(4, 5, Some(80), InputEventKind::Data),
            event(5, 5, None, InputEventKind::End),
        ],
    ];
    traces[0][0].rows = 10;
    traces[0][2].rows = 10;
    traces[1][0].rows = 7;
    traces[2][2].rows = 5;
    fn visit(
        mut gate: InputGate,
        positions: [usize; 3],
        traces: &[Vec<InputEvent>; 3],
        completed: bool,
    ) -> u64 {
        let mut completed = completed;
        if gate.aligned() {
            let cut = gate.aligned_cut().unwrap();
            assert_eq!(
                cut.inputs
                    .iter()
                    .map(|c| c.record_position)
                    .collect::<Vec<_>>(),
                vec![10, 7, 0]
            );
            assert!(cut.inputs[1].ended);
            assert!(!completed);
            gate.complete(&mark(1)).unwrap();
            completed = true;
        }
        if positions
            .iter()
            .enumerate()
            .all(|(i, n)| *n == traces[i].len())
        {
            assert!(gate.progress().ended);
            assert!(completed);
            return 1;
        }
        assert!(!gate.progress().ended);
        let mut paths = 0;
        for i in 0..3 {
            if positions[i] < traces[i].len() && gate.can_poll(i as u32) {
                let mut next = gate.clone();
                let previous = next.progress().watermark;
                next.accept(i as u32, &traces[i][positions[i]]).unwrap();
                if let (Some(a), Some(b)) = (previous, next.progress().watermark) {
                    assert!(b >= a);
                }
                let mut indices = positions;
                indices[i] += 1;
                paths += visit(next, indices, traces, completed);
            }
        }
        assert!(paths > 0, "no runnable input before EOF");
        paths
    }
    let mut gate = InputGate::new(&[0, 1, 2]).unwrap();
    for c in 0..3 {
        ready(&mut gate, c);
    }
    let paths = visit(gate, [0; 3], &traces, false);
    eprintln!("verified {paths} FIFO interleavings of three inputs");
    assert!(paths > 100);
}

#[test]
fn every_delivered_row_belongs_to_one_closed_source_batch_and_control_cannot_skip_rows() {
    let mut gate = InputGate::new(&[0]).unwrap();
    ready(&mut gate, 0);
    for kind in [
        InputEventKind::Progress,
        InputEventKind::End,
        InputEventKind::Barrier(mark(1)),
    ] {
        rejected(&mut gate, 0, event(2, 10, None, kind));
    }
    rejected(&mut gate, 0, event(2, 10, None, InputEventKind::Data));
    let mut first = event(2, 10, None, InputEventKind::Data);
    first.rows = 4;
    first.batch_last = false;
    gate.accept(0, &first).unwrap();
    let mut moved = event(3, 11, None, InputEventKind::Data);
    moved.rows = 7;
    rejected(&mut gate, 0, moved);
    let mut short = event(3, 10, None, InputEventKind::Data);
    short.rows = 5;
    rejected(&mut gate, 0, short);
    let mut last = event(3, 10, None, InputEventKind::Data);
    last.rows = 6;
    gate.accept(0, &last).unwrap();
    let mut nondata = event(4, 10, None, InputEventKind::Progress);
    nondata.rows = 1;
    rejected(&mut gate, 0, nondata);
    gate.accept(0, &event(4, 10, None, InputEventKind::Barrier(mark(1))))
        .unwrap();
    assert_eq!(gate.aligned_cut().unwrap().inputs[0].record_position, 10);
}

#[test]
fn failed_attempt_is_frozen_and_topology_and_barrier_metadata_are_bounded() {
    assert!(InputGate::new(&[]).is_err());
    assert!(InputGate::new(&[1, 1]).is_err());
    assert!(InputGate::new(&(0..4097).collect::<Vec<_>>()).is_err());
    let mut gate = InputGate::new(&[0]).unwrap();
    ready(&mut gate, 0);
    for bad in [
        mark(0),
        InputBarrier {
            correlation_id: Some(String::new()),
            ..mark(1)
        },
        InputBarrier {
            correlation_id: Some("x".repeat(257)),
            ..mark(1)
        },
    ] {
        rejected(
            &mut gate,
            0,
            event(2, 0, None, InputEventKind::Barrier(bad)),
        );
    }
    gate.accept(
        0,
        &event(2, 0, None, InputEventKind::Barrier(mark(u64::MAX))),
    )
    .unwrap();
    assert!(gate.next_epoch().is_err());
    gate.fail();
    assert!(!gate.can_poll(0));
    assert!(gate.aligned_cut().is_err());
    assert!(gate.complete(&mark(u64::MAX)).is_err());
    rejected(&mut gate, 0, event(3, 0, None, InputEventKind::Data));
}

#[test]
fn ended_inputs_stop_blocking_but_final_progress_does_not_invent_a_maximum_timestamp() {
    let mut gate = InputGate::new(&[0, 1]).unwrap();
    ready(&mut gate, 0);
    ready(&mut gate, 1);
    gate.accept(0, &event(2, 0, None, InputEventKind::End))
        .unwrap();
    assert!(!gate.progress().ended);
    assert!(!gate.can_poll(0));
    gate.accept(1, &event(2, 1, Some(i64::MAX - 1), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(i64::MAX - 1));
    gate.accept(1, &event(3, 1, None, InputEventKind::End))
        .unwrap();
    assert!(gate.progress().ended);
    assert!(!gate.progress().idle);
    assert_eq!(gate.progress().watermark, Some(i64::MAX - 1));
    rejected(&mut gate, 0, event(3, 1, None, InputEventKind::Data));
}

#[test]
fn all_idle_flushes_the_maximum_and_a_resuming_lagging_channel_catches_up_before_blocking_progress()
{
    let mut gate = InputGate::new(&[0, 1]).unwrap();
    ready(&mut gate, 0);
    ready(&mut gate, 1);
    gate.accept(0, &event(2, 1, Some(50), InputEventKind::Data))
        .unwrap();
    gate.accept(1, &event(2, 1, Some(100), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(50));
    gate.accept(1, &event(3, 1, None, InputEventKind::Idle))
        .unwrap();
    gate.accept(0, &event(3, 1, None, InputEventKind::Idle))
        .unwrap();
    assert!(gate.progress().idle);
    assert_eq!(gate.progress().watermark, Some(100));
    gate.accept(0, &event(4, 2, Some(60), InputEventKind::Data))
        .unwrap();
    assert!(!gate.progress().idle);
    assert_eq!(gate.progress().watermark, Some(100));
    gate.accept(1, &event(4, 2, Some(200), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(200));
    gate.accept(0, &event(5, 3, Some(210), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(200));
    gate.accept(1, &event(5, 3, Some(300), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(210));
}

#[test]
fn an_unaligned_last_active_input_does_not_flush_a_former_idle_input_on_becoming_idle() {
    let mut gate = InputGate::new(&[0, 1, 2]).unwrap();
    for c in 0..3 {
        ready(&mut gate, c);
    }
    for (c, w) in [(0, 10), (1, 100), (2, 20)] {
        gate.accept(c, &event(2, 1, Some(w), InputEventKind::Data))
            .unwrap();
    }
    gate.accept(1, &event(3, 1, None, InputEventKind::Idle))
        .unwrap();
    gate.accept(0, &event(3, 1, None, InputEventKind::Idle))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(20));
    gate.accept(0, &event(4, 2, Some(15), InputEventKind::Data))
        .unwrap();
    gate.accept(2, &event(3, 2, Some(30), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(30));
    gate.accept(2, &event(4, 2, None, InputEventKind::Idle))
        .unwrap();
    gate.accept(0, &event(5, 2, None, InputEventKind::Idle))
        .unwrap();
    assert!(gate.progress().idle);
    assert_eq!(gate.progress().watermark, Some(30));
    gate.accept(1, &event(4, 2, None, InputEventKind::Data))
        .unwrap();
    assert!(!gate.progress().idle);
    assert_eq!(gate.progress().watermark, Some(30));
    gate.accept(1, &event(5, 3, Some(90), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(30));
    gate.accept(1, &event(6, 4, Some(110), InputEventKind::Data))
        .unwrap();
    assert_eq!(gate.progress().watermark, Some(110));
}

#[test]
fn changes_advance_fragment_positions_without_changing_raw_source_contract() {
    let ready = InputEvent {
        sequence: 1,
        record_position: 0,
        rows: 0,
        batch_last: true,
        watermark: None,
        kind: InputEventKind::Ready,
    };
    let mut raw = InputGate::new(&[0]).unwrap();
    let mut changes = InputGate::resume_typed(&[(0, InputPositionKind::Changes)], 0).unwrap();
    raw.accept(0, &ready).unwrap();
    changes.accept(0, &ready).unwrap();
    let first = InputEvent {
        sequence: 2,
        record_position: 1,
        rows: 1,
        batch_last: false,
        watermark: None,
        kind: InputEventKind::Data,
    };
    raw.accept(0, &first).unwrap();
    changes.accept(0, &first).unwrap();
    let second = InputEvent {
        sequence: 3,
        record_position: 2,
        batch_last: true,
        ..first.clone()
    };
    assert!(raw.accept(0, &second).is_err());
    changes.accept(0, &second).unwrap();
    assert!(changes.at_batch_boundary());
    let mut mixed = InputGate::resume_typed(
        &[
            (0, InputPositionKind::SourceBatchEnd),
            (1, InputPositionKind::Changes),
        ],
        0,
    )
    .unwrap();
    mixed.accept(0, &ready).unwrap();
    mixed.accept(1, &ready).unwrap();
    mixed
        .accept(
            0,
            &InputEvent {
                record_position: 2,
                ..first.clone()
            },
        )
        .unwrap();
    mixed.accept(1, &first).unwrap();
    assert!(!mixed.at_batch_boundary());
    mixed.accept(0, &second).unwrap();
    mixed.accept(1, &second).unwrap();
    assert!(mixed.at_batch_boundary());
}

#[test]
fn a_filtered_transition_can_close_without_another_change_row() {
    let mut gate = InputGate::resume_typed(&[(0, InputPositionKind::Changes)], 0).unwrap();
    gate.accept(
        0,
        &InputEvent {
            sequence: 1,
            record_position: 0,
            rows: 0,
            batch_last: true,
            watermark: None,
            kind: InputEventKind::Ready,
        },
    )
    .unwrap();
    gate.accept(
        0,
        &InputEvent {
            sequence: 2,
            record_position: 1,
            rows: 1,
            batch_last: false,
            watermark: None,
            kind: InputEventKind::Data,
        },
    )
    .unwrap();
    assert!(!gate.at_batch_boundary());
    gate.accept(
        0,
        &InputEvent {
            sequence: 3,
            record_position: 1,
            rows: 0,
            batch_last: true,
            watermark: None,
            kind: InputEventKind::TransitionEnd,
        },
    )
    .unwrap();
    assert!(gate.at_batch_boundary());
    let mark = InputBarrier {
        epoch: 1,
        purpose: BarrierPurpose::Savepoint,
        correlation_id: None,
    };
    gate.expect_barrier(&mark).unwrap();
    gate.accept(
        0,
        &InputEvent {
            sequence: 4,
            record_position: 1,
            rows: 0,
            batch_last: true,
            watermark: None,
            kind: InputEventKind::Barrier(mark.clone()),
        },
    )
    .unwrap();
    assert!(gate.aligned());
    gate.complete(&mark).unwrap();
    let mut raw = InputGate::new(&[0]).unwrap();
    raw.accept(
        0,
        &InputEvent {
            sequence: 1,
            record_position: 0,
            rows: 0,
            batch_last: true,
            watermark: None,
            kind: InputEventKind::Ready,
        },
    )
    .unwrap();
    assert!(
        raw.accept(
            0,
            &InputEvent {
                sequence: 2,
                record_position: 0,
                rows: 0,
                batch_last: true,
                watermark: None,
                kind: InputEventKind::TransitionEnd
            }
        )
        .is_err()
    );
}
