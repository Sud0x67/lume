use lume_core::*;
#[test]
fn receiver_credits_are_returned_only_after_delivery_and_ack() {
    let mut w = CreditWindow::new(100, 4).unwrap();
    assert_eq!(
        w.reserve(30, false).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    w.grant(100).unwrap();
    assert_eq!(w.reserve(60, false).unwrap(), 1);
    assert_eq!(w.reserve(40, true).unwrap(), 2);
    assert_eq!(w.pending_bytes(), 100);
    assert!(!w.end_acknowledged());
    w.deliver(1).unwrap();
    w.deliver(1).unwrap();
    w.acknowledge(1).unwrap();
    w.acknowledge(1).unwrap();
    assert_eq!(w.pending_bytes(), 40);
    w.deliver(2).unwrap();
    w.acknowledge(2).unwrap();
    assert!(w.end_acknowledged());
    assert_eq!(w.pending_bytes(), 0);
    assert_eq!(w.reserve(1, false).unwrap_err().code, ErrorCode::Conflict);
}
#[test]
fn forged_future_and_stale_cursors_do_not_release_outstanding_data() {
    let mut w = CreditWindow::new(100, 4).unwrap();
    w.grant(100).unwrap();
    w.reserve(10, false).unwrap();
    w.reserve(10, false).unwrap();
    assert!(w.acknowledge(1).is_err());
    assert!(w.deliver(2).is_err());
    assert_eq!(w.pending_bytes(), 20);
    w.deliver(1).unwrap();
    assert!(w.acknowledge(2).is_err());
    w.acknowledge(1).unwrap();
    assert!(w.acknowledge(0).is_err());
    assert_eq!(w.pending_bytes(), 10);
}
#[test]
fn byte_and_frame_limits_bound_tiny_control_frames() {
    let mut w = CreditWindow::new(100, 2).unwrap();
    w.grant(100).unwrap();
    w.reserve(1, false).unwrap();
    w.reserve(1, false).unwrap();
    assert_eq!(
        w.reserve(1, false).unwrap_err().code,
        ErrorCode::ResourceExhausted
    );
    assert!(w.grant(0).is_err());
    assert!(w.grant(1).is_err());
    assert!(w.grant(101).is_err());
    assert_eq!(w.granted_bytes(), 100);
    w.deliver(1).unwrap();
    w.acknowledge(1).unwrap();
    assert_eq!(w.reserve(98, true).unwrap(), 3);
    assert_eq!(w.pending_bytes(), 99);
}
