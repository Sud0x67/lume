use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint, disposal};
use lume_sql::FlinkSqlFrontend;
use std::{fs, path::PathBuf, sync::Arc};
struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let p = std::env::temp_dir().join(format!(
            "lume-disposal-{}-{}",
            std::process::id(),
            N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        fs::create_dir_all(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Stop;
impl ExecutionControl for Stop {
    fn cancelled(&self) -> bool {
        false
    }
    fn snapshot_request(&self) -> Option<SnapshotKind> {
        Some(SnapshotKind::Stop)
    }
}
fn path(t: &Temp, id: u64) -> String {
    t.0.join(format!("job/checkpoint-{id:020}.json"))
        .to_string_lossy()
        .into_owned()
}
fn seed(
    t: &Temp,
) -> (
    ExecutionContext,
    Arc<checkpoint::Lineage>,
    checkpoint::Snapshot,
) {
    let mut s = Session::default();
    let mut p = None;
    for st in FlinkSqlFrontend.parse("SET 'lume.state.backend'='disk';CREATE TABLE s(k BIGINT) WITH ('connector'='datagen','rows-per-second'='100');SELECT COUNT(DISTINCT k),SUM(k) FROM s").unwrap(){if let Prepared::Plan(plan)=s.prepare(st).unwrap(){p=Some(plan)}}
    let x = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(t.0.to_string_lossy().into_owned()),
        ..Default::default()
    };
    LocalRuntime
        .execute_with_context(&p.unwrap(), &s.config, &x, &Stop, &mut NoopObserver)
        .unwrap();
    let mut snapshot = checkpoint::read(&path(t, 1)).unwrap();
    let lineage = Arc::new(
        checkpoint::Lineage::acquire(&x, Some((&snapshot, &path(t, 1))))
            .unwrap()
            .unwrap(),
    );
    let state = snapshot.disk_state.clone().unwrap();
    for id in 2..=4 {
        snapshot.id = id;
        snapshot.kind = if id < 4 {
            checkpoint::Kind::Savepoint
        } else {
            checkpoint::Kind::Checkpoint
        };
        let mut new = state.clone();
        new.path = lineage
            .directory
            .join(format!("state-{id:020}-{}.jsonl", state.sha256))
            .to_string_lossy()
            .into_owned();
        fs::copy(&state.path, &new.path).unwrap();
        snapshot.disk_state = Some(new);
        lineage.write(&snapshot).unwrap();
    }
    (x, lineage, snapshot)
}
#[test]
fn manual_release_preserves_shared_state_and_latest_and_replays_an_immutable_receipt() {
    let t = Temp::new();
    let (x, lineage, mut snapshot) = seed(&t);
    let shared = checkpoint::read(&path(&t, 2)).unwrap().disk_state.unwrap();
    // A newer manual point shares the exact immutable archive.
    snapshot.id = 5;
    snapshot.kind = checkpoint::Kind::Stop;
    snapshot.disk_state = Some(shared.clone());
    lineage.write(&snapshot).unwrap();
    snapshot.id = 6;
    snapshot.kind = checkpoint::Kind::Final;
    snapshot.terminal = true;
    snapshot.disk_state = checkpoint::read(&path(&t, 4)).unwrap().disk_state;
    lineage.write(&snapshot).unwrap();
    let handle = disposal::handle(&lineage).unwrap();
    assert_eq!(
        disposal::dispose(&path(&t, 2), "offline").unwrap_err().code,
        ErrorCode::Conflict
    );
    let r = handle.dispose(&path(&t, 2), "release-two").unwrap();
    assert_eq!(
        disposal::dispose(&path(&t, 2), "release-two")
            .unwrap()
            .completed_at,
        r.completed_at
    );
    assert_eq!(r.reclaimed_files, 1);
    assert_eq!(r.retained_files.len(), 1);
    assert!(std::path::Path::new(&shared.path).exists());
    let again = handle.dispose(&path(&t, 2), "release-two").unwrap();
    assert_eq!(r.completed_at, again.completed_at);
    assert_eq!(r.reclaimed_bytes, again.reclaimed_bytes);
    assert_eq!(
        handle
            .dispose(&path(&t, 3), "release-two")
            .unwrap_err()
            .code,
        ErrorCode::Conflict
    );
    assert_eq!(
        handle.dispose(&path(&t, 6), "latest").unwrap_err().code,
        ErrorCode::Conflict
    );
    assert!(handle.dispose(&path(&t, 4), "periodic").is_err());
    let last = handle.dispose(&path(&t, 5), "release-five").unwrap();
    assert_eq!(last.reclaimed_files, 2);
    assert!(!std::path::Path::new(&shared.path).exists());
    assert_eq!(disposal::disposed(&x).unwrap().len(), 2);
    drop(lineage);
    assert_eq!(
        disposal::dispose(&path(&t, 2), "release-two")
            .unwrap()
            .completed_at,
        r.completed_at
    );
    assert!(checkpoint::read(&path(&t, 6)).is_ok());
}
#[test]
fn failed_receipt_publication_resumes_after_manifest_and_data_have_already_been_deleted() {
    let t = Temp::new();
    let (_, lineage, _) = seed(&t);
    let handle = disposal::handle(&lineage).unwrap();
    let key = "lost-final-receipt";
    let hash = checkpoint::hash_bytes(key.as_bytes());
    let blocked = lineage
        .directory
        .join(format!("savepoint-disposal-{hash}.complete.json"));
    fs::create_dir(&blocked).unwrap();
    // A bogus preexisting complete record is rejected before side effects.
    assert!(handle.dispose(&path(&t, 2), key).is_err());
    assert!(std::path::Path::new(&path(&t, 2)).exists());
    fs::remove_dir(&blocked).unwrap();
    // Preserve a real intent/receipt, then model a crash before publishing the
    // completion record. All deletion facts are recovered from the intent.
    let first = handle.dispose(&path(&t, 2), key).unwrap();
    fs::remove_file(&blocked).unwrap();
    let replay = handle.dispose(&path(&t, 2), key).unwrap();
    assert_eq!(first.reclaimed_files, replay.reclaimed_files);
    assert_eq!(first.reclaimed_bytes, replay.reclaimed_bytes);
    assert!(!std::path::Path::new(&path(&t, 2)).exists());
}
#[test]
fn symlinks_corrupt_manifests_and_changed_archives_cannot_authorize_unlinks() {
    let t = Temp::new();
    let (_, lineage, _) = seed(&t);
    let handle = disposal::handle(&lineage).unwrap();
    let point = path(&t, 2);
    let saved = fs::read(&point).unwrap();
    let archive = checkpoint::read(&point).unwrap().disk_state.unwrap();
    let bytes = fs::read(&archive.path).unwrap();
    fs::write(&archive.path, b"changed").unwrap();
    assert!(handle.dispose(&point, "corrupt-archive").is_err());
    assert!(std::path::Path::new(&point).exists());
    fs::write(&archive.path, &bytes).unwrap();
    fs::write(path(&t, 3), b"broken").unwrap();
    assert!(handle.dispose(&point, "corrupt-sibling").is_err());
    assert!(std::path::Path::new(&point).exists());
    #[cfg(unix)]
    {
        fs::write(path(&t, 3), saved.clone()).unwrap(); // mismatched ID is also rejected
        assert!(handle.dispose(&point, "wrong-id").is_err());
        fs::remove_file(path(&t, 3)).unwrap();
        let outside = t.0.join("outside");
        fs::write(&outside, &bytes).unwrap();
        fs::remove_file(&archive.path).unwrap();
        std::os::unix::fs::symlink(&outside, &archive.path).unwrap();
        assert!(handle.dispose(&point, "archive-link").is_err());
        assert_eq!(fs::read(&outside).unwrap(), bytes);
        fs::remove_file(&archive.path).unwrap();
        fs::write(&archive.path, &bytes).unwrap();
        fs::remove_file(&point).unwrap();
        let original = t.0.join("original-manifest");
        fs::write(&original, saved).unwrap();
        std::os::unix::fs::symlink(&original, &point).unwrap();
        assert!(handle.dispose(&point, "manifest-link").is_err());
        assert!(original.exists());
    }
}
#[test]
fn historical_output_references_remain_protected_after_disposal_and_future_collection() {
    let t = Temp::new();
    let (_, lineage, mut snapshot) = seed(&t);
    let archive = checkpoint::read(&path(&t, 2)).unwrap().disk_state.unwrap();
    snapshot.id = 5;
    snapshot.kind = checkpoint::Kind::Savepoint;
    snapshot.disk_state = Some(archive.clone());
    snapshot.state.output_files = vec![archive.path.clone()];
    lineage.write(&snapshot).unwrap();
    snapshot.id = 6;
    snapshot.kind = checkpoint::Kind::Final;
    snapshot.terminal = true;
    snapshot.disk_state = checkpoint::read(&path(&t, 4)).unwrap().disk_state;
    snapshot.state.output_files.clear();
    lineage.write(&snapshot).unwrap();
    let handle = disposal::handle(&lineage).unwrap();
    handle.dispose(&path(&t, 2), "two").unwrap();
    let r = handle.dispose(&path(&t, 5), "five").unwrap();
    assert_eq!(r.retained_files.len(), 1);
    let cleanup = lineage.collect(CheckpointRetention::default(), 6);
    assert!(cleanup.error.is_none(), "{:?}", cleanup.error);
    assert!(std::path::Path::new(&archive.path).exists());
}
#[test]
fn disposal_waits_for_a_snapshot_that_is_publishing_a_new_shared_reference() {
    use std::sync::mpsc;
    let t = Temp::new();
    let (_, lineage, mut snapshot) = seed(&t);
    let handle = disposal::handle(&lineage).unwrap();
    let shared = checkpoint::read(&path(&t, 2)).unwrap().disk_state.unwrap();
    snapshot.id = 5;
    snapshot.disk_state = Some(shared.clone());
    let (entered_tx, entered_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel();
    let l = lineage.clone();
    let writer = std::thread::spawn(move || {
        l.write_observed(&snapshot, || {
            entered_tx.send(()).unwrap();
            release_rx.recv().unwrap();
        })
        .unwrap()
    });
    entered_rx.recv().unwrap();
    let location = path(&t, 2);
    let (done_tx, done_rx) = mpsc::channel();
    let disposer = std::thread::spawn(move || {
        done_tx
            .send(handle.dispose(&location, "concurrent"))
            .unwrap()
    });
    assert!(matches!(
        done_rx.recv_timeout(std::time::Duration::from_millis(50)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    release_tx.send(()).unwrap();
    writer.join().unwrap();
    let result = done_rx.recv().unwrap().unwrap();
    disposer.join().unwrap();
    assert_eq!(result.retained_files.len(), 1);
    assert!(std::path::Path::new(&shared.path).exists());
    assert!(checkpoint::read(&path(&t, 5)).is_ok());
}

#[test]
fn owned_pending_files_are_reclaimed_but_links_unknown_names_and_recorded_outputs_remain() {
    let t = Temp::new();
    let (_, lineage, mut snapshot) = seed(&t);
    let key = "pending-owner";
    let hash = checkpoint::hash_bytes(key.as_bytes());
    let pending = lineage.directory.join(format!(
        ".savepoint-disposal-{hash}.intent.json.pending-11-22"
    ));
    let output = lineage.directory.join(format!(
        ".savepoint-disposal-{hash}.complete.json.pending-33-44"
    ));
    let unknown = lineage.directory.join(format!(
        ".savepoint-disposal-{hash}.complete.json.pending-draft"
    ));
    let foreign = lineage.directory.join(format!(
        ".savepoint-disposal-{}.intent.json.pending-11-22",
        "a".repeat(64)
    ));
    for p in [&pending, &output, &unknown, &foreign] {
        fs::write(p, "keep-or-clean").unwrap();
    }
    snapshot.id = 5;
    snapshot.kind = checkpoint::Kind::Savepoint;
    snapshot.state.output_files = vec![output.to_string_lossy().into_owned()];
    lineage.write(&snapshot).unwrap();
    snapshot.id = 6;
    snapshot.kind = checkpoint::Kind::Final;
    snapshot.terminal = true;
    snapshot.state.output_files.clear();
    lineage.write(&snapshot).unwrap();
    #[cfg(unix)]
    let link = {
        let p = lineage.directory.join(format!(
            ".savepoint-disposal-{hash}.intent.json.pending-55-66"
        ));
        std::os::unix::fs::symlink(&unknown, &p).unwrap();
        p
    };
    let handle = disposal::handle(&lineage).unwrap();
    let result = handle.dispose(&path(&t, 5), key).unwrap();
    assert!(!pending.exists());
    assert!(output.exists() && unknown.exists() && foreign.exists());
    #[cfg(unix)]
    assert!(fs::symlink_metadata(link).unwrap().file_type().is_symlink());
    let latest = fs::read(path(&t, 6)).unwrap();
    fs::write(path(&t, 6), "corrupt sibling after completion").unwrap();
    assert_eq!(
        handle.dispose(&path(&t, 5), key).unwrap().completed_at,
        result.completed_at
    );
    fs::write(path(&t, 6), latest).unwrap();
}
#[test]
fn corrupt_maintenance_facts_block_collection_before_any_periodic_manifest_is_removed() {
    let t = Temp::new();
    let (_, lineage, mut snapshot) = seed(&t);
    for id in [5, 6] {
        snapshot.id = id;
        snapshot.kind = checkpoint::Kind::Checkpoint;
        lineage.write(&snapshot).unwrap();
    }
    fs::write(
        lineage
            .directory
            .join(format!("savepoint-disposal-{}.intent.json", "a".repeat(64))),
        "broken log",
    )
    .unwrap();
    let cleanup = lineage.collect(
        CheckpointRetention {
            periodic: std::num::NonZeroUsize::new(1).unwrap(),
        },
        6,
    );
    assert!(cleanup.error.is_some() && cleanup.removed_locations.is_empty());
    assert!(
        std::path::Path::new(&path(&t, 4)).exists() && std::path::Path::new(&path(&t, 5)).exists()
    );
    assert!(
        disposal::handle(&lineage)
            .unwrap()
            .dispose(&path(&t, 2), "blocked")
            .is_err()
    );
    assert!(std::path::Path::new(&path(&t, 2)).exists());
}
