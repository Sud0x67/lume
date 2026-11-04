use lume_application::*;
use lume_core::*;
use lume_engine::{LocalRuntime, checkpoint};
use lume_sql::FlinkSqlFrontend;
use std::{fs, num::NonZeroUsize, path::PathBuf};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).unwrap();
        let path =
            std::env::temp_dir().join(format!("lume-retention-{:x}", u128::from_le_bytes(id)));
        fs::create_dir_all(&path).unwrap();
        Self(path)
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
fn seed(temp: &Temp) -> (ExecutionContext, checkpoint::Snapshot) {
    let sql = "SET 'lume.state.backend'='disk'; CREATE TABLE t(v BIGINT) WITH ('connector'='datagen','rows-per-second'='40'); SELECT COUNT(DISTINCT v),SUM(v) FROM t;";
    let mut session = Session::default();
    let mut plan = None;
    for statement in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = session.prepare(statement).unwrap() {
            plan = Some(p)
        }
    }
    let context = ExecutionContext {
        job_id: "job".into(),
        checkpoint_root: Some(temp.0.to_string_lossy().into_owned()),
        sql: sql.into(),
        ..Default::default()
    };
    LocalRuntime
        .execute_with_context(
            &plan.unwrap(),
            &session.config,
            &context,
            &Stop,
            &mut NoopObserver,
        )
        .unwrap();
    let snapshot = checkpoint::read(
        &temp
            .0
            .join("job/checkpoint-00000000000000000001.json")
            .to_string_lossy(),
    )
    .unwrap();
    (context, snapshot)
}
fn fixture(temp: &Temp) -> (checkpoint::Lineage, ExecutionContext, checkpoint::Snapshot) {
    let (context, mut snapshot) = seed(temp);
    let first = temp
        .0
        .join("job/checkpoint-00000000000000000001.json")
        .to_string_lossy()
        .into_owned();
    let lineage = checkpoint::Lineage::acquire(&context, Some((&snapshot, &first)))
        .unwrap()
        .unwrap();
    let state = snapshot.disk_state.clone().unwrap();
    for id in 2..=7 {
        snapshot.id = id;
        snapshot.kind = match id {
            2 => checkpoint::Kind::Savepoint,
            4 => checkpoint::Kind::Stop,
            7 => checkpoint::Kind::Final,
            _ => checkpoint::Kind::Checkpoint,
        };
        snapshot.terminal = id == 7;
        let mut external = state.clone();
        external.path = lineage
            .directory
            .join(format!("state-{id:020}-{}.jsonl", state.sha256))
            .to_string_lossy()
            .into_owned();
        fs::copy(&state.path, &external.path).unwrap();
        // A manually retained checkpoint may share an immutable state file.
        if id == 4 {
            external.path = lineage
                .directory
                .join(format!("state-{:020}-{}.jsonl", 2, state.sha256))
                .to_string_lossy()
                .into_owned();
        }
        snapshot.disk_state = Some(external);
        lineage.write(&snapshot).unwrap();
    }
    (lineage, context, snapshot)
}
#[test]
fn retention_preserves_pins_shared_state_latest_and_real_terminal_restore() {
    let temp = Temp::new();
    let (lineage, mut context, snapshot) = fixture(&temp);
    // The initial seed was a Stop savepoint, so it too is pinned.
    let unrelated = lineage.directory.join("state-user-not-owned.jsonl");
    fs::write(&unrelated, "keep").unwrap();
    let outsider = temp.0.join("outside");
    fs::write(&outsider, "keep").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(
        &outsider,
        lineage
            .directory
            .join(format!("state-{:020}-{}.jsonl", 99, "a".repeat(64))),
    )
    .unwrap();
    let report = lineage.collect(
        CheckpointRetention {
            periodic: NonZeroUsize::new(1).unwrap(),
        },
        7,
    );
    assert!(report.error.is_none(), "{:?}", report.error);
    assert_eq!(report.removed_locations.len(), 2); // periodic IDs 3 and 5
    for id in [1, 2, 4, 6, 7] {
        assert!(
            lineage
                .directory
                .join(format!("checkpoint-{id:020}.json"))
                .exists()
        );
    }
    for id in [3, 5] {
        assert!(
            !lineage
                .directory
                .join(format!("checkpoint-{id:020}.json"))
                .exists()
        );
    }
    let hash = &snapshot.disk_state.as_ref().unwrap().sha256;
    for id in [1, 2, 6, 7] {
        assert!(
            lineage
                .directory
                .join(format!("state-{id:020}-{hash}.jsonl"))
                .exists()
        );
    }
    for id in [3, 4, 5] {
        assert!(
            !lineage
                .directory
                .join(format!("state-{id:020}-{hash}.jsonl"))
                .exists()
        );
    }
    assert_eq!(fs::read_to_string(unrelated).unwrap(), "keep");
    assert_eq!(fs::read_to_string(outsider).unwrap(), "keep");
    assert!(report.unlinked_files >= 5);
    assert_eq!(
        lineage
            .collect(CheckpointRetention::default(), 7)
            .unlinked_files,
        0
    );
    context.restore_from = Some(
        lineage
            .directory
            .join("checkpoint-00000000000000000007.json")
            .to_string_lossy()
            .into_owned(),
    );
    let descriptor = checkpoint::descriptor(context.restore_from.as_ref().unwrap()).unwrap();
    drop(lineage);
    let result = LocalRuntime
        .execute_with_context(
            &descriptor.plan,
            &descriptor.config,
            &context,
            &Stop,
            &mut NoopObserver,
        )
        .unwrap();
    assert_eq!(result.rows, vec![vec![Value::Int(4), Value::Int(10)]]);
}
#[test]
fn corrupted_owned_manifest_fails_closed_before_any_deletion() {
    let temp = Temp::new();
    let (lineage, _, _) = fixture(&temp);
    let old = lineage
        .directory
        .join("checkpoint-00000000000000000003.json");
    fs::write(&old, "damaged").unwrap();
    let files: std::collections::BTreeSet<_> = fs::read_dir(&lineage.directory)
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    let report = lineage.collect(
        CheckpointRetention {
            periodic: NonZeroUsize::new(1).unwrap(),
        },
        7,
    );
    assert!(report.error.is_some());
    assert_eq!(report.unlinked_files, 0);
    assert_eq!(
        files,
        fs::read_dir(&lineage.directory)
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect()
    );
}
#[test]
fn uncertain_or_stale_completion_cannot_start_collection() {
    let temp = Temp::new();
    let (lineage, _, _) = fixture(&temp);
    let report = lineage.collect(CheckpointRetention::default(), 6);
    assert!(
        report
            .error
            .unwrap()
            .message
            .contains("latest acknowledged")
    );
    assert_eq!(report.unlinked_files, 0);
}
#[test]
fn ambiguous_manifest_names_do_not_authorize_file_collection() {
    let temp = Temp::new();
    let (lineage, _, _) = fixture(&temp);
    fs::copy(
        lineage
            .directory
            .join("checkpoint-00000000000000000003.json"),
        lineage.directory.join("checkpoint-3.json"),
    )
    .unwrap();
    let report = lineage.collect(CheckpointRetention::default(), 7);
    assert!(report.error.unwrap().message.contains("ambiguous manifest"));
    assert_eq!(report.unlinked_files, 0);
}
#[test]
fn orphan_cache_cleanup_is_lease_local_and_never_follows_symlinks() {
    let temp = Temp::new();
    let (lineage, _, _) = fixture(&temp);
    let working = lineage.directory.join("working-state");
    fs::create_dir_all(&working).unwrap();
    let orphan = working.join(format!("attempt-{}.redb", "a".repeat(32)));
    fs::write(&orphan, "dead attempt").unwrap();
    let unknown = working.join("user.redb");
    fs::write(&unknown, "keep").unwrap();
    let report = lineage.clear_orphan_working_state();
    assert!(report.error.is_none());
    assert_eq!(report.unlinked_files, 1);
    assert!(unknown.exists());
    #[cfg(unix)]
    {
        fs::remove_dir_all(&working).unwrap();
        let outside = temp.0.join("shared");
        fs::create_dir_all(&outside).unwrap();
        let keep = outside.join(format!("attempt-{}.redb", "b".repeat(32)));
        fs::write(&keep, "keep").unwrap();
        std::os::unix::fs::symlink(outside, working).unwrap();
        assert!(lineage.clear_orphan_working_state().error.is_some());
        assert!(keep.exists());
    }
}
