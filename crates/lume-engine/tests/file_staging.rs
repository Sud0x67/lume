use lume_application::*;
use lume_core::*;
use lume_engine::{
    LocalRuntime, checkpoint, columnar,
    sink::{PreparedSink, Sink},
    source::FileIdentity,
};
use lume_sql::FlinkSqlFrontend;
use std::{
    fs,
    path::{Path, PathBuf},
};

struct Temp(PathBuf);
impl Temp {
    fn new() -> Self {
        let mut id = [0u8; 16];
        getrandom::fill(&mut id).unwrap();
        let p = std::env::temp_dir().join(format!("lume-staging-{:032x}", u128::from_le_bytes(id)));
        fs::create_dir(&p).unwrap();
        Self(p)
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
struct Continue;
impl ExecutionControl for Continue {
    fn cancelled(&self) -> bool {
        false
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
fn prepare(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    let mut p = None;
    for stmt in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(v) = s.prepare(stmt).unwrap() {
            p = Some(v)
        }
    }
    (p.unwrap(), s.config)
}
fn context(t: &Temp, name: &str) -> ExecutionContext {
    ExecutionContext {
        job_id: name.into(),
        checkpoint_root: Some(t.0.join("checkpoints").to_string_lossy().into_owned()),
        ..Default::default()
    }
}
fn table(t: &Temp, format: &str) -> Table {
    Table {
        name: "output".into(),
        schema: vec![Field {
            name: "n".into(),
            data_type: LogicalType::Int64,
            nullable: false,
            computed: None,
        }],
        options: [
            ("connector".into(), "filesystem".into()),
            (
                "path".into(),
                t.0.join("output").to_string_lossy().into_owned(),
            ),
            ("format".into(), format.into()),
        ]
        .into(),
        watermark: None,
        primary_key: vec![],
    }
}
fn pending(t: &Table, l: &checkpoint::Lineage) -> (Sink, lume_engine::sink::PreparedFile) {
    let mut s = Sink::open(t, Some(&l.directory)).unwrap().unwrap();
    s.write(&columnar::to_batch(&t.schema, &[vec![Value::Int(7)]]).unwrap())
        .unwrap();
    let Some(PreparedSink::File(p)) = s.prepare(1).unwrap() else {
        panic!()
    };
    (s, p)
}
fn seed(t: &Temp) -> (checkpoint::Lineage, checkpoint::Snapshot) {
    let x = context(t, "seed");
    let (p, c) = prepare(
        "CREATE TABLE s(n BIGINT) WITH ('connector'='datagen','number-of-rows'='20','rows-per-second'='100');SELECT COUNT(*) FROM s",
    );
    LocalRuntime
        .execute_with_context(&p, &c, &x, &Stop, &mut NoopObserver)
        .unwrap();
    let path =
        t.0.join("checkpoints/seed/checkpoint-00000000000000000001.json");
    let s = checkpoint::read(&path.to_string_lossy()).unwrap();
    let l = checkpoint::Lineage::acquire(&x, Some((&s, &path.to_string_lossy())))
        .unwrap()
        .unwrap();
    (l, s)
}

#[test]
fn only_the_lease_owned_stage_is_swept_while_another_writer_and_legacy_pending_survive() {
    let t = Temp::new();
    let a = checkpoint::Lineage::acquire(&context(&t, "a"), None)
        .unwrap()
        .unwrap();
    let b = checkpoint::Lineage::acquire(&context(&t, "b"), None)
        .unwrap()
        .unwrap();
    let table = table(&t, "json");
    let (_sa, pa) = pending(&table, &a);
    let (mut sb, pb) = pending(&table, &b);
    let stage_a = Path::new(&pa.pending).parent().unwrap();
    let stage_b = Path::new(&pb.pending).parent().unwrap();
    assert_ne!(stage_a, stage_b);
    assert_eq!(stage_a.parent(), Some(t.0.join("output").as_path()));
    let legacy = t.0.join("output/.pending-123-456");
    fs::write(&legacy, b"legacy").unwrap();
    let unknown = stage_a.join(".pending-user");
    fs::write(&unknown, b"keep").unwrap();
    let out = t.0.join("output/part-user.json");
    fs::write(&out, b"keep").unwrap();
    let report = a.clear_orphan_file_sink(&[]);
    assert!(report.error.is_none(), "{:?}", report.error);
    assert_eq!(report.unlinked_files, 1);
    assert!(!Path::new(&pa.pending).exists());
    assert!(Path::new(&pb.pending).exists());
    assert!(legacy.exists() && unknown.exists() && out.exists());
    sb.commit_prepared(&PreparedSink::File(pb.clone()), || Ok(()))
        .unwrap();
    assert!(Path::new(&pb.published).exists());
    assert_eq!(a.clear_orphan_file_sink(&[]).unlinked_files, 0);
    let next = Sink::open(&table, Some(&a.directory)).unwrap();
    drop(next);
    assert_eq!(a.clear_orphan_file_sink(&[]).unlinked_files, 0);
}

#[test]
fn a_decided_pending_file_survives_until_exact_publication_and_redundant_alias_is_collectible() {
    let t = Temp::new();
    let (l, mut s) = seed(&t);
    let (_sink, p) = pending(&table(&t, "json"), &l);
    s.id = 2;
    s.prepared_sink = Some(PreparedSink::File(p.clone()));
    s.state.output_files.push(p.published.clone());
    l.write(&s).unwrap();
    assert_eq!(l.clear_orphan_file_sink(&[]).unlinked_files, 0);
    assert!(Path::new(&p.pending).exists());
    p.commit().unwrap();
    let published = fs::read(&p.published).unwrap();
    fs::hard_link(&p.published, &p.pending).unwrap();
    let report = l.clear_orphan_file_sink(&[]);
    assert!(report.error.is_none(), "{:?}", report.error);
    assert_eq!(report.unlinked_files, 1);
    assert!(!Path::new(&p.pending).exists());
    assert_eq!(fs::read(&p.published).unwrap(), published);
    p.commit().unwrap();
}

#[test]
fn frozen_sources_outputs_current_input_aliases_and_unknown_links_are_never_deleted() {
    let t = Temp::new();
    let (l, mut s) = seed(&t);
    let (_sink, p) = pending(&table(&t, "json"), &l);
    let stage = Path::new(&p.pending).parent().unwrap();
    let input = stage.join(".pending-1-11");
    let output = stage.join(".pending-1-12");
    let current = stage.join(".pending-1-13");
    for path in [&input, &output, &current] {
        fs::write(path, b"keep").unwrap();
    }
    s.id = 2;
    s.state.source.files.push(FileIdentity {
        path: input.to_string_lossy().into_owned(),
        size: 4,
        sha256: checkpoint::hash_bytes(b"keep"),
    });
    s.state
        .output_files
        .push(output.to_string_lossy().into_owned());
    l.write(&s).unwrap();
    #[cfg(unix)]
    let extra = {
        let alias = t.0.join("input-alias");
        std::os::unix::fs::symlink(&current, &alias).unwrap();
        std::os::unix::fs::symlink(&current, stage.join(".pending-1-14")).unwrap();
        alias
    };
    #[cfg(not(unix))]
    let extra = current.clone();
    let report = l.clear_orphan_file_sink(&[extra.to_string_lossy().into_owned()]);
    assert!(report.error.is_none(), "{:?}", report.error);
    assert_eq!(report.unlinked_files, 1);
    assert!(!Path::new(&p.pending).exists());
    assert!(input.exists() && output.exists() && current.exists());
    #[cfg(unix)]
    assert!(
        fs::symlink_metadata(stage.join(".pending-1-14"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
}

#[test]
fn corrupt_history_ownership_or_decided_output_blocks_collection_before_any_unlink() {
    let t = Temp::new();
    let (l, mut s) = seed(&t);
    let (_sink, p) = pending(&table(&t, "json"), &l);
    let first = l.directory.join("checkpoint-00000000000000000001.json");
    let bytes = fs::read(&first).unwrap();
    fs::write(&first, b"broken").unwrap();
    assert!(l.clear_orphan_file_sink(&[]).error.is_some());
    assert!(Path::new(&p.pending).exists());
    fs::write(first, bytes).unwrap();
    let owner = l.directory.join("file-sink-staging.json");
    let bytes = fs::read(&owner).unwrap();
    fs::write(&owner, b"broken").unwrap();
    assert!(l.clear_orphan_file_sink(&[]).error.is_some());
    assert!(Path::new(&p.pending).exists());
    fs::write(&owner, bytes).unwrap();
    s.id = 2;
    s.prepared_sink = Some(PreparedSink::File(p.clone()));
    l.write(&s).unwrap();
    fs::write(&p.published, b"changed").unwrap();
    assert!(l.clear_orphan_file_sink(&[]).error.is_some());
    assert!(Path::new(&p.pending).exists());
    let other = checkpoint::Lineage::acquire(&context(&t, "other"), None)
        .unwrap()
        .unwrap();
    fs::copy(owner, other.directory.join("file-sink-staging.json")).unwrap();
    assert!(other.clear_orphan_file_sink(&[]).error.is_some());
    assert!(Path::new(&p.pending).exists());
}

#[test]
fn all_file_formats_publish_flat_outputs_and_hide_owned_staging_from_directory_sources() {
    for format in ["json", "csv", "parquet"] {
        let t = Temp::new();
        let l = checkpoint::Lineage::acquire(&context(&t, "a"), None)
            .unwrap()
            .unwrap();
        let (_sink, p) = pending(&table(&t, format), &l);
        let stage = Path::new(&p.pending).parent().unwrap();
        p.commit().unwrap();
        fs::write(stage.join("unrelated.json"), b"garbage").unwrap();
        assert_eq!(
            Path::new(&p.published).parent(),
            Some(t.0.join("output").as_path())
        );
        let (p, c) = prepare(&format!(
            "SET 'execution.runtime-mode'='batch';CREATE TABLE s(n BIGINT) WITH ('connector'='filesystem','path'='{}','format'='{format}');SELECT SUM(n),COUNT(*) FROM s",
            t.0.join("output").display()
        ));
        let result = LocalRuntime
            .execute(&p, &c, &Continue, &mut NoopObserver)
            .unwrap();
        assert_eq!(result.rows, vec![vec![Value::Int(7), Value::Int(1)]]);
    }
}

#[cfg(unix)]
#[test]
fn redirected_staging_or_root_is_refused_without_touching_external_files() {
    let t = Temp::new();
    let l = checkpoint::Lineage::acquire(&context(&t, "a"), None)
        .unwrap()
        .unwrap();
    let (_sink, p) = pending(&table(&t, "json"), &l);
    let stage = Path::new(&p.pending).parent().unwrap();
    let moved = t.0.join("moved");
    fs::rename(stage, &moved).unwrap();
    std::os::unix::fs::symlink(&moved, stage).unwrap();
    assert!(l.clear_orphan_file_sink(&[]).error.is_some());
    assert!(
        moved
            .join(Path::new(&p.pending).file_name().unwrap())
            .exists()
    );
    fs::remove_file(stage).unwrap();
    fs::rename(&moved, stage).unwrap();
    let output = t.0.join("output");
    fs::rename(&output, &moved).unwrap();
    std::os::unix::fs::symlink(&moved, &output).unwrap();
    assert!(l.clear_orphan_file_sink(&[]).error.is_some());
    assert!(
        moved
            .join(stage.file_name().unwrap())
            .join(Path::new(&p.pending).file_name().unwrap())
            .exists()
    );
}

#[test]
fn interrupted_directory_creation_reuses_the_original_durable_owner() {
    let t = Temp::new();
    let l = checkpoint::Lineage::acquire(&context(&t, "a"), None)
        .unwrap()
        .unwrap();
    let table = table(&t, "json");
    let (sink, p) = pending(&table, &l);
    drop(sink);
    let stage = Path::new(&p.pending).parent().unwrap();
    let owner = fs::read(l.directory.join("file-sink-staging.json")).unwrap();
    // An ownership link can survive a crash while its new staging directory has
    // not been created/persisted yet. No decided data exists in this case.
    fs::remove_dir_all(stage).unwrap();
    assert!(l.clear_orphan_file_sink(&[]).error.is_none());
    let next = Sink::open(&table, Some(&l.directory)).unwrap();
    assert!(stage.is_dir());
    assert_eq!(
        fs::read(l.directory.join("file-sink-staging.json")).unwrap(),
        owner
    );
    drop(next);
    assert_eq!(l.clear_orphan_file_sink(&[]).unlinked_files, 0);
}
