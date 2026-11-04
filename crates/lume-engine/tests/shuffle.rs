use lume_application::*;
use lume_core::*;
use lume_engine::{shuffle, task_input::TaskInput};
use lume_sql::FlinkSqlFrontend;
use std::path::PathBuf;
struct Control;
impl ExecutionControl for Control {
    fn cancelled(&self) -> bool {
        false
    }
}
fn plan(sql: &str) -> (PhysicalPlan, SessionConfig) {
    let mut s = Session::default();
    for st in FlinkSqlFrontend.parse(sql).unwrap() {
        if let Prepared::Plan(p) = s.prepare(st).unwrap() {
            return (p, s.config);
        }
    }
    panic!("no plan")
}
fn root() -> PathBuf {
    std::env::temp_dir().join(format!(
        "lume-shuffle-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ))
}
#[test]
fn sealed_input_roundtrips_zero_columns_and_rejects_corruption_and_foreign_producer() {
    let root = root();
    let (p, c) = plan("SET 'execution.runtime-mode'='batch';SELECT 7");
    let result = shuffle::produce(
        &p,
        &c,
        &root,
        "job",
        "source-1",
        &Control,
        &mut NoopObserver,
    )
    .unwrap();
    assert_eq!(result.metrics.input_rows, 1);
    let mut input =
        shuffle::ShuffleInput::open(&root, "job", "source-1", &p, &c, &Control).unwrap();
    let polled = input.poll().unwrap();
    assert!(
        matches!(polled,lume_engine::source::InputPoll::Batch(b) if b.num_rows()==1 && b.num_columns()==0)
    );
    assert_eq!(input.snapshot().unwrap().offset, 1);
    assert!(matches!(
        input.poll().unwrap(),
        lume_engine::source::InputPoll::End
    ));
    assert!(shuffle::ShuffleInput::open(&root, "foreign", "source-1", &p, &c, &Control).is_err());
    assert!(shuffle::ShuffleInput::open(&root, "job", "source-2", &p, &c, &Control).is_err());
    let data = root.join("data-source-1.lshuf");
    let mut bytes = std::fs::read(&data).unwrap();
    bytes[24] ^= 1;
    std::fs::write(&data, bytes).unwrap();
    assert!(shuffle::ShuffleInput::open(&root, "job", "source-1", &p, &c, &Control).is_err());
    std::fs::remove_dir_all(root).unwrap();
}
#[test]
fn recomputation_reuses_original_file_list_and_refuses_changed_input() {
    let root = root();
    std::fs::create_dir_all(root.join("input")).unwrap();
    let first = root.join("input/first.json");
    std::fs::write(&first, "{\"v\":3}\n{\"v\":1}\n").unwrap();
    let (p, c) = plan(&format!(
        "SET 'execution.runtime-mode'='batch';CREATE TABLE t(v BIGINT) WITH ('connector'='filesystem','format'='json','path'='{}'); SELECT * FROM t ORDER BY v",
        root.join("input").display()
    ));
    let work = root.join("work");
    shuffle::produce(&p, &c, &work, "job", "a1", &Control, &mut NoopObserver).unwrap();
    std::fs::write(root.join("input/later.json"), "{\"v\":999}\n").unwrap();
    shuffle::produce(&p, &c, &work, "job", "a2", &Control, &mut NoopObserver).unwrap();
    assert_eq!(
        shuffle::inspect(&work, "job", "a2", &p, &c).unwrap().rows,
        2
    );
    std::fs::write(&first, "{\"v\":4}\n").unwrap();
    assert!(shuffle::produce(&p, &c, &work, "job", "a3", &Control, &mut NoopObserver).is_err());
    assert!(!shuffle::manifest(&work, "a3").exists());
    std::fs::remove_dir_all(root).unwrap();
}
