//! Offline metadata/runtime-version audit; never opens a Source or writes state.
use lume_application::ExecutionControl;
use lume_engine::keyed_sql_commit;

struct NoCancel;
impl ExecutionControl for NoCancel {
    fn cancelled(&self) -> bool {
        false
    }
}
fn main() {
    let path = std::env::args().nth(1).expect("decision path required");
    let result = match keyed_sql_commit::read_metadata(&path, &NoCancel) {
        Ok(d) => serde_json::json!({
            "metadata_accepted": true,
            "version": d.version,
            "runtime_accepted": d.validate_runtime_version().is_ok(),
        }),
        Err(e) => serde_json::json!({"metadata_accepted":false,"error":e.to_string()}),
    };
    println!("{result}");
}
