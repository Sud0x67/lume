use lume_engine::cleanup_sort_orphans;
use std::fs::{self, File};
#[test]
fn startup_cleanup_skips_live_lineages_unknown_files_and_links() {
    let root = std::env::temp_dir().join(format!(
        "lume-sort-cleanup-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let lineage = root.join("job-owned");
    let work = lineage.join("working-sort");
    let owned = work.join(format!("attempt-{}", "a".repeat(32)));
    fs::create_dir_all(&owned).unwrap();
    let path = owned.join("run-00000000000000000001.lsort");
    fs::write(&path, b"abandoned working data").unwrap();
    let lock = File::options()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(lineage.join("writer.lock"))
        .unwrap();
    lock.try_lock().unwrap();
    let cleaned = cleanup_sort_orphans(&root);
    assert_eq!(cleaned.unlinked_files, 0);
    assert!(path.exists());
    drop(lock);
    let foreign = work.join(format!("attempt-{}", "b".repeat(32)));
    fs::create_dir(&foreign).unwrap();
    let unknown = foreign.join("user-file");
    fs::write(&unknown, b"must remain").unwrap();
    #[cfg(unix)]
    {
        let target = root.join("foreign-target");
        fs::create_dir(&target).unwrap();
        fs::write(target.join("file"), b"must remain").unwrap();
        std::os::unix::fs::symlink(&target, work.join(format!("attempt-{}", "c".repeat(32))))
            .unwrap();
    }
    let cleaned = cleanup_sort_orphans(&root);
    assert_eq!(cleaned.unlinked_files, 1);
    assert_eq!(cleaned.unlinked_bytes, 22);
    assert!(!owned.exists());
    assert!(unknown.exists());
    fs::remove_dir_all(root).unwrap();
}
