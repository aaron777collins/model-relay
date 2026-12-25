//! Helpers shared by the unit tests.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

/// A fresh folder in the system temp directory, removed with everything in
/// it when this is dropped.
///
/// Each call gets its own folder (process id plus a counter), so tests that
/// run in parallel never share a store file, even with the same tag.
pub(crate) struct TempDir(PathBuf);

impl TempDir {
    pub(crate) fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let seq = SEQ.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir()
            .join(format!("model-relay-test-{tag}-{}-{seq}", std::process::id()));
        // A folder left by a crashed run with a reused pid starts empty.
        let _ = std::fs::remove_dir_all(&path);
        std::fs::create_dir_all(&path).expect("create test temp folder");
        TempDir(path)
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0
    }

    /// The path of `name`.json inside this folder.
    pub(crate) fn file(&self, name: &str) -> PathBuf {
        self.0.join(format!("{name}.json"))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

mod tests {
    use super::*;

    #[test]
    fn same_tag_gets_a_separate_folder() {
        let a = TempDir::new("same");
        let b = TempDir::new("same");
        assert_ne!(a.path(), b.path());
        assert_ne!(a.file("ledger"), b.file("ledger"));
    }

    #[test]
    fn drop_removes_the_folder_and_its_files() {
        let dir = TempDir::new("drop");
        let path = dir.path().to_path_buf();
        std::fs::write(dir.file("ledger"), b"{}").unwrap();
        std::fs::write(path.join("ledger.json.bak"), b"{}").unwrap();
        drop(dir);
        assert!(!path.exists(), "the folder outlived its TempDir");
    }
}
