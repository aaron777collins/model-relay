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

/// A value, usually a store, kept together with the temp folder its files
/// live in. It derefs to the value. The value drops first, so a store that
/// flushes on drop writes before the folder is removed.
pub(crate) struct InTempDir<T> {
    value: T,
    _dir: TempDir,
}

impl<T> InTempDir<T> {
    /// Build the value from a file named `name`.json in a fresh folder.
    pub(crate) fn open(tag: &str, name: &str, build: impl FnOnce(PathBuf) -> T) -> Self {
        let dir = TempDir::new(tag);
        InTempDir { value: build(dir.file(name)), _dir: dir }
    }
}

impl<T> std::ops::Deref for InTempDir<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.value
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

    #[test]
    fn a_held_value_drops_before_its_folder_goes() {
        struct WritesOnDrop(PathBuf);
        impl Drop for WritesOnDrop {
            fn drop(&mut self) {
                std::fs::write(&self.0, b"{}").expect("the folder was gone before the value dropped");
            }
        }
        let held = InTempDir::open("held", "store", WritesOnDrop);
        let folder = held.0.parent().unwrap().to_path_buf();
        drop(held);
        assert!(!folder.exists(), "the folder outlived its value");
    }
}
