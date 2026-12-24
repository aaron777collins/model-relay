//! Deferred JSON persistence shared by the hub's stores.
//!
//! The usage, ledger, exchange, availability and abuse stores keep their
//! state in memory. A mutation marks the store's [`JsonFile`] dirty and
//! returns without touching the disk. A saver task ([`spawn_saver`]) writes
//! each dirty store every few seconds on the blocking pool, and relayd writes
//! them once more when it is told to stop. Dropping a store also writes it.
//!
//! These stores used to rewrite their whole file, pretty-printed, on every
//! mutation, inline on the async runtime and under the store lock. One
//! finished request did six to eight such writes on the worker's socket
//! loop. A hard crash can now lose the last few seconds of changes.
//!
//! Each write is atomic (a temporary file, then a rename) and compact JSON.
//! On unix the temporary file is created owner-only, so no extra
//! `set_permissions` call is needed per write.

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::Serialize;

/// A store whose pending changes can be written to disk.
pub trait Flush: Send + Sync + 'static {
    /// Write pending changes, if any. Blocking: call it off the runtime.
    fn flush(&self) -> io::Result<()>;
}

/// The file behind one store: where it lives, whether it has unwritten
/// changes, and how many writes it has done.
pub struct JsonFile {
    /// None for an in-memory store, which never writes.
    path: Option<PathBuf>,
    dirty: AtomicBool,
    /// Held for a whole flush (snapshot through rename) so two flushes can
    /// neither share the temporary file nor land an older snapshot last.
    write_lock: Mutex<()>,
    writes: AtomicU64,
}

impl JsonFile {
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self::with_path(Some(path.into()))
    }

    /// A file that is never written (stores opened without persistence).
    pub fn in_memory() -> Self {
        Self::with_path(None)
    }

    fn with_path(path: Option<PathBuf>) -> Self {
        Self {
            path,
            dirty: AtomicBool::new(false),
            write_lock: Mutex::new(()),
            writes: AtomicU64::new(0),
        }
    }

    /// Record that the store changed. Call it while still holding the
    /// store's own lock, after the change.
    pub fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Release);
    }

    pub fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    /// Completed file writes since open.
    pub fn writes(&self) -> u64 {
        self.writes.load(Ordering::Relaxed)
    }

    /// Write `snapshot()` if anything changed since the last flush.
    /// `snapshot` should lock the store and copy its data, so the store lock
    /// is held only for the copy, never for the write. On failure the file
    /// stays dirty and the next flush tries again.
    pub fn flush<T: Serialize>(&self, snapshot: impl FnOnce() -> T) -> io::Result<()> {
        let Some(path) = &self.path else {
            self.dirty.store(false, Ordering::Release);
            return Ok(());
        };
        let _writing = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        // Cleared before the copy: a change that lands after this point
        // either makes it into the copy or marks the file dirty again.
        if !self.dirty.swap(false, Ordering::AcqRel) {
            return Ok(());
        }
        let written = write_json(path, &snapshot());
        match &written {
            Ok(()) => {
                self.writes.fetch_add(1, Ordering::Relaxed);
            }
            Err(_) => self.mark_dirty(),
        }
        written
    }
}

/// Write `value` to `path` as compact JSON, atomically: a temporary file
/// (owner-only on unix) renamed over the target.
pub fn write_json<T: Serialize + ?Sized>(path: &Path, value: &T) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let raw = serde_json::to_vec(value)?;
    let temporary = path.with_extension("tmp");
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(&temporary)?.write_all(&raw)?;
    fs::rename(&temporary, path)
}

/// Spawn a task that flushes `store` every `every` on the blocking pool.
/// Errors are logged and retried on the next tick. Aborting the task never
/// leaves a partial file, because each write is atomic.
pub fn spawn_saver(name: &'static str, store: Arc<dyn Flush>, every: Duration) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(every);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tick.tick().await;
            flush_off_runtime(name, store.clone()).await;
        }
    })
}

/// Flush `store` once on the blocking pool and log any error.
pub async fn flush_off_runtime(name: &'static str, store: Arc<dyn Flush>) {
    match tokio::task::spawn_blocking(move || store.flush()).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!("{name} flush failed: {e}"),
        Err(e) => tracing::warn!("{name} flush task failed: {e}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(name: &str) -> PathBuf {
        std::env::temp_dir().join(format!("persist-test-{name}-{}.json", std::process::id()))
    }

    #[test]
    fn flush_writes_compact_json_only_when_dirty() {
        let path = temp_path("dirty");
        let _ = fs::remove_file(&path);
        let file = JsonFile::new(&path);
        file.flush(|| serde_json::json!({"a": 1})).unwrap();
        assert!(!path.exists(), "a clean file must not be written");
        file.mark_dirty();
        file.flush(|| serde_json::json!({"a": [1, 2]})).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), r#"{"a":[1,2]}"#);
        assert_eq!(file.writes(), 1);
        assert!(!file.is_dirty());
        file.flush(|| serde_json::json!({"a": 3})).unwrap();
        assert_eq!(file.writes(), 1, "nothing changed, so nothing is written");
        let _ = fs::remove_file(&path);
    }

    #[cfg(unix)]
    #[test]
    fn written_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let path = temp_path("mode");
        let _ = fs::remove_file(&path);
        write_json(&path, &serde_json::json!({})).unwrap();
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn failed_flush_stays_dirty() {
        // A directory where the file should be makes the rename fail.
        let path = temp_path("blocked");
        let _ = fs::remove_file(&path);
        fs::create_dir_all(path.join("child")).unwrap();
        let file = JsonFile::new(&path);
        file.mark_dirty();
        assert!(file.flush(|| 1).is_err());
        assert!(file.is_dirty(), "a failed write must be retried");
        assert_eq!(file.writes(), 0);
        let _ = fs::remove_dir_all(&path);
        let _ = fs::remove_file(path.with_extension("tmp"));
    }

    #[test]
    fn in_memory_file_never_writes() {
        let file = JsonFile::in_memory();
        file.mark_dirty();
        file.flush(|| 1).unwrap();
        assert!(!file.is_dirty());
        assert_eq!(file.writes(), 0);
    }

    struct Counter(JsonFile);

    impl Flush for Counter {
        fn flush(&self) -> io::Result<()> {
            self.0.flush(|| 7)
        }
    }

    #[tokio::test]
    async fn saver_writes_pending_changes() {
        let path = temp_path("saver");
        let _ = fs::remove_file(&path);
        let store = Arc::new(Counter(JsonFile::new(&path)));
        store.0.mark_dirty();
        let saver = spawn_saver("test", store.clone(), Duration::from_millis(10));
        for _ in 0..200 {
            if store.0.writes() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        saver.abort();
        assert_eq!(store.0.writes(), 1);
        assert_eq!(fs::read_to_string(&path).unwrap(), "7");
        let _ = fs::remove_file(&path);
    }
}
