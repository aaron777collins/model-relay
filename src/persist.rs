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
//! Each write is atomic and durable: a temporary file, synced to disk, then
//! renamed over the target, then the directory is synced. On unix the
//! temporary file is created owner-only, so no extra `set_permissions` call
//! is needed per write. The file being replaced is kept as `<name>.bak`.
//!
//! Opening a store goes through [`load`]: a file that does not parse (empty
//! or cut short after a power cut, say) is moved aside as
//! `<name>.corrupt-<ms>` and `<name>.bak` is used instead. When the backup is
//! unreadable too, a statistics store starts empty and an authoritative one
//! (owners, keys, ledgers) refuses to open, leaving both files untouched.
//!
//! A write that fails is logged as an error naming the file, then again at
//! most every [`FAILURE_LOG_EVERY`] while it keeps failing, and once more
//! when it works again. [`persistence_ok`] is false while any file's last
//! write failed; `/healthz` reports it. A data directory that cannot be
//! written used to leave the stores running in memory with no log line, and
//! a restart lost everything since.

use std::collections::HashMap;
use std::ffi::OsStr;
use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::de::DeserializeOwned;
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
    /// Held for a whole flush (snapshot through rename) so two flushes of
    /// one store can never land an older snapshot last.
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

/// A temporary file next to `path` that no other write uses, in this
/// process or another: `<name>.<pid>.<n>.tmp`. A shared name let two
/// overlapping writes mix their bytes in one file and publish the result.
fn temporary_path(path: &Path) -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(format!(".{}.{n}.tmp", std::process::id()));
    path.with_file_name(name)
}

/// `path` with `suffix` added to its file name: `usage.json` -> `usage.json.bak`.
fn sibling(path: &Path, suffix: impl AsRef<OsStr>) -> PathBuf {
    let mut name = path.file_name().unwrap_or_default().to_os_string();
    name.push(suffix);
    path.with_file_name(name)
}

/// Where the previous version of `path` is kept.
pub fn backup_path(path: &Path) -> PathBuf {
    sibling(path, ".bak")
}

/// Write `value` to `path` as compact JSON. See [`write_bytes`].
pub fn write_json<T: Serialize + ?Sized>(path: &Path, value: &T) -> io::Result<()> {
    let written = serde_json::to_vec(value)
        .map_err(io::Error::from)
        .and_then(|raw| replace_file(path, &raw));
    note_outcome(path, written)
}

/// Replace `path` with `raw`, atomically and durably: a temporary file
/// (owner-only on unix) is written and synced, the current file is kept as
/// `<name>.bak`, the temporary file is renamed over the target, and the
/// directory is synced so the rename itself survives a power cut. A failed
/// write removes its temporary file, and is logged (see [`persistence_ok`]).
pub fn write_bytes(path: &Path, raw: &[u8]) -> io::Result<()> {
    note_outcome(path, replace_file(path, raw))
}

/// How often a write that keeps failing is logged again.
pub const FAILURE_LOG_EVERY: Duration = Duration::from_secs(600);

/// A file whose last write failed.
struct Failing {
    attempts: u64,
    last_logged: Instant,
}

/// Files whose last write failed, by path.
fn failing() -> std::sync::MutexGuard<'static, HashMap<PathBuf, Failing>> {
    static FAILING: OnceLock<Mutex<HashMap<PathBuf, Failing>>> = OnceLock::new();
    FAILING.get_or_init(Default::default).lock().unwrap_or_else(|e| e.into_inner())
}

/// Log a failed write of `path` (rate-limited) or its recovery, and keep
/// [`persistence_ok`] up to date. Returns `outcome` unchanged.
fn note_outcome(path: &Path, outcome: io::Result<()>) -> io::Result<()> {
    let mut failing = failing();
    match &outcome {
        Ok(()) => {
            if let Some(was) = failing.remove(path) {
                tracing::info!("{} is being saved again, after {} failed writes", path.display(), was.attempts);
            }
        }
        Err(e) => match failing.get_mut(path) {
            None => {
                tracing::error!(
                    "cannot save {}: {e}. Its changes are kept in memory and lost on restart until a write works",
                    path.display(),
                );
                failing.insert(path.to_path_buf(), Failing { attempts: 1, last_logged: Instant::now() });
            }
            Some(was) => {
                was.attempts += 1;
                if was.last_logged.elapsed() >= FAILURE_LOG_EVERY {
                    tracing::error!("still cannot save {} after {} tries: {e}", path.display(), was.attempts);
                    was.last_logged = Instant::now();
                }
            }
        },
    }
    outcome
}

/// True unless some file's last write failed. A failed file counts until a
/// later write of it works.
pub fn persistence_ok() -> bool {
    failing().is_empty()
}

/// Files whose last write failed.
pub fn failing_files() -> Vec<PathBuf> {
    failing().keys().cloned().collect()
}

fn replace_file(path: &Path, raw: &[u8]) -> io::Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty());
    if let Some(parent) = parent {
        fs::create_dir_all(parent)?;
    }
    let temporary = temporary_path(path);
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let written = options
        .open(&temporary)
        .and_then(|mut file| {
            file.write_all(raw)?;
            // Without this a rename can reach the disk before the data,
            // leaving an empty file after a power cut.
            file.sync_all()
        })
        .and_then(|()| {
            keep_backup(path);
            fs::rename(&temporary, path)
        });
    if written.is_err() {
        let _ = fs::remove_file(&temporary);
        return written;
    }
    sync_dir(parent.unwrap_or(Path::new(".")));
    Ok(())
}

/// Make `<name>.bak` the current `path`, if there is one. A hard link costs
/// no copy; a filesystem without them gets a copy. Best effort: a missing
/// backup must not stop the write itself.
fn keep_backup(path: &Path) {
    let backup = backup_path(path);
    let staging = temporary_path(&backup);
    let staged = fs::hard_link(path, &staging)
        .or_else(|e| match e.kind() {
            io::ErrorKind::NotFound => Err(e),
            _ => fs::copy(path, &staging).map(|_| ()),
        })
        .and_then(|()| fs::rename(&staging, &backup));
    match staged {
        Ok(()) => {}
        // The first write: nothing to keep.
        Err(e) if e.kind() == io::ErrorKind::NotFound && !path.exists() => {}
        Err(e) => {
            let _ = fs::remove_file(&staging);
            tracing::warn!("cannot keep a backup of {}: {e}", path.display());
        }
    }
}

/// Sync a directory so a rename in it is on disk. Best effort: some
/// filesystems refuse, and Windows cannot open a directory this way.
fn sync_dir(dir: &Path) {
    #[cfg(unix)]
    if let Ok(dir) = fs::File::open(dir) {
        let _ = dir.sync_all();
    }
    #[cfg(not(unix))]
    let _ = dir;
}

/// What [`load`] does when a store's file and its backup are both unreadable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IfUnreadable {
    /// Statistics that rebuild themselves: log it and start empty.
    StartEmpty,
    /// Accounts and balances: refuse to open, so nothing is lost silently.
    Fail,
}

/// Read the store at `path`. `parse` turns the bytes into data and rejects
/// anything malformed. `Ok(None)` means start empty: there is no file, or it
/// and its backup are both unreadable and `if_unreadable` allows that.
///
/// A file that does not parse is renamed to `<name>.corrupt-<ms>` and
/// `<name>.bak` is used instead. An error reading the file (permissions,
/// say) is returned as it is: that is not corruption.
pub fn load<T>(
    path: &Path,
    if_unreadable: IfUnreadable,
    parse: impl Fn(&[u8]) -> Result<T, String>,
) -> io::Result<Option<T>> {
    let raw = match fs::read(path) {
        Ok(raw) => raw,
        // As before: anything that does not exist (a missing parent, or a
        // parent that is a file) means start empty.
        Err(_) if !path.exists() => return Ok(None),
        Err(e) => return Err(e),
    };
    let problem = match parse(&raw) {
        Ok(data) => return Ok(Some(data)),
        Err(problem) => problem,
    };
    let backup = backup_path(path);
    let from_backup = match fs::read(&backup) {
        Ok(raw) => parse(&raw).map_err(|e| format!("its backup {} is unreadable too: {e}", backup.display())),
        Err(e) if e.kind() == io::ErrorKind::NotFound => Err("there is no backup".to_string()),
        Err(e) => Err(format!("cannot read its backup {}: {e}", backup.display())),
    };
    if let (Err(why), IfUnreadable::Fail) = (&from_backup, if_unreadable) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} is corrupt ({problem}) and {why}", path.display()),
        ));
    }
    let moved = quarantine(path)?;
    match from_backup {
        Ok(data) => {
            tracing::error!(
                "{} is corrupt ({problem}); moved it to {} and loaded {}",
                path.display(), moved.display(), backup.display(),
            );
            Ok(Some(data))
        }
        Err(why) => {
            tracing::error!(
                "{} is corrupt ({problem}) and {why}; moved it to {} and started empty",
                path.display(), moved.display(),
            );
            Ok(None)
        }
    }
}

/// [`load`] for a file that is plain JSON of type `T`.
pub fn load_json<T: DeserializeOwned>(path: &Path, if_unreadable: IfUnreadable) -> io::Result<Option<T>> {
    load(path, if_unreadable, |raw| serde_json::from_slice(raw).map_err(|e| e.to_string()))
}

/// Move a bad file aside as `<name>.corrupt-<ms>` so the next write cannot
/// replace it and someone can still look at it.
fn quarantine(path: &Path) -> io::Result<PathBuf> {
    let ms = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_millis()).unwrap_or_default();
    let mut target = sibling(path, format!(".corrupt-{ms}"));
    let mut n = 1;
    while target.exists() {
        target = sibling(path, format!(".corrupt-{ms}-{n}"));
        n += 1;
    }
    fs::rename(path, &target)?;
    Ok(target)
}

/// Spawn a task that flushes `store` every `every` on the blocking pool.
/// A failed write is retried on the next tick. Aborting the task never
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
        // The write already logged it, naming the file, rate-limited.
        Ok(Err(e)) => tracing::debug!("{name} flush failed: {e}"),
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
        remove_all(&path);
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
        remove_all(&path);
    }

    #[cfg(unix)]
    #[test]
    fn written_file_is_owner_only() {
        use std::os::unix::fs::PermissionsExt;
        let path = temp_path("mode");
        remove_all(&path);
        write_json(&path, &serde_json::json!({})).unwrap();
        let mode = fs::metadata(&path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600);
        remove_all(&path);
    }

    #[test]
    fn failed_flush_stays_dirty() {
        // A directory where the file should be makes the rename fail.
        let path = temp_path("blocked");
        remove_all(&path);
        fs::create_dir_all(path.join("child")).unwrap();
        let file = JsonFile::new(&path);
        file.mark_dirty();
        assert!(file.flush(|| 1).is_err());
        assert!(file.is_dirty(), "a failed write must be retried");
        assert_eq!(file.writes(), 0);
        let _ = fs::remove_dir_all(&path);
        let dir = path.parent().unwrap();
        let stem = path.file_name().unwrap().to_string_lossy().into_owned();
        let leftovers: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .filter_map(|e| e.ok())
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with(&stem) && name.ends_with(".tmp"))
            .collect();
        assert!(leftovers.is_empty(), "a failed write left {leftovers:?}");
    }

    /// Log lines written while a test runs, for asserting on them.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl Write for Captured {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl Captured {
        fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync {
            let writer = self.clone();
            tracing_subscriber::fmt()
                .with_writer(move || writer.clone())
                .with_ansi(false)
                .with_max_level(tracing::Level::INFO)
                .finish()
        }

        fn text(&self) -> String {
            String::from_utf8_lossy(&self.0.lock().unwrap()).into_owned()
        }
    }

    // A write that failed used to be dropped with no log line, so a data
    // directory nobody could write left every store in memory only.
    #[test]
    fn a_failing_write_is_logged_once_by_path_and_so_is_its_recovery() {
        let blocker = temp_path("log-blocker");
        let _ = fs::remove_dir_all(&blocker);
        // A plain file where the directory should be: every write fails.
        fs::write(&blocker, b"").unwrap();
        let path = blocker.join("store.json");
        let logs = Captured::default();
        tracing::subscriber::with_default(logs.subscriber(), || {
            // tracing caches, per callsite and process-wide, whether anyone
            // listens. Another test thread can register this file's log
            // callsites (with no subscriber) at the same moment this one
            // installs its own, and the "never" verdict sticks, so the
            // INFO line went missing about 1 run in 9 under load. Rebuild
            // the cache now that this thread's subscriber is in place.
            tracing::callsite::rebuild_interest_cache();
            for _ in 0..3 {
                assert!(write_json(&path, &1).is_err());
            }
            assert!(failing_files().contains(&path));
            assert!(!persistence_ok());
            fs::remove_file(&blocker).unwrap();
            tracing::callsite::rebuild_interest_cache();
            write_json(&path, &2).unwrap();
        });
        assert!(!failing_files().contains(&path), "a write that works clears the failure");
        let text = logs.text();
        let errors: Vec<&str> = text.lines().filter(|line| line.contains("ERROR")).collect();
        assert_eq!(errors.len(), 1, "three failures in a row must log once: {text}");
        assert!(errors[0].contains(&format!("cannot save {}", path.display())), "{text}");
        assert!(
            text.lines().any(|line| line.contains("INFO") && line.contains("saved again, after 3 failed writes")),
            "{text}",
        );
        fs::remove_dir_all(&blocker).unwrap();
    }

    // Two files on the same path (or any two writers to one target) used to
    // share one temporary file. Overlapping writes interleaved their bytes
    // in it, and the second rename failed because the first had moved it.
    #[test]
    fn overlapping_writers_to_one_path_never_corrupt_it() {
        let path = temp_path("overlap");
        remove_all(&path);
        let writers: Vec<_> = (0..4u64)
            .map(|id| {
                let path = path.clone();
                std::thread::spawn(move || {
                    let file = JsonFile::new(&path);
                    let payload: Vec<u64> = vec![id; 50_000];
                    for _ in 0..30 {
                        file.mark_dirty();
                        file.flush(|| payload.clone()).expect("every write must land");
                    }
                })
            })
            .collect();
        for w in writers {
            w.join().unwrap();
        }
        let text = fs::read_to_string(&path).unwrap();
        let read: Vec<u64> = serde_json::from_str(&text).expect("the file must parse");
        assert_eq!(read.len(), 50_000);
        assert!(read.iter().all(|v| *v == read[0]), "bytes from two writes were mixed");
        remove_all(&path);
    }

    /// Remove `path` and everything written next to it (backups,
    /// quarantined copies).
    fn remove_all(path: &Path) {
        let stem = path.file_name().unwrap().to_string_lossy().into_owned();
        for entry in fs::read_dir(path.parent().unwrap()).unwrap().flatten() {
            if entry.file_name().to_string_lossy().starts_with(&stem) {
                let _ = fs::remove_file(entry.path());
            }
        }
    }

    fn quarantined(path: &Path) -> Vec<PathBuf> {
        let prefix = format!("{}.corrupt-", path.file_name().unwrap().to_string_lossy());
        fs::read_dir(path.parent().unwrap())
            .unwrap()
            .flatten()
            .filter(|e| e.file_name().to_string_lossy().starts_with(&prefix))
            .map(|e| e.path())
            .collect()
    }

    #[test]
    fn a_write_keeps_the_previous_file_as_backup() {
        let path = temp_path("backup");
        remove_all(&path);
        write_json(&path, &1).unwrap();
        assert!(!backup_path(&path).exists(), "the first write has nothing to keep");
        write_json(&path, &2).unwrap();
        write_json(&path, &3).unwrap();
        assert_eq!(fs::read_to_string(&path).unwrap(), "3");
        assert_eq!(fs::read_to_string(backup_path(&path)).unwrap(), "2");
        remove_all(&path);
    }

    // An empty file is what a power cut can leave after a rename that
    // reached the disk before the data did.
    #[test]
    fn a_corrupt_file_is_moved_aside_and_the_backup_used() {
        for policy in [IfUnreadable::StartEmpty, IfUnreadable::Fail] {
            let path = temp_path("fallback");
            remove_all(&path);
            write_json(&path, &vec![1, 2]).unwrap();
            write_json(&path, &vec![1, 2, 3]).unwrap();
            fs::write(&path, b"").unwrap();
            let loaded: Option<Vec<u32>> = load_json(&path, policy).unwrap();
            assert_eq!(loaded, Some(vec![1, 2]), "{policy:?} must use the backup");
            assert!(!path.exists(), "the bad file must be moved aside");
            let moved = quarantined(&path);
            assert_eq!(moved.len(), 1);
            assert_eq!(fs::read(&moved[0]).unwrap(), b"");
            // The next write must not turn the bad file into the backup.
            write_json(&path, &vec![4]).unwrap();
            assert_eq!(fs::read_to_string(backup_path(&path)).unwrap(), "[1,2]");
            remove_all(&path);
        }
    }

    #[test]
    fn a_statistics_store_with_no_good_copy_starts_empty() {
        let path = temp_path("start-empty");
        remove_all(&path);
        fs::write(&path, b"{").unwrap();
        let loaded: Option<Vec<u32>> = load_json(&path, IfUnreadable::StartEmpty).unwrap();
        assert_eq!(loaded, None);
        assert!(!path.exists());
        assert_eq!(quarantined(&path).len(), 1);
        remove_all(&path);
    }

    #[test]
    fn an_authoritative_store_with_no_good_copy_fails_and_touches_nothing() {
        let path = temp_path("fail");
        remove_all(&path);
        fs::write(&path, b"{").unwrap();
        fs::write(backup_path(&path), b"[1,").unwrap();
        let err = load_json::<Vec<u32>>(&path, IfUnreadable::Fail).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("backup"), "unexpected error: {err}");
        assert_eq!(fs::read(&path).unwrap(), b"{");
        assert_eq!(fs::read(backup_path(&path)).unwrap(), b"[1,");
        assert!(quarantined(&path).is_empty());
        remove_all(&path);
    }

    #[test]
    fn a_rejected_entry_counts_as_corrupt() {
        let path = temp_path("rejected");
        remove_all(&path);
        write_json(&path, &vec![1]).unwrap();
        write_json(&path, &vec![-1]).unwrap();
        let positive = |raw: &[u8]| {
            let values: Vec<i32> = serde_json::from_slice(raw).map_err(|e| e.to_string())?;
            if values.iter().any(|v| *v < 0) {
                return Err("negative".to_string());
            }
            Ok(values)
        };
        assert_eq!(load(&path, IfUnreadable::Fail, positive).unwrap(), Some(vec![1]));
        remove_all(&path);
    }

    #[test]
    fn a_missing_file_is_empty_and_a_read_error_is_not_corruption() {
        let path = temp_path("unreadable");
        remove_all(&path);
        assert_eq!(load_json::<u32>(&path, IfUnreadable::Fail).unwrap(), None);
        fs::create_dir_all(&path).unwrap();
        assert!(load_json::<u32>(&path, IfUnreadable::StartEmpty).is_err());
        assert!(path.is_dir(), "a file that cannot be read must stay where it is");
        let _ = fs::remove_dir_all(&path);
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
        remove_all(&path);
        let store = Arc::new(Counter(JsonFile::new(&path)));
        store.0.mark_dirty();
        let saver = spawn_saver("test", store.clone(), Duration::from_millis(10));
        // Up to 10 seconds: under a heavily loaded full suite the 2 second
        // wait this test had ran out before the saver's first tick.
        for _ in 0..1000 {
            if store.0.writes() > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        saver.abort();
        assert_eq!(store.0.writes(), 1);
        assert_eq!(fs::read_to_string(&path).unwrap(), "7");
        remove_all(&path);
    }
}
