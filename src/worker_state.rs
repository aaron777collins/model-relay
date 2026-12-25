//! Worker health and pause state that outlives one connection.
//!
//! A worker's strikes, suspension, backoff ladder, hang failures and pause
//! flag live on its in-memory `WorkerState`. That entry is removed as soon
//! as the socket drops, so without this store a worker that reconnects, or
//! any worker after relayd restarts, came back clean: an owner's private
//! pause was lost and a quarantined bad worker went back into rotation.
//!
//! The store keeps the last known state per (owner, worker name). The core
//! writes it when a worker disconnects, when it is paused or un-paused, and
//! every reap tick for the workers that are connected. `attach` reads it
//! back for a worker that has no live twin. It is saved to disk with the
//! same deferred atomic write as the other stores (`crate::persist`).

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::persist::{self, Flush, IfUnreadable, JsonFile};

/// Strikes, suspension and hang failures are restored only from a record
/// this recent. Older ones describe a machine that has had a day to be
/// fixed.
pub const HEALTH_TTL_SECS: u64 = 24 * 3600;
/// A pause is a human decision (or a quarantine waiting for one), so it is
/// kept much longer. Records older than this are dropped.
pub const PAUSE_TTL_SECS: u64 = 30 * 24 * 3600;
/// A record whose state has not changed is still rewritten this often, so
/// its `saved_at` on disk stays close to the truth.
const REFRESH_SECS: u64 = 3600;

fn now_secs() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or_default()
}

/// The state one worker carries across reconnects and relayd restarts.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Retained {
    pub paused: bool,
    pub failures: u32,
    pub timeouts: u32,
    /// Epoch seconds; 0 when not suspended.
    pub suspended_until: u64,
    pub suspensions: u32,
    pub hang_failures: u32,
    pub owner_last_used_ms: u64,
    /// Epoch seconds when this record was written.
    pub saved_at: u64,
}

impl Retained {
    /// True when the fields that matter on disk are the same. The owner
    /// affinity stamp moves on every owner request and only matters for a
    /// few minutes, so a change to it alone does not rewrite the file.
    fn same_health(&self, other: &Retained) -> bool {
        Retained { owner_last_used_ms: 0, saved_at: 0, ..*self }
            == Retained { owner_last_used_ms: 0, saved_at: 0, ..*other }
    }
}

#[derive(Serialize, Deserialize)]
struct Entry {
    owner: String,
    name: String,
    #[serde(flatten)]
    state: Retained,
}

pub struct WorkerStateStore {
    file: JsonFile,
    inner: Mutex<HashMap<(String, String), Retained>>,
}

impl WorkerStateStore {
    /// Open the store at `path`, loading it when the file exists.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, std::io::Error> {
        let path = path.as_ref();
        let store = Self { file: JsonFile::new(path), inner: Mutex::new(HashMap::new()) };
        if let Some(entries) = persist::load_json::<Vec<Entry>>(path, IfUnreadable::StartEmpty)? {
            *store.lock() = entries.into_iter()
                .map(|entry| ((entry.owner, entry.name), entry.state))
                .collect();
        }
        Ok(store)
    }

    /// A store that is never written to disk.
    pub fn in_memory() -> Self {
        Self { file: JsonFile::in_memory(), inner: Mutex::new(HashMap::new()) }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<(String, String), Retained>> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Record `state` for (owner, name) as of `now` (epoch seconds).
    pub fn remember(&self, owner: &str, name: &str, state: Retained, now: u64) {
        let state = Retained { saved_at: now, ..state };
        let mut map = self.lock();
        let key = (owner.to_string(), name.to_string());
        let changed = map.get(&key).is_none_or(|old| {
            !old.same_health(&state) || now.saturating_sub(old.saved_at) >= REFRESH_SECS
        });
        map.insert(key, state);
        if changed {
            self.file.mark_dirty();
        }
    }

    /// The state to restore for (owner, name) at `now`, if any. Health
    /// fields older than [`HEALTH_TTL_SECS`] come back cleared; a record
    /// older than [`PAUSE_TTL_SECS`] is not used at all.
    pub fn recall(&self, owner: &str, name: &str, now: u64) -> Option<Retained> {
        let map = self.lock();
        let state = *map.get(&(owner.to_string(), name.to_string()))?;
        let age = now.saturating_sub(state.saved_at);
        if age > PAUSE_TTL_SECS {
            return None;
        }
        if age > HEALTH_TTL_SECS {
            return Some(Retained { paused: state.paused, saved_at: state.saved_at, ..Retained::default() });
        }
        Some(state)
    }

    /// Write pending changes to disk (blocking), dropping records older
    /// than [`PAUSE_TTL_SECS`]. See `crate::persist`.
    pub fn flush(&self) -> Result<(), std::io::Error> {
        self.file.flush(|| {
            let now = now_secs();
            let mut map = self.lock();
            map.retain(|_, state| now.saturating_sub(state.saved_at) <= PAUSE_TTL_SECS);
            map.iter()
                .map(|((owner, name), state)| Entry { owner: owner.clone(), name: name.clone(), state: *state })
                .collect::<Vec<_>>()
        })
    }
}

impl Flush for WorkerStateStore {
    fn flush(&self) -> std::io::Result<()> {
        WorkerStateStore::flush(self)
    }
}

impl Drop for WorkerStateStore {
    /// Write what the saver has not written yet.
    fn drop(&mut self) {
        if let Err(e) = WorkerStateStore::flush(self) {
            tracing::warn!("worker state flush on drop failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_path(tag: &str) -> std::path::PathBuf {
        let path = std::env::temp_dir().join(format!("worker-state-{tag}-{}.json", std::process::id()));
        let _ = fs::remove_file(&path);
        path
    }

    fn quarantined() -> Retained {
        Retained {
            paused: true, failures: 3, timeouts: 1, suspended_until: 4_000_000_000,
            suspensions: 2, hang_failures: 4, owner_last_used_ms: 1_000, saved_at: 0,
        }
    }

    #[test]
    fn a_corrupt_file_starts_empty() {
        let path = temp_path("corrupt");
        fs::write(&path, b"[{").unwrap();
        let store = WorkerStateStore::open(&path).expect("a corrupt worker state file must not block startup");
        assert_eq!(store.recall("alice", "gpu-box", now_secs()), None);
        assert!(!path.exists(), "the bad file must be moved aside");
    }

    #[test]
    fn state_survives_a_reopen() {
        let path = temp_path("reopen");
        let now = now_secs();
        {
            let store = WorkerStateStore::open(&path).unwrap();
            store.remember("alice", "gpu-box", quarantined(), now);
            store.flush().unwrap();
        }
        let store = WorkerStateStore::open(&path).unwrap();
        assert_eq!(store.recall("alice", "gpu-box", now), Some(Retained { saved_at: now, ..quarantined() }));
        assert_eq!(store.recall("alice", "other", now), None);
        assert_eq!(store.recall("bob", "gpu-box", now), None);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn old_records_lose_health_then_everything() {
        let store = WorkerStateStore::in_memory();
        store.remember("alice", "w", quarantined(), 1_000);
        let a_day_later = 1_000 + HEALTH_TTL_SECS + 1;
        let kept = store.recall("alice", "w", a_day_later).unwrap();
        assert!(kept.paused, "a pause outlives the health TTL");
        assert_eq!((kept.failures, kept.suspended_until, kept.suspensions, kept.hang_failures), (0, 0, 0, 0));
        assert_eq!(store.recall("alice", "w", 1_000 + PAUSE_TTL_SECS + 1), None);
    }

    #[test]
    fn only_health_changes_rewrite_the_file() {
        let path = temp_path("dirty");
        let store = WorkerStateStore::open(&path).unwrap();
        let now = now_secs();
        store.remember("alice", "w", quarantined(), now);
        store.flush().unwrap();
        assert_eq!(store.file.writes(), 1);
        let busier = Retained { owner_last_used_ms: 9_999, ..quarantined() };
        store.remember("alice", "w", busier, now + 10);
        assert!(!store.file.is_dirty(), "an owner request alone does not rewrite the file");
        assert_eq!(store.recall("alice", "w", now + 10).unwrap().owner_last_used_ms, 9_999,
            "but the latest stamp is kept in memory");
        store.remember("alice", "w", Retained { paused: false, ..busier }, now + 20);
        assert!(store.file.is_dirty(), "an un-pause is written");
        store.flush().unwrap();
        store.remember("alice", "w", Retained { paused: false, ..busier }, now + 20 + REFRESH_SECS);
        assert!(store.file.is_dirty(), "an unchanged record is refreshed hourly");
        let _ = fs::remove_file(&path);
    }
}
