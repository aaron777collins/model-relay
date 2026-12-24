use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::persist::{Flush, JsonFile};

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct KeyUsage {
    pub requests: u64,
    pub prompt_tokens: u64,
    pub completion_tokens: u64,
    pub cached_tokens: u64,
    pub last_used_at: f64,
}

impl KeyUsage {
    pub fn total_tokens(&self) -> u64 {
        self.prompt_tokens.saturating_add(self.completion_tokens)
    }
}

#[derive(Default)]
struct Inner {
    records: HashMap<String, KeyUsage>,
}

/// Per-key usage counters. Mutations stay in memory; the shared saver
/// (`crate::persist`) writes the file every few seconds.
pub struct UsageStore {
    file: JsonFile,
    inner: Mutex<Inner>,
}

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or_default()
}

impl UsageStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, std::io::Error> {
        let path = path.as_ref().to_path_buf();
        let store = Self { file: JsonFile::new(&path), inner: Mutex::new(Inner::default()) };
        if path.exists() {
            let text = fs::read_to_string(&path)?;
            let data: HashMap<String, KeyUsage> = serde_json::from_str(&text)?;
            *store.lock() = Inner { records: data };
        }
        Ok(store)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Write pending changes to disk (blocking). See `crate::persist`.
    pub fn flush(&self) -> Result<(), std::io::Error> {
        self.file.flush(|| self.lock().records.clone())
    }

    /// Completed file writes since open.
    pub fn disk_writes(&self) -> u64 {
        self.file.writes()
    }

    pub fn record(&self, key_id: &str, prompt: Option<u64>, completion: u64, cached: Option<u64>) {
        let mut inner = self.lock();
        let entry = inner.records.entry(key_id.to_string()).or_default();
        entry.requests = entry.requests.saturating_add(1);
        entry.prompt_tokens = entry.prompt_tokens.saturating_add(prompt.unwrap_or(0));
        entry.completion_tokens = entry.completion_tokens.saturating_add(completion);
        entry.cached_tokens = entry.cached_tokens.saturating_add(cached.unwrap_or(0));
        entry.last_used_at = now();
        self.file.mark_dirty();
    }

    pub fn forget(&self, key_ids: &[String]) {
        let mut inner = self.lock();
        let before = inner.records.len();
        inner.records.retain(|id, _| !key_ids.iter().any(|k| k == id));
        if inner.records.len() != before {
            self.file.mark_dirty();
        }
    }

    pub fn snapshot(&self) -> HashMap<String, KeyUsage> {
        self.lock().records.clone()
    }
}

impl Flush for UsageStore {
    fn flush(&self) -> std::io::Result<()> {
        UsageStore::flush(self)
    }
}

impl Drop for UsageStore {
    /// Write what the saver has not written yet.
    fn drop(&mut self) {
        if let Err(e) = UsageStore::flush(self) {
            tracing::warn!("usage flush on drop failed: {e}");
        }
    }
}
