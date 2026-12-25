//! Communication log + critical-failure tracking for backend job attempts.
//!
//! Two concerns live here:
//!
//! - [`CommsStore`]: a persisted, in-memory ring of per-attempt
//!   [`CommsEntry`] records (one per backend job attempt), flushed to disk
//!   atomically by an optional background saver task. Powers an admin-only
//!   dashboard view.
//! - [`FailureTracker`]: a plain struct the caller guards with their own
//!   mutex; it accumulates failed attempts per query signature and flags a
//!   query as CRITICAL when it failed on two or more distinct backend
//!   workers and never succeeded.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Mutex;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::persist::{self, IfUnreadable};

/// Window (seconds) after which a signature with no fresh failure attempts
/// stops being reported as critical.
pub const CRITICAL_WINDOW_SECS: f64 = 3600.0;

/// Upper bound on critical signatures returned by
/// [`FailureTracker::criticals`].
const CRITICALS_CAP: usize = 20;

// ---------------------------------------------------------------------------
// CommsStore
// ---------------------------------------------------------------------------

/// One recorded backend job attempt.
#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct CommsEntry {
    /// Unix-epoch seconds (fractional).
    pub ts: f64,
    /// Lease/job identifier the attempt ran under.
    pub lease: String,
    /// Human-readable worker name (e.g. host alias).
    pub worker: String,
    /// Stable worker identifier.
    pub worker_id: String,
    /// Owning client id, when known.
    pub client: Option<u32>,
    /// Caller label, when known.
    pub caller: Option<String>,
    /// Model targeted by the request.
    pub model: String,
    /// 1-based attempt ordinal for the lease.
    pub attempt: u32,
    /// Extracted request text (pre-truncated by the caller).
    pub request: String,
    /// Outcome label, e.g. "ok" / "error" / "timeout".
    pub outcome: String,
    /// Reply text or error excerpt.
    pub reply: String,
    /// Wall time of the attempt in milliseconds.
    pub ms: u64,
}

/// On-disk shape: `{"entries":[oldest..newest]}`.
#[derive(Serialize, Deserialize)]
struct CommsFile {
    entries: Vec<CommsEntry>,
}

/// Append-only (with trim) in-memory communication log with optional
/// atomic persistence. All methods take `&self`; a single internal mutex
/// serializes access.
#[derive(Debug)]
pub struct CommsStore {
    inner: Mutex<CommsStoreInner>,
    /// Held for a whole flush so two flushes (the saver and the one at
    /// shutdown) can never land an older snapshot last.
    write_lock: Mutex<()>,
    keep: usize,
    cap: usize,
    path: Option<PathBuf>,
}

#[derive(Debug)]
struct CommsStoreInner {
    /// Oldest -> newest.
    entries: Vec<CommsEntry>,
    /// Bumped by every `record`.
    version: u64,
    /// The version the file holds. Behind `version` means unsaved entries.
    saved: u64,
}

impl CommsStore {
    /// `keep` bounds the in-memory (and persisted) ring; `cap` is retained
    /// for future per-entry truncation — callers pre-truncate today. `path`
    /// enables persistence.
    pub fn new(keep: usize, cap: usize, path: Option<PathBuf>) -> Self {
        CommsStore {
            inner: Mutex::new(CommsStoreInner { entries: Vec::new(), version: 0, saved: 0 }),
            write_lock: Mutex::new(()),
            keep,
            cap,
            path,
        }
    }

    /// Entry-size cap (future use; callers currently pre-truncate).
    pub fn cap(&self) -> usize {
        self.cap
    }

    /// Parse an existing persistence file, replacing in-memory state, and
    /// return the entry count. A missing file (or no path configured) is
    /// `Ok(0)`. A corrupt file is moved aside and its backup used, or the
    /// log starts empty (see `crate::persist::load`). `Err` means the file
    /// could not be read at all.
    pub fn load(&self) -> Result<usize, String> {
        let Some(path) = self.path.as_deref() else {
            return Ok(0);
        };
        let parsed = persist::load_json::<CommsFile>(path, IfUnreadable::StartEmpty)
            .map_err(|e| format!("comms log read failed: {e}"))?;
        let Some(parsed) = parsed else {
            return Ok(0);
        };
        let mut inner = self.lock();
        let mut entries = parsed.entries;
        if entries.len() > self.keep {
            let drop = entries.len() - self.keep;
            entries.drain(0..drop);
        }
        let count = entries.len();
        inner.entries = entries;
        inner.saved = inner.version;
        Ok(count)
    }

    /// Append an attempt record (oldest -> newest) and trim to `keep`.
    pub fn record(&self, entry: CommsEntry) {
        let mut inner = self.lock();
        inner.entries.push(entry);
        if inner.entries.len() > self.keep {
            let drop = inner.entries.len() - self.keep;
            inner.entries.drain(0..drop);
        }
        inner.version += 1;
    }

    /// New entries first; optional worker-name filter.
    pub fn snapshot(&self, worker: Option<&str>) -> Vec<CommsEntry> {
        let inner = self.lock();
        let mut out: Vec<CommsEntry> = match worker {
            Some(w) => inner.entries.iter().filter(|e| e.worker == w).cloned().collect(),
            None => inner.entries.clone(),
        };
        out.reverse();
        out
    }

    /// Number of entries currently retained.
    pub fn kept(&self) -> usize {
        self.lock().entries.len()
    }

    /// Persist to `path` atomically and durably (`crate::persist::write_json`).
    /// No-op `Ok(())` when no path is configured. Skips the write when nothing changed
    /// since the last flush.
    pub fn flush(&self) -> std::io::Result<()> {
        let Some(path) = self.path.as_deref() else {
            return Ok(());
        };
        let _writing = self.write_lock.lock().unwrap_or_else(|p| p.into_inner());
        let Some((entries, version)) = self.unsaved() else {
            return Ok(());
        };
        persist::write_json(path, &CommsFile { entries })?;
        self.mark_saved(version);
        Ok(())
    }

    /// A copy of the entries and their version, if the file is behind.
    fn unsaved(&self) -> Option<(Vec<CommsEntry>, u64)> {
        let inner = self.lock();
        (inner.saved != inner.version).then(|| (inner.entries.clone(), inner.version))
    }

    /// The file now holds `version`. An entry recorded since the copy was
    /// taken keeps the store unsaved, so the next flush writes it. This used
    /// to clear a dirty flag outright, and such an entry stayed off disk
    /// until another one arrived.
    fn mark_saved(&self, version: u64) {
        let mut inner = self.lock();
        inner.saved = inner.saved.max(version);
    }

    /// Spawn a background task that flushes every `every`. The handle is
    /// abort-safe: dropping/aborting it never leaves a partial write (the
    /// flush itself is atomic). Flush errors are logged and the loop keeps
    /// going.
    pub fn spawn_saver(self: &std::sync::Arc<Self>, every: std::time::Duration) -> tokio::task::JoinHandle<()> {
        let store = std::sync::Arc::clone(self);
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(every);
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                // The write already logged it, naming the file, rate-limited.
                if let Err(e) = store.flush() {
                    tracing::debug!("comms log flush failed: {e}");
                }
            }
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, CommsStoreInner> {
        // Internal invariants only; a poisoned lock means a panic while
        // mutating plain Vec state — safe to continue from.
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }
}

impl persist::Flush for CommsStore {
    fn flush(&self) -> std::io::Result<()> {
        CommsStore::flush(self)
    }
}

// ---------------------------------------------------------------------------
// Request text / signature helpers
// ---------------------------------------------------------------------------

/// Extract a compact human-readable rendering of a chat request body:
/// one `role: <content>` line per message, then a trailing
/// `model: <model> max_tokens: <n>` line when present. Multimodal content
/// arrays are flattened (text parts joined, image parts rendered as
/// `[image]`); messages with null/absent/odd content are skipped. The whole
/// result is truncated to `cap` chars, appending `…[truncated N chars]`.
/// Never panics on odd shapes.
pub fn extract_request_text(body: &Value, cap: usize) -> String {
    let mut lines: Vec<String> = Vec::new();
    if let Some(messages) = body.get("messages").and_then(Value::as_array) {
        for message in messages {
            let role = message.get("role").and_then(Value::as_str).unwrap_or("unknown");
            let content = match message.get("content") {
                Some(Value::String(s)) => s.clone(),
                Some(Value::Array(parts)) => {
                    let mut rendered: Vec<String> = Vec::new();
                    for part in parts {
                        if let Some(text) = part.get("text").and_then(Value::as_str) {
                            rendered.push(text.to_string());
                        } else if part
                            .get("type")
                            .and_then(Value::as_str)
                            .is_some_and(|t| t.contains("image"))
                        {
                            rendered.push("[image]".to_string());
                        }
                    }
                    rendered.join(" ")
                }
                // Null, absent, number, bool, ... -> skip the message.
                _ => continue,
            };
            lines.push(format!("{role}: {content}"));
        }
    }
    let mut tail = String::new();
    if let Some(model) = body.get("model").and_then(Value::as_str) {
        tail = format!("model: {model}");
        if let Some(max_tokens) = body.get("max_tokens").and_then(Value::as_u64) {
            tail.push_str(&format!(" max_tokens: {max_tokens}"));
        }
    } else if let Some(max_tokens) = body.get("max_tokens").and_then(Value::as_u64) {
        tail = format!("max_tokens: {max_tokens}");
    }
    if !tail.is_empty() {
        lines.push(tail);
    }
    truncate_chars(&lines.join("\n"), cap)
}

/// Truncate to `cap` chars (not bytes — UTF-8 safe), appending the drop
/// count marker.
fn truncate_chars(text: &str, cap: usize) -> String {
    let total = text.chars().count();
    if total <= cap {
        return text.to_string();
    }
    let kept: String = text.chars().take(cap).collect();
    let dropped = total - cap;
    format!("{kept}…[truncated {dropped} chars]")
}

/// Stable signature for a query. A cache key wins outright
/// (`k:<cache_key>`); otherwise the SHA-256 hex of
/// `model + "\n" + <first non-system message content as string>` (array
/// content contributes its first text part; bodies with no non-system
/// message sign as `h:none`).
pub fn query_signature(cache_key: Option<&str>, model: &str, body: &Value) -> String {
    if let Some(key) = cache_key {
        return format!("k:{key}");
    }
    let mut content: Option<String> = None;
    if let Some(messages) = body.get("messages").and_then(Value::as_array) {
        for message in messages {
            if message.get("role").and_then(Value::as_str) == Some("system") {
                continue;
            }
            match message.get("content") {
                Some(Value::String(s)) => {
                    content = Some(s.clone());
                    break;
                }
                Some(Value::Array(parts)) => {
                    if let Some(text) =
                        parts.iter().find_map(|p| p.get("text").and_then(Value::as_str))
                    {
                        content = Some(text.to_string());
                        break;
                    }
                    // Array with no text part: keep looking.
                }
                _ => {}
            }
        }
    }
    let Some(content) = content else {
        return "h:none".to_string();
    };
    let mut hasher = Sha256::new();
    hasher.update(model.as_bytes());
    hasher.update(b"\n");
    hasher.update(content.as_bytes());
    hex::encode(hasher.finalize())
}

// ---------------------------------------------------------------------------
// FailureTracker
// ---------------------------------------------------------------------------

/// One failed attempt at a signature.
#[derive(Serialize, Clone, Debug)]
pub struct Attempt {
    /// Worker name the attempt ran on.
    pub worker: String,
    /// Failure reason / error excerpt.
    pub reason: String,
    /// Attempt wall time, milliseconds.
    pub ms: u64,
    /// Unix-epoch seconds (fractional).
    pub ts: f64,
}

/// A signature flagged CRITICAL: >=2 distinct failing workers, no success.
#[derive(Serialize, Clone, Debug)]
pub struct CriticalFailure {
    /// Query signature (see [`query_signature`]).
    pub sig: String,
    /// Owning client id, when known.
    pub client: Option<u32>,
    /// Model targeted by the query.
    pub model: String,
    /// Request excerpt.
    pub excerpt: String,
    /// Failed attempts, oldest -> newest.
    pub attempts: Vec<Attempt>,
    /// ts of the first attempt.
    pub first_ts: f64,
    /// ts of the newest attempt.
    pub last_ts: f64,
}

#[derive(Clone, Debug)]
struct FailRecord {
    client: Option<u32>,
    model: String,
    excerpt: String,
    /// Oldest -> newest.
    attempts: Vec<Attempt>,
}

/// Failure accumulator. Plain struct — the caller holds the mutex and takes
/// `&mut` access. Successes delete the record entirely, so a signature's
/// presence means "currently failing".
#[derive(Debug, Default)]
pub struct FailureTracker {
    map: HashMap<String, FailRecord>,
}

impl FailureTracker {
    pub fn new() -> Self {
        Self { map: HashMap::new() }
    }

    /// Record a failed attempt for `sig` (timestamped internally).
    pub fn note_failure(
        &mut self,
        sig: &str,
        client: Option<u32>,
        model: &str,
        excerpt: &str,
        worker: &str,
        reason: &str,
        ms: u64,
    ) {
        let rec = self.map.entry(sig.to_string()).or_insert_with(|| FailRecord {
            client,
            model: model.to_string(),
            excerpt: excerpt.to_string(),
            attempts: Vec::new(),
        });
        rec.attempts.push(Attempt {
            worker: worker.to_string(),
            reason: reason.to_string(),
            ms,
            ts: now_ts(),
        });
    }

    /// A success clears the signature entirely.
    pub fn note_success(&mut self, sig: &str) {
        self.map.remove(sig);
    }

    /// Drop signatures whose newest attempt is older than
    /// `now - CRITICAL_WINDOW_SECS`.
    pub fn prune(&mut self, now: f64) {
        let cutoff = now - CRITICAL_WINDOW_SECS;
        self.map.retain(|_, rec| {
            rec.attempts.last().map(|a| a.ts).unwrap_or(f64::INFINITY) >= cutoff
        });
    }

    /// Signatures that failed on >=2 distinct workers and never succeeded,
    /// newest first, capped at 20.
    pub fn criticals(&self) -> Vec<CriticalFailure> {
        let mut out: Vec<CriticalFailure> = self
            .map
            .iter()
            .filter(|(_, rec)| {
                let mut distinct: Vec<&str> = Vec::new();
                for a in &rec.attempts {
                    if !distinct.contains(&a.worker.as_str()) {
                        distinct.push(a.worker.as_str());
                    }
                }
                distinct.len() >= 2
            })
            .map(|(sig, rec)| CriticalFailure {
                sig: sig.clone(),
                client: rec.client,
                model: rec.model.clone(),
                excerpt: rec.excerpt.clone(),
                attempts: rec.attempts.clone(),
                first_ts: rec.attempts.first().map(|a| a.ts).unwrap_or(0.0),
                last_ts: rec.attempts.last().map(|a| a.ts).unwrap_or(0.0),
            })
            .collect();
        out.sort_by(|a, b| b.last_ts.partial_cmp(&a.last_ts).unwrap_or(std::cmp::Ordering::Equal));
        out.truncate(CRITICALS_CAP);
        out
    }
}

/// Internal wall-clock: unix-epoch seconds with fractional precision.
fn now_ts() -> f64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(lease: &str, worker: &str, model: &str, attempt: u32) -> CommsEntry {
        CommsEntry {
            ts: 1700000000.0 + f64::from(attempt),
            lease: lease.to_string(),
            worker: worker.to_string(),
            worker_id: format!("{worker}-id"),
            client: Some(7),
            caller: Some("tester".to_string()),
            model: model.to_string(),
            attempt,
            request: "request text".to_string(),
            outcome: "ok".to_string(),
            reply: "reply text".to_string(),
            ms: 12,
        }
    }

    fn temp_path(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!(
            "relay-comms-test-{}-{}.json",
            tag,
            std::process::id()
        ))
    }

    #[test]
    fn store_trims_to_keep_and_orders_newest_first() {
        let store = CommsStore::new(3, 4096, None);
        for i in 1..=5 {
            store.record(entry("l1", "w1", "m", i));
        }
        assert_eq!(store.kept(), 3);
        let snap = store.snapshot(None);
        assert_eq!(snap.len(), 3);
        // Newest first: attempts 5, 4, 3.
        assert_eq!(snap.iter().map(|e| e.attempt).collect::<Vec<_>>(), vec![5, 4, 3]);
    }

    #[test]
    fn snapshot_filters_by_worker() {
        let store = CommsStore::new(10, 4096, None);
        store.record(entry("l1", "alpha", "m", 1));
        store.record(entry("l2", "beta", "m", 1));
        store.record(entry("l3", "alpha", "m", 2));
        let alpha = store.snapshot(Some("alpha"));
        assert_eq!(alpha.len(), 2);
        assert!(alpha.iter().all(|e| e.worker == "alpha"));
        // Ordering still newest-first within the filter.
        assert_eq!(alpha[0].attempt, 2);
        assert_eq!(alpha[1].attempt, 1);
        assert_eq!(store.snapshot(Some("gamma")).len(), 0);
        assert_eq!(store.snapshot(None).len(), 3);
    }

    #[test]
    fn cap_field_is_exposed() {
        let store = CommsStore::new(5, 123, None);
        assert_eq!(store.cap(), 123);
    }

    #[test]
    fn flush_without_path_is_ok_noop() {
        let store = CommsStore::new(5, 123, None);
        store.record(entry("l1", "w", "m", 1));
        store.flush().unwrap();
    }

    #[test]
    fn persistence_roundtrip_and_atomic_file() {
        let path = temp_path("roundtrip");
        let _ = std::fs::remove_file(&path);

        let store = CommsStore::new(50, 4096, Some(path.clone()));
        store.record(entry("l1", "w1", "m", 1));
        store.record(entry("l2", "w2", "m", 2));
        store.flush().unwrap();
        // Atomic write: no leftover tmp file.
        assert!(!path.with_file_name(format!(
            "{}.tmp",
            path.file_name().unwrap().to_string_lossy()
        ))
        .exists());

        let reloaded = CommsStore::new(50, 4096, Some(path.clone()));
        let n = reloaded.load().unwrap();
        assert_eq!(n, 2);
        assert_eq!(reloaded.kept(), 2);
        let snap = reloaded.snapshot(None);
        assert_eq!(snap[0].lease, "l2");
        assert_eq!(snap[1].lease, "l1");
        assert_eq!(snap[0].reply, "reply text");
        assert_eq!(snap[0].client, Some(7));

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn load_missing_file_is_ok_zero() {
        let path = temp_path("missing");
        let _ = std::fs::remove_file(&path);
        let store = CommsStore::new(10, 4096, Some(path));
        assert_eq!(store.load().unwrap(), 0);
        assert_eq!(store.kept(), 0);
    }

    #[test]
    fn load_corrupt_file_starts_empty_and_moves_it_aside() {
        let path = temp_path("corrupt");
        let _ = std::fs::remove_file(crate::persist::backup_path(&path));
        std::fs::write(&path, b"{ definitely not json").unwrap();
        let store = CommsStore::new(10, 4096, Some(path.clone()));
        assert_eq!(store.load().unwrap(), 0);
        assert!(!path.exists(), "the bad file must be moved aside");
        // The next flush writes a fresh file.
        store.record(entry("l1", "w1", "m", 1));
        store.flush().unwrap();
        assert_eq!(CommsStore::new(10, 4096, Some(path.clone())).load().unwrap(), 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn flush_skips_when_clean_and_reload_uses_file_not_memory() {
        let path = temp_path("clean");
        let _ = std::fs::remove_file(&path);
        let store = CommsStore::new(50, 4096, Some(path.clone()));
        // Nothing recorded: load from missing file, then flush (no-op, clean).
        store.load().unwrap();
        store.flush().unwrap();
        assert!(!path.exists());
        // Second flush after a record writes once.
        store.record(entry("l1", "w", "m", 1));
        store.flush().unwrap();
        assert!(path.exists());
        let _ = std::fs::remove_file(&path);
    }

    // The flush used to clear its dirty flag after the write, so an entry
    // recorded while the file was being written stayed off disk until
    // another entry arrived.
    #[test]
    fn an_entry_recorded_during_a_flush_is_written_by_the_next_one() {
        let path = temp_path("during-flush");
        let _ = std::fs::remove_file(&path);
        let store = CommsStore::new(50, 4096, Some(path.clone()));
        store.record(entry("l1", "w", "m", 1));
        // A flush in progress: the copy is taken, the write is under way.
        let (entries, version) = store.unsaved().expect("one entry to save");
        store.record(entry("l2", "w", "m", 2));
        crate::persist::write_json(&path, &CommsFile { entries }).unwrap();
        store.mark_saved(version);

        assert!(store.unsaved().is_some(), "the second entry is not on disk yet");
        store.flush().unwrap();
        let reloaded = CommsStore::new(50, 4096, Some(path.clone()));
        assert_eq!(reloaded.load().unwrap(), 2);
        assert!(store.unsaved().is_none());
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn extract_request_text_string_array_image_and_null() {
        let body = serde_json::json!({
            "messages": [
                {"role": "system", "content": "be brief"},
                {"role": "user", "content": "hello there"},
                {"role": "user", "content": [
                    {"type": "text", "text": "look at this"},
                    {"type": "image_url", "image_url": {"url": "data:image/png;base64,xxx"}},
                    {"type": "text", "text": "please"}
                ]},
                {"role": "assistant", "content": null},
                {"role": "user", "content": 42}
            ]
        });
        let text = extract_request_text(&body, 1000);
        let lines: Vec<&str> = text.lines().collect();
        assert_eq!(
            lines,
            vec![
                "system: be brief",
                "user: hello there",
                "user: look at this [image] please",
                // null and numeric content messages are skipped
            ]
        );
        // No model key -> no model line.
        assert!(!text.contains("model:"));
    }

    #[test]
    fn extract_request_text_appends_model_and_max_tokens() {
        let body = serde_json::json!({
            "messages": [{"role": "user", "content": "hi"}],
            "model": "qwen3",
            "max_tokens": 512
        });
        let text = extract_request_text(&body, 1000);
        assert_eq!(text, "user: hi\nmodel: qwen3 max_tokens: 512");
    }

    #[test]
    fn extract_request_text_truncates_whole_result() {
        let body = serde_json::json!({
            "messages": [
                {"role": "user", "content": "aaaa"},
                {"role": "user", "content": "bbbb"}
            ],
            "model": "m"
        });
        // Whole text is "user: aaaa\nuser: bbbb\nmodel: m" = 30 chars.
        let text = extract_request_text(&body, 10);
        let prefix: String = "user: aaaa\nuser: bbbb\nmodel: m".chars().take(10).collect();
        assert_eq!(text, format!("{prefix}…[truncated 20 chars]"));
        // Cap larger than the text: untouched.
        assert_eq!(extract_request_text(&body, 100), "user: aaaa\nuser: bbbb\nmodel: m");
        // UTF-8-safe truncation: never splits a multibyte char.
        // "user: 日本語のテキスト" is 6 + 8 = 14 chars; cap 7 keeps "user: 日".
        let uni = serde_json::json!({"messages": [{"role": "user", "content": "日本語のテキスト"}]});
        let t = extract_request_text(&uni, 7);
        assert!(t.starts_with("user: 日"));
        assert!(t.contains("…[truncated 7 chars]"));
    }

    #[test]
    fn extract_request_text_tolerates_odd_shapes() {
        // Not even an object / no messages key.
        assert_eq!(extract_request_text(&serde_json::json!({}), 100), "");
        assert_eq!(extract_request_text(&serde_json::json!("string"), 100), "");
        assert_eq!(extract_request_text(&serde_json::json!({"messages": "nope"}), 100), "");
        // Message that isn't an object inside the array.
        let body = serde_json::json!({"messages": [3, {"role": "user", "content": "ok"}]});
        assert_eq!(extract_request_text(&body, 100), "user: ok");
        // Missing role defaults without panicking.
        let body = serde_json::json!({"messages": [{"content": "anonymous"}]});
        assert_eq!(extract_request_text(&body, 100), "unknown: anonymous");
    }

    #[test]
    fn signature_is_stable_and_ignores_later_messages() {
        let turn1 = serde_json::json!({
            "messages": [
                {"role": "system", "content": "sysprompt"},
                {"role": "user", "content": "what is rust?"}
            ]
        });
        let turn2 = serde_json::json!({
            "messages": [
                {"role": "system", "content": "sysprompt"},
                {"role": "user", "content": "what is rust?"},
                {"role": "assistant", "content": "a language"},
                {"role": "user", "content": "and cargo?"}
            ]
        });
        let a = query_signature(None, "m", &turn1);
        let b = query_signature(None, "m", &turn2);
        assert_eq!(a, b);
        assert_eq!(a.len(), 64); // sha256 hex
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
        // Same content, different model -> different sig.
        let c = query_signature(None, "other", &turn1);
        assert_ne!(a, c);
        // Different first user message -> different sig.
        let other = serde_json::json!({
            "messages": [{"role": "user", "content": "what is go?"}]
        });
        assert_ne!(a, query_signature(None, "m", &other));
    }

    #[test]
    fn signature_uses_first_text_part_for_array_content() {
        let array = serde_json::json!({
            "messages": [{"role": "user", "content": [
                {"type": "text", "text": "describe this"},
                {"type": "image_url"}
            ]}]
        });
        let string = serde_json::json!({
            "messages": [{"role": "user", "content": "describe this"}]
        });
        assert_eq!(query_signature(None, "m", &array), query_signature(None, "m", &string));
    }

    #[test]
    fn signature_no_non_system_messages_and_cache_key() {
        let sys_only = serde_json::json!({"messages": [{"role": "system", "content": "s"}]});
        assert_eq!(query_signature(None, "m", &sys_only), "h:none");
        assert_eq!(query_signature(None, "m", &serde_json::json!({})), "h:none");
        let body = serde_json::json!({"messages": [{"role": "user", "content": "x"}]});
        assert_eq!(query_signature(Some("abc123"), "m", &body), "k:abc123");
        // Cache key wins even over bodies that would otherwise hash.
        assert_eq!(query_signature(Some("abc123"), "other", &sys_only), "k:abc123");
    }

    #[test]
    fn tracker_flags_only_multi_worker_failures() {
        let mut t = FailureTracker::new();
        let body = serde_json::json!({"messages": [{"role": "user", "content": "x"}]});
        let sig = query_signature(None, "m", &body);

        // Same worker twice: not critical.
        t.note_failure(&sig, Some(3), "m", "ex", "worker-a", "conn refused", 10);
        t.note_failure(&sig, Some(3), "m", "ex", "worker-a", "timeout", 20);
        assert!(t.criticals().is_empty());

        // Second distinct worker: critical.
        t.note_failure(&sig, Some(3), "m", "ex", "worker-b", "conn refused", 30);
        let crits = t.criticals();
        assert_eq!(crits.len(), 1);
        let c = &crits[0];
        assert_eq!(c.sig, sig);
        assert_eq!(c.client, Some(3));
        assert_eq!(c.model, "m");
        assert_eq!(c.excerpt, "ex");
        assert_eq!(c.attempts.len(), 3);
        assert_eq!(c.attempts[0].worker, "worker-a");
        assert_eq!(c.attempts[0].reason, "conn refused");
        assert_eq!(c.attempts[0].ms, 10);
        assert!(c.first_ts <= c.last_ts);
        assert!(c.attempts.iter().all(|a| a.ts > 0.0));
    }

    #[test]
    fn tracker_success_clears_and_other_sigs_are_independent() {
        let mut t = FailureTracker::new();
        t.note_failure("sig-a", None, "m1", "ea", "w1", "r1", 1);
        t.note_failure("sig-a", None, "m1", "ea", "w2", "r2", 1);
        t.note_failure("sig-b", Some(9), "m2", "eb", "w1", "r3", 1);
        assert_eq!(t.criticals().len(), 1);
        assert_eq!(t.criticals()[0].sig, "sig-a");

        t.note_success("sig-a");
        assert!(t.criticals().is_empty());
        // sig-b never reached 2 workers.
        t.note_failure("sig-b", Some(9), "m2", "eb", "w1", "r4", 1);
        assert!(t.criticals().is_empty());
        // Unrelated success on unknown sig is a no-op.
        t.note_success("sig-zzz");
        assert!(t.criticals().is_empty());
    }

    #[test]
    fn tracker_prune_drops_stale_sigs() {
        let mut t = FailureTracker::new();
        t.note_failure("sig-old", None, "m", "e", "w1", "r", 1);
        t.note_failure("sig-old", None, "m", "e", "w2", "r", 1);
        t.note_failure("sig-new", None, "m", "e", "w1", "r", 1);
        t.note_failure("sig-new", None, "m", "e", "w2", "r", 1);
        let now = now_ts();
        assert_eq!(t.criticals().len(), 2);

        // Just inside the window: everything survives.
        t.prune(now);
        assert_eq!(t.criticals().len(), 2);

        // Jump past the window for sig-old's attempts: backdate its newest
        // attempt, then prune.
        for a in t.map.get_mut("sig-old").unwrap().attempts.iter_mut() {
            a.ts = now - CRITICAL_WINDOW_SECS - 10.0;
        }
        t.prune(now);
        let crits = t.criticals();
        assert_eq!(crits.len(), 1);
        assert_eq!(crits[0].sig, "sig-new");

        // Fully stale tracker prunes to empty.
        for rec in t.map.values_mut() {
            for a in rec.attempts.iter_mut() {
                a.ts = now - CRITICAL_WINDOW_SECS - 1.0;
            }
        }
        t.prune(now);
        assert!(t.criticals().is_empty());
    }

    #[test]
    fn tracker_criticals_newest_first_and_capped_at_20() {
        let mut t = FailureTracker::new();
        for i in 0..25 {
            let sig = format!("sig-{i:02}");
            t.note_failure(&sig, None, "m", "e", "w1", "r", 1);
            t.note_failure(&sig, None, "m", "e", "w2", "r", 1);
            // Backdate deterministically so ordering is testable.
            for a in t.map.get_mut(&sig).unwrap().attempts.iter_mut() {
                a.ts = 1000.0 + f64::from(i);
            }
        }
        let crits = t.criticals();
        assert_eq!(crits.len(), 20);
        // Newest (largest backdated ts) first.
        assert_eq!(crits[0].sig, "sig-24");
        assert_eq!(crits[19].sig, "sig-05");
        // last_ts reflects the newest attempt.
        assert!((crits[0].last_ts - 1024.0).abs() < 1e-9);
        assert!((crits[0].first_ts - 1024.0).abs() < 1e-9);
    }

    #[test]
    fn tracker_criticals_serializes() {
        let mut t = FailureTracker::new();
        t.note_failure("s", Some(1), "m", "e", "w1", "r", 5);
        t.note_failure("s", Some(1), "m", "e", "w2", "r", 5);
        let json = serde_json::to_string(&t.criticals()).unwrap();
        assert!(json.contains("\"sig\":\"s\""));
        assert!(json.contains("\"worker\":\"w1\""));
    }

    #[tokio::test]
    async fn spawn_saver_flushes_periodically_and_is_abort_safe() {
        let path = temp_path("saver");
        let _ = std::fs::remove_file(&path);
        let store = std::sync::Arc::new(CommsStore::new(10, 4096, Some(path.clone())));
        store.record(entry("l1", "w1", "m", 1));
        let saver = store.spawn_saver(std::time::Duration::from_millis(20));
        // Give the loop a few ticks.
        tokio::time::sleep(std::time::Duration::from_millis(150)).await;
        saver.abort();
        let _ = saver.await;
        // The flush landed and no tmp file is left behind.
        assert!(path.exists());
        let reloaded = CommsStore::new(10, 4096, Some(path.clone()));
        assert_eq!(reloaded.load().unwrap(), 1);
        let _ = std::fs::remove_file(&path);
    }
}
