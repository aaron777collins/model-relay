//! Rolling availability score: contribution points earned by keeping compute
//! nodes ready and serving requests (Doug's contribution-system spec,
//! Dec 18 2026).
//!
//! Members connect computing nodes. The availability score is the sum of
//! (verified effective throughput × eligible time) over a configurable
//! rolling window (default 7 days), NORMALIZED for the owner's tenure:
//!
//! ```text
//! raw(owner, now)  = Σ_i tps_i × dur_i     over segments in the window
//!   closed segment:  end <= now - window  => 0
//!                    else                 => (end - max(start, cutoff)) × tps
//!   open segment:    (now - max(start, cutoff)) × tps
//!
//! normalized = raw × window / clamp(now - first_seen, 60, window)
//! ```
//!
//! Tenure normalization: `first_seen` is the earliest recorded eligibility
//! time per owner and is never pruned. A member (or server) that joined 30
//! minutes or 1 day ago is NOT penalized for the time before it existed — at
//! full continuous throughput they earn the same 7-day-equivalent score as a
//! 7-day veteran (tps × window). Offline time still earns nothing (raw only
//! accrues on eligible segments) and decay as segments age out of the window
//! is unchanged; a closed-then-offline owner's normalized score decays as
//! window / elapsed. The tenure span is floored at 60 seconds ("granular to
//! the minute") so the first minute ramps up from full rate.
//!
//! Rules baked in from the spec:
//! - Each interval is scored with the throughput applicable AT THAT TIME:
//!   a new benchmark (`tick`) NEVER retroactively changes older segments.
//! - Re-registration of the same physical capacity never double-counts:
//!   `(owner, name)` is the dedupe key; `begin` on an open key closes the
//!   old segment first, so one worker counts exactly once.
//! - Offline time earns nothing; capacity reserved for the owner's private
//!   use (paused workers) earns nothing (the caller closes those segments
//!   via `end`/`close_owner`). The caller excludes suspended workers — the
//!   store just records what it is told.
//! - New members begin earning immediately after verification: the first
//!   segment scores from its own start, with no history requirement.
//! - Availability is NEVER converted into spendable credits (no conversion
//!   lives here; that is a separate ledger concern).
//!
//! The relay core drives this store from a periodic ticker (~15s): `begin`
//! when a worker becomes eligible, `tick` to rebase throughput, `end` on
//! disconnect/pause/suspend. All timestamps are explicit epoch seconds, so
//! the store is fully synchronous and correct for arbitrary injected
//! timestamps (tests inject timestamps directly — no sleeps).
//!
//! Mutations change memory only. The shared saver (`crate::persist`) writes
//! the file, which can reach tens of MB, every few seconds off the runtime.

use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::persist::{self, Flush, IfUnreadable, JsonFile};

/// Default rolling window length in seconds (7 days).
pub const AVAILABILITY_WINDOW_SECS_DEFAULT: f64 = 604_800.0;
/// Default disconnect grace: an owner stays "online" this long after their
/// last segment ended. Tune via RELAY_DISCONNECT_GRACE_SECS.
pub const DISCONNECT_GRACE_SECS_DEFAULT: f64 = 300.0;
/// Hard cap on retained segments. Over the cap, oldest-ended first is
/// pruned on save; open segments are never pruned.
pub const AVAILABILITY_MAX_SEGMENTS: usize = 200_000;
/// Closed segments whose end is older than window + this margin are dropped
/// on save (30-day audit margin).
const AUDIT_MARGIN_SECS: f64 = 30.0 * 86400.0;
/// A rebase whose tps is within this fraction of the open segment's tps
/// keeps the open segment. Measured speed wobbles a little after every job,
/// and a new segment per wobble grows the store without changing any score
/// by more than this fraction.
const REBASE_TPS_TOLERANCE: f64 = 0.02;
/// A rebase never splits an open segment younger than this, so a busy worker
/// whose average moves after every job adds at most one segment a minute
/// instead of one per 15 s tick. Starting or stopping to earn (tps to or
/// from 0) is applied at once.
const REBASE_MIN_SEGMENT_SECS: f64 = 60.0;

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or_default()
}

/// Sanitize a reported throughput: non-finite or negative => 0.0.
fn sanitize_tps(tps: f64) -> f64 {
    if tps.is_finite() && tps > 0.0 {
        tps
    } else {
        0.0
    }
}

/// Should a rebase to `tps` at `ts` close the open segment (`open_tps` since
/// `open_start`) and start a new one?
fn rebase_is_material(open_tps: f64, open_start: f64, tps: f64, ts: f64) -> bool {
    if (open_tps > 0.0) != (tps > 0.0) {
        return true;
    }
    if ts - open_start < REBASE_MIN_SEGMENT_SECS {
        return false;
    }
    (tps - open_tps).abs() > REBASE_TPS_TOLERANCE * open_tps
}

/// Merge back-to-back segments of the same worker that have the same tps.
/// Scores and uptime are unchanged. Stores written before tick() coalesced
/// hold one segment per 15 s tick, and this shrinks them on load.
fn merge_contiguous(segments: &mut Vec<AvailSegment>) {
    segments.sort_by(|a, b| {
        (&a.owner, &a.name).cmp(&(&b.owner, &b.name)).then(a.start.total_cmp(&b.start))
    });
    let mut merged: Vec<AvailSegment> = Vec::with_capacity(segments.len());
    for seg in segments.drain(..) {
        if let Some(last) = merged.last_mut()
            && last.owner == seg.owner
            && last.name == seg.name
            && last.tps == seg.tps
            && last.end == Some(seg.start)
        {
            last.end = seg.end;
            continue;
        }
        merged.push(seg);
    }
    *segments = merged;
}

/// One eligible-time interval for one worker. `(owner, name)` is the dedupe
/// key: the same physical capacity registered twice counts once.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AvailSegment {
    pub owner: String,
    /// Worker name; together with `owner` this is the dedupe key.
    pub name: String,
    /// Verified effective throughput during this segment (tok/s-scale).
    #[serde(default)]
    pub tps: f64,
    pub start: f64,
    /// None = open/ongoing.
    #[serde(default)]
    pub end: Option<f64>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct AvailData {
    #[serde(default)]
    segments: Vec<AvailSegment>,
    /// Earliest recorded eligibility time per owner (epoch seconds); the
    /// tenure anchor for score normalization. Never pruned.
    #[serde(default)]
    first_seen: std::collections::BTreeMap<String, f64>,
}

/// Normalize a raw in-window score by the owner's tenure: scale by
/// `window / clamp(now - first_seen, 60, window)` so a member that joined
/// less than a window ago is compared as if it had been online the whole
/// window, without penalizing the time before it existed.
fn normalize_score(window_secs: f64, raw: f64, first_seen: Option<f64>, now: f64) -> f64 {
    if raw <= 0.0 {
        return 0.0;
    }
    let Some(first) = first_seen else {
        return raw;
    };
    let elapsed = (now - first).max(0.0);
    let span = elapsed.min(window_secs).max(60.0);
    raw * (window_secs / span)
}

/// Wall-clock uptime summary for one owner over the rolling window (dashboard
/// "uptime" stat). `up_secs` is the union of the owner's eligible segment
/// intervals clipped to `[now - window, now]` — wall-clock time during which
/// at least one of the owner's workers was eligible, so parallel workers do
/// not push the total past the possible time. `possible_secs` is the owner's
/// tenure since `first_seen`, capped at the window (the same span that
/// normalizes the score; floored at 60 s like the normalization). `pct` is
/// `up_secs / possible_secs × 100`, clamped to 0..=100.
#[derive(Debug, Clone, Copy, Default, Serialize, PartialEq)]
pub struct UptimeInfo {
    pub up_secs: f64,
    pub possible_secs: f64,
    pub pct: f64,
}

#[derive(Default)]
struct Inner {
    data: AvailData,
}

pub struct AvailabilityStore {
    file: JsonFile,
    window_secs: f64,
    grace_secs: f64,
    max_segments: usize,
    inner: Mutex<Inner>,
}

impl AvailabilityStore {
    /// Open (creating if needed) from `path`, honoring env overrides:
    /// - RELAY_AVAILABILITY_WINDOW_SECS (f64 > 0, else default 7 days)
    /// - RELAY_DISCONNECT_GRACE_SECS (f64 > 0, else default 5 minutes)
    pub fn open(path: impl AsRef<Path>) -> Result<Self, std::io::Error> {
        let window_secs = std::env::var("RELAY_AVAILABILITY_WINDOW_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|v| *v > 0.0)
            .unwrap_or(AVAILABILITY_WINDOW_SECS_DEFAULT);
        let grace_secs = std::env::var("RELAY_DISCONNECT_GRACE_SECS")
            .ok()
            .and_then(|v| v.trim().parse::<f64>().ok())
            .filter(|v| *v > 0.0)
            .unwrap_or(DISCONNECT_GRACE_SECS_DEFAULT);
        Self::open_with_config(path, window_secs, grace_secs, AVAILABILITY_MAX_SEGMENTS)
    }

    /// Explicit-config constructor (test hook): no env reads.
    pub fn open_with_config(
        path: impl AsRef<Path>,
        window_secs: f64,
        grace_secs: f64,
        max_segments: usize,
    ) -> Result<Self, std::io::Error> {
        let path = path.as_ref().to_path_buf();
        let store = Self {
            file: JsonFile::new(&path),
            window_secs,
            grace_secs,
            max_segments,
            inner: Mutex::new(Inner::default()),
        };
        if let Some(mut data) = persist::load_json::<AvailData>(&path, IfUnreadable::StartEmpty)? {
            // Backfill first_seen from the stored segments for stores written
            // before first_seen existed (or any gap): earliest eligible time
            // per owner is the tenure anchor.
            for seg in &data.segments {
                let entry = data.first_seen.entry(seg.owner.clone()).or_insert(seg.start);
                if seg.start < *entry {
                    *entry = seg.start;
                }
            }
            merge_contiguous(&mut data.segments);
            *store.lock() = Inner { data };
        }
        Ok(store)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Write pending changes to disk (blocking). The data is copied under
    /// the lock and written outside it, so readers are never blocked by the
    /// write. See `crate::persist`.
    pub fn flush(&self) -> Result<(), std::io::Error> {
        self.file.flush(|| self.lock().data.clone())
    }

    /// Completed file writes since open.
    pub fn disk_writes(&self) -> u64 {
        self.file.writes()
    }

    /// Drop closed segments older than window + audit margin, then enforce
    /// the segment cap (oldest-ended first). Open segments are never pruned.
    fn prune(segments: &mut Vec<AvailSegment>, window_secs: f64, max_segments: usize) {
        let cutoff = now() - window_secs - AUDIT_MARGIN_SECS;
        segments.retain(|s| match s.end {
            Some(end) => end >= cutoff,
            None => true,
        });
        if segments.len() <= max_segments {
            return;
        }
        // Oldest-ended first: collect closed positions sorted by end ts.
        let mut closed: Vec<(usize, f64)> = segments
            .iter()
            .enumerate()
            .filter(|(_, s)| s.end.is_some())
            .map(|(i, s)| (i, s.end.unwrap()))
            .collect();
        closed.sort_by(|a, b| a.1.total_cmp(&b.1));
        let excess = segments.len() - max_segments;
        let drop: std::collections::HashSet<usize> =
            closed.into_iter().take(excess).map(|(i, _)| i).collect();
        if drop.is_empty() {
            return;
        }
        let mut kept = Vec::with_capacity(segments.len() - drop.len());
        for (i, s) in segments.drain(..).enumerate() {
            if !drop.contains(&i) {
                kept.push(s);
            }
        }
        *segments = kept;
    }

    /// Rolling window length in seconds.
    pub fn window_secs(&self) -> f64 {
        self.window_secs
    }

    /// Disconnect grace in seconds.
    pub fn grace_secs(&self) -> f64 {
        self.grace_secs
    }

    /// Start a segment for `(owner, name)` at throughput `tps`. If an OPEN
    /// segment already exists for the same key (the same physical capacity
    /// re-registered), it is closed at `ts` with its OLD tps first —
    /// re-registration never double-counts. `tps` sanitized: non-finite or
    /// negative => 0.0.
    pub fn begin(&self, owner: &str, name: &str, tps: f64, ts: f64) {
        let mut inner = self.lock();
        self.apply_begin(&mut inner, owner, name, sanitize_tps(tps), ts);
    }

    /// Shared mutation for begin/tick: close any open segment for the key at
    /// `ts` and open a new one at `tps` (already sanitized).
    fn apply_begin(&self, inner: &mut Inner, owner: &str, name: &str, tps: f64, ts: f64) {
        for seg in inner.data.segments.iter_mut() {
            if seg.owner == owner && seg.name == name && seg.end.is_none() {
                seg.end = Some(ts);
            }
        }
        inner.data.segments.push(AvailSegment {
            owner: owner.to_string(),
            name: name.to_string(),
            tps,
            start: ts,
            end: None,
        });
        // Tenure anchor: earliest recorded eligibility time per owner.
        let first = inner.data.first_seen.entry(owner.to_string()).or_insert(ts);
        if ts < *first {
            *first = ts;
        }
        self.file.mark_dirty();
        Self::prune(&mut inner.data.segments, self.window_secs, self.max_segments);
    }

    /// Close the open segment for `(owner, name)` at `ts`. No-op if none
    /// open.
    pub fn end(&self, owner: &str, name: &str, ts: f64) {
        self.close_where(ts, |seg| seg.owner == owner && seg.name == name);
    }

    /// Close every open segment that `matches` at `ts`, then prune.
    fn close_where(&self, ts: f64, matches: impl Fn(&AvailSegment) -> bool) {
        let mut inner = self.lock();
        let mut changed = false;
        for seg in inner.data.segments.iter_mut() {
            if seg.end.is_none() && matches(seg) {
                seg.end = Some(ts);
                changed = true;
            }
        }
        if changed {
            self.file.mark_dirty();
            Self::prune(&mut inner.data.segments, self.window_secs, self.max_segments);
        }
    }

    /// Verified throughput rebase: close the open segment at its OLD tps,
    /// open a new one at the new tps. If none is open, behaves like `begin`.
    /// Older segments keep the tps they were scored with (no retroactive
    /// re-benchmarking). This fires for every eligible worker every 15 s, so
    /// when the tps has not materially changed (see `rebase_is_material`) the
    /// open segment simply keeps running and the store stays clean.
    pub fn tick(&self, owner: &str, name: &str, tps: f64, ts: f64) {
        let tps = sanitize_tps(tps);
        let mut inner = self.lock();
        let open = inner.data.segments.iter()
            .find(|s| s.owner == owner && s.name == name && s.end.is_none());
        if let Some(seg) = open
            && !rebase_is_material(seg.tps, seg.start, tps, ts)
        {
            return;
        }
        self.apply_begin(&mut inner, owner, name, tps, ts);
    }

    /// Close ALL open segments for an owner at `ts` (owner fully offline or
    /// paused — capacity reserved for private use stops earning).
    pub fn close_owner(&self, owner: &str, ts: f64) {
        self.close_where(ts, |seg| seg.owner == owner);
    }

    /// Score at the current instant: Σ tps × duration over the owner's
    /// segments inside the rolling window.
    pub fn score(&self, owner: &str) -> f64 {
        self.score_at(owner, now())
    }

    /// Score as of an explicit `now` (epoch seconds). Raw = Σ tps × duration
    /// over the owner's segments clipped to `[now - window_secs, now]`; open
    /// segments count up to `now`. Then normalized by tenure:
    /// `raw × window / clamp(now - first_seen, 60, window)` — new members are
    /// not penalized for time before they joined, offline time earns nothing,
    /// and decay as segments age out of the window is unchanged. Owners with
    /// no in-window data score 0.
    pub fn score_at(&self, owner: &str, now: f64) -> f64 {
        let inner = self.lock();
        let cutoff = now - self.window_secs;
        let mut total = 0.0;
        let mut first_seen = inner.data.first_seen.get(owner).copied();
        for seg in inner.data.segments.iter() {
            if seg.owner != owner {
                continue;
            }
            if first_seen.is_none_or(|first| seg.start < first) {
                first_seen = Some(seg.start);
            }
            match seg.end {
                None => {
                    // Open: counts up to `now`.
                    let start = seg.start.max(cutoff);
                    if now > start {
                        total += (now - start) * seg.tps;
                    }
                }
                Some(end) => {
                    // Closed: fully before the window => 0; else clip start.
                    if end <= cutoff {
                        continue;
                    }
                    let start = seg.start.max(cutoff);
                    if end > start {
                        total += (end - start) * seg.tps;
                    }
                }
            }
        }
        normalize_score(self.window_secs, total, first_seen, now)
    }

    /// Normalized score for every owner with score > 0 in the current window
    /// (one consistent `now` snapshot for raw accrual and tenure scaling).
    pub fn scores(&self) -> std::collections::HashMap<String, f64> {
        let now = now();
        let inner = self.lock();
        let cutoff = now - self.window_secs;
        let mut raw: std::collections::HashMap<String, f64> =
            std::collections::HashMap::new();
        let mut min_start: std::collections::HashMap<String, f64> =
            std::collections::HashMap::new();
        for seg in inner.data.segments.iter() {
            let mut s = 0.0;
            match seg.end {
                None => {
                    let start = seg.start.max(cutoff);
                    if now > start {
                        s = (now - start) * seg.tps;
                    }
                }
                Some(end) => {
                    if end > cutoff {
                        let start = seg.start.max(cutoff);
                        if end > start {
                            s = (end - start) * seg.tps;
                        }
                    }
                }
            }
            if s > 0.0 {
                *raw.entry(seg.owner.clone()).or_insert(0.0) += s;
                let entry = min_start.entry(seg.owner.clone()).or_insert(seg.start);
                if seg.start < *entry {
                    *entry = seg.start;
                }
            }
        }
        let mut out: std::collections::HashMap<String, f64> =
            std::collections::HashMap::new();
        for (owner, raw_score) in raw {
            let first_seen = inner.data.first_seen.get(&owner).copied()
                .and_then(|first| {
                    min_start.get(&owner).map(|&start| first.min(start)).or(Some(first))
                })
                .or_else(|| min_start.get(&owner).copied());
            let normalized =
                normalize_score(self.window_secs, raw_score, first_seen, now);
            if normalized > 0.0 {
                out.insert(owner, normalized);
            }
        }
        out
    }

    /// Uptime summary at the current instant (see `UptimeInfo`).
    pub fn uptime(&self, owner: &str) -> UptimeInfo {
        self.uptime_at(owner, now())
    }

    /// Uptime summary as of an explicit `now` (epoch seconds): wall-clock
    /// union of the owner's eligible intervals inside `[now - window, now]`
    /// vs their possible time (tenure since `first_seen`, capped at the
    /// window — the same span the score is normalized by). An owner with no
    /// recorded history has zero uptime and zero possible time (pct 0).
    pub fn uptime_at(&self, owner: &str, now: f64) -> UptimeInfo {
        let inner = self.lock();
        let cutoff = now - self.window_secs;
        let mut first_seen = inner.data.first_seen.get(owner).copied();
        let mut intervals: Vec<(f64, f64)> = Vec::new();
        for seg in inner.data.segments.iter() {
            if seg.owner != owner {
                continue;
            }
            if first_seen.is_none_or(|first| seg.start < first) {
                first_seen = Some(seg.start);
            }
            let start = seg.start.max(cutoff);
            let end = seg.end.map(|e| e.min(now)).unwrap_or(now);
            if end > start {
                intervals.push((start, end));
            }
        }
        let Some(first) = first_seen else {
            return UptimeInfo::default();
        };
        let possible_secs = (now - first).max(0.0).min(self.window_secs).max(60.0);
        intervals.sort_by(|a, b| a.0.total_cmp(&b.0));
        let mut up_secs = 0.0;
        let mut current: Option<(f64, f64)> = None;
        for (start, end) in intervals {
            current = Some(match current {
                None => (start, end),
                Some((cs, ce)) if start <= ce => (cs, ce.max(end)),
                Some((cs, ce)) => {
                    up_secs += ce - cs;
                    (start, end)
                }
            });
        }
        if let Some((cs, ce)) = current {
            up_secs += ce - cs;
        }
        let pct = (up_secs / possible_secs * 100.0).clamp(0.0, 100.0);
        UptimeInfo { up_secs, possible_secs, pct }
    }

    /// Is the owner online right now? (open segment, or any segment ended
    /// within `grace_secs`).
    pub fn is_online(&self, owner: &str) -> bool {
        self.is_online_at(owner, now())
    }

    /// Online as of an explicit `now`: an open segment is always online;
    /// otherwise any of the owner's segments whose END is within
    /// `grace_secs` of `now` (grace measured from the end timestamp).
    pub fn is_online_at(&self, owner: &str, now: f64) -> bool {
        let inner = self.lock();
        inner.data.segments.iter().any(|seg| {
            seg.owner == owner
                && match seg.end {
                    None => true,
                    Some(end) => now - end <= self.grace_secs,
                }
        })
    }

    /// Number of segments currently retained (open + closed).
    pub fn segment_count(&self) -> usize {
        self.lock().data.segments.len()
    }
}

impl Flush for AvailabilityStore {
    fn flush(&self) -> std::io::Result<()> {
        AvailabilityStore::flush(self)
    }
}

impl Drop for AvailabilityStore {
    /// Write what the saver has not written yet.
    fn drop(&mut self) {
        if let Err(e) = AvailabilityStore::flush(self) {
            tracing::warn!("availability flush on drop failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{InTempDir, TempDir};
    use std::fs;
    use std::sync::{Mutex, OnceLock};

    /// Serializes the tests that mutate process-wide env vars so they cannot
    /// race each other (cargo test runs tests in parallel threads).
    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn open_test(name: &str) -> InTempDir<AvailabilityStore> {
        InTempDir::open(&format!("availability-{name}"), "availability", |p| {
            AvailabilityStore::open_with_config(
                p,
                AVAILABILITY_WINDOW_SECS_DEFAULT,
                DISCONNECT_GRACE_SECS_DEFAULT,
                AVAILABILITY_MAX_SEGMENTS,
            )
            .unwrap()
        })
    }

    // 1. score = tps x seconds over a closed segment, normalized to the full
    //    7-day window by tenure: continuously online at 10 tps from first_seen
    //    scores 10 x window.
    #[test]
    fn score_is_tps_times_seconds() {
        let store = open_test("score");
        // Recent timestamp: far-past segments get pruned on save (older than
        // window + audit margin), which is correct store behavior.
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 1000.0;
        store.begin("alice", "w1", 10.0, t0);
        store.end("alice", "w1", t0 + 100.0);
        let score = store.score_at("alice", t0 + 100.0);
        // Raw 10 x 100s = 1000, tenure span = 100s => × window/100 = 10×window.
        assert!((score - 10.0 * w).abs() < 1e-3, "score={score}");
    }

    // 2. Segments older than the window drop out of the score.
    #[test]
    fn window_expiry_drops_old_segments() {
        let store = open_test("expiry");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let now = now();
        // 8 days old: outside the default 7-day window as of now.
        let t_old = now - 8.0 * 86400.0;
        store.begin("alice", "old", 10.0, t_old);
        store.end("alice", "old", t_old + 100.0);

        assert!(store.score("alice").abs() < 1e-9);
        // Evaluated back when the segment was current, it counts fully — raw
        // 1000 normalized by elapsed 200s => 1000 × window / 200 = 5 × window.
        let back = store.score_at("alice", t_old + 200.0);
        assert!((back - 5.0 * w).abs() < 1e-3, "back={back}");
    }

    // 3. A segment spanning the window boundary contributes only its
    //    in-window portion (start clipped to the cutoff). Tenure (2h) exceeds
    //    the custom 1h window, so normalization factor is 1.
    #[test]
    fn boundary_overlap_clips() {
        let dir = TempDir::new("availability-clip");
        let store = AvailabilityStore::open_with_config(
            dir.file("availability"),
            3600.0,
            DISCONNECT_GRACE_SECS_DEFAULT,
            AVAILABILITY_MAX_SEGMENTS,
        )
        .unwrap();
        let t_end = now();
        // Spans 2h; window is 1h, so exactly half is in-window.
        store.begin("alice", "w1", 10.0, t_end - 7200.0);
        store.end("alice", "w1", t_end);
        let score = store.score_at("alice", t_end);
        assert!((score - 36000.0).abs() < 1e-3, "score={score}");
    }

    // 4. Ending a segment freezes the raw earnings; online status follows
    //    grace. The normalized score decays as window/elapsed over time.
    #[test]
    fn offline_stops_earning() {
        let store = open_test("offline");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 1000.0;
        store.begin("alice", "w1", 10.0, t0);
        store.end("alice", "w1", t0 + 50.0);

        // Raw 10 x 50s = 500; elapsed 50s is inside the 60s floor => span 60.
        let at_end = store.score_at("alice", t0 + 50.0);
        assert!((at_end - 500.0 * w / 60.0).abs() < 1.0, "at_end={at_end}");
        // Later (elapsed 5000s): no more raw accrues, normalized decays as
        // window/elapsed => 500 × window / 5000.
        let later = store.score_at("alice", t0 + 5000.0);
        assert!((later - 500.0 * w / 5000.0).abs() < 1.0, "later={later}");

        // Default grace is 300s from the end timestamp.
        assert!(store.is_online_at("alice", t0 + 50.0 + 299.0));
        assert!(!store.is_online_at("alice", t0 + 50.0 + 301.0));
        // Long past grace: offline on the wall clock too.
        assert!(!store.is_online("alice"));
    }

    // 5. An open segment earns up to `now`; 10 tps online from first_seen for
    //    200s normalizes to 10 × window.
    #[test]
    fn open_segment_earns_up_to_now() {
        let store = open_test("open");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 200.0;
        store.begin("alice", "w1", 10.0, t0);
        let score = store.score_at("alice", t0 + 200.0);
        assert!((score - 10.0 * w).abs() < 1e-3, "score={score}");
        assert!(store.is_online("alice"));
    }

    // 6. tick() rebases throughput; old segments keep their old tps.
    #[test]
    fn tick_rebases_without_retroactive_rebenchmark() {
        let store = open_test("tick");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 1000.0;
        store.begin("alice", "w1", 10.0, t0);
        store.tick("alice", "w1", 50.0, t0 + 100.0);
        // Raw: 10 tps x 100s + 50 tps x 50s = 1000 + 2500 = 3500. If the first
        // segment had been retroactively rebased to 50 tps this would read
        // 50 x 150 = 7500. Normalized over elapsed 150s: 3500 × window / 150.
        let score = store.score_at("alice", t0 + 150.0);
        assert!((score - 3500.0 * w / 150.0).abs() < 1.0, "score={score}");

        // tick() with no open segment behaves like begin(). Elapsed 10s is
        // inside the 60s floor: raw 5 x 10 = 50 => 50 × window / 60.
        store.tick("bob", "w1", 5.0, t0);
        let bob = store.score_at("bob", t0 + 10.0);
        assert!((bob - 50.0 * w / 60.0).abs() < 1.0, "bob={bob}");
    }

    // 7. Re-registering the same (owner, name) must not double-count.
    #[test]
    fn duplicate_registration_no_double_count() {
        let store = open_test("dup");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 1000.0;
        store.begin("alice", "w1", 10.0, t0);
        // Re-registration at t0+10: closes the old segment at its OLD tps.
        store.begin("alice", "w1", 20.0, t0 + 10.0);
        // Exactly one open segment remains: 10 tps x 10s + 20 tps x 10s
        // = 300 raw. A double-counted overlap would read 400 raw. Elapsed 20s
        // is inside the 60s floor => 300 × window / 60.
        let score = store.score_at("alice", t0 + 20.0);
        assert!((score - 300.0 * w / 60.0).abs() < 1.0, "score={score}");

        store.end("alice", "w1", t0 + 30.0);
        // Raw 500 over elapsed 30s (still inside 60s floor) => 500 × w / 60.
        let score2 = store.score_at("alice", t0 + 30.0);
        assert!((score2 - 500.0 * w / 60.0).abs() < 1.0, "score2={score2}");
    }

    // 8. Disconnect grace: online until end + grace (inclusive), then off.
    #[test]
    fn disconnect_grace_period() {
        let store = open_test("grace");
        let t_end = now() - 100.0;
        store.begin("alice", "w1", 10.0, t_end - 50.0);
        store.end("alice", "w1", t_end);

        let grace = DISCONNECT_GRACE_SECS_DEFAULT;
        assert!(store.is_online_at("alice", t_end + grace - 1.0));
        // Boundary is inclusive: still online at exactly end + grace.
        assert!(store.is_online_at("alice", t_end + grace));
        assert!(!store.is_online_at("alice", t_end + grace + 1.0));

        // An open segment is always online, regardless of age.
        store.begin("bob", "w1", 1.0, t_end);
        assert!(store.is_online_at("bob", t_end + 100_000.0));
    }

    // 9. A brand-new member earns from its first segment, no history needed:
    //    2 tps online for 60s normalizes to 2 × window.
    #[test]
    fn new_member_earns_immediately() {
        let store = open_test("newbie");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 60.0;
        store.begin("newbie", "w1", 2.0, t0);
        let score = store.score_at("newbie", t0 + 60.0);
        assert!((score - 2.0 * w).abs() < 1e-3, "score={score}");
        // An owner with no data scores exactly 0 and is absent from scores().
        assert!(store.score_at("ghost", t0 + 60.0).abs() < 1e-9);
        let scores = store.scores();
        assert!(!scores.contains_key("ghost"));
        assert!(scores.contains_key("newbie"));
    }

    // 10. Multiple worker names under one owner aggregate into one score.
    #[test]
    fn same_owner_workers_aggregate() {
        let store = open_test("aggregate");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 1000.0;
        store.begin("alice", "w1", 10.0, t0);
        store.end("alice", "w1", t0 + 100.0); // raw 1000
        store.begin("alice", "w2", 5.0, t0); // open
        assert!(store.is_online("alice"));
        // Raw 1000 + 5×200 = 2000 over elapsed 200s => 10 × window.
        let score = store.score_at("alice", t0 + 200.0);
        assert!((score - 10.0 * w).abs() < 1e-3, "score={score}");

        store.end("alice", "w2", t0 + 200.0);
        // Both ended; past grace nobody is online.
        assert!(!store.is_online_at("alice", t0 + 200.0 + grace_past()));

        // scores() maps owner -> normalized window score (snapshot at wall now).
        store.begin("bob", "w1", 1.0, t0);
        store.end("bob", "w1", t0 + 100.0); // raw 100 over ~1000s elapsed
        let scores = store.scores();
        let alice = scores.get("alice").copied().unwrap_or(-1.0);
        // Raw 2000 over ~1000s elapsed => 2 × window.
        assert!((alice - 2.0 * w).abs() < 1e-2 * w, "alice={alice}");
        let bob = scores.get("bob").copied().unwrap_or(-1.0);
        // 100 × window / ~1000 elapsed = 0.1 × window.
        assert!((bob - 0.1 * w).abs() < 1e-2 * w, "bob={bob}");
    }

    fn grace_past() -> f64 {
        DISCONNECT_GRACE_SECS_DEFAULT + 1.0
    }

    // 11. close_owner ends every open segment for that owner at once.
    #[test]
    fn close_owner_ends_all() {
        let store = open_test("closeowner");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 1000.0;
        store.begin("alice", "w1", 10.0, t0);
        store.begin("alice", "w2", 5.0, t0);
        store.begin("bob", "w1", 1.0, t0); // untouched
        store.close_owner("alice", t0 + 100.0);

        // Raw (10+5) × 100s = 1500 over elapsed 100s => 15 × window.
        let score = store.score_at("alice", t0 + 100.0);
        assert!((score - 15.0 * w).abs() < 1e-3, "score={score}");
        // Frozen raw decays as window/elapsed: 1500 × window / 5000.
        let frozen = store.score_at("alice", t0 + 5000.0);
        assert!((frozen - 1500.0 * w / 5000.0).abs() < 1.0, "frozen={frozen}");
        assert!(!store.is_online_at("alice", t0 + 100.0 + grace_past()));
        // Bob is unaffected and still online.
        assert!(store.is_online("bob"));
        // Closing an owner with no segments is a harmless no-op.
        store.close_owner("nobody", t0);
        assert_eq!(store.segment_count(), 3);
    }

    // 12. Zero / negative / non-finite tps sanitize to 0: the segment
    //     exists (owner is online) but earns nothing.
    #[test]
    fn zero_and_negative_tps_earn_nothing() {
        let store = open_test("zero");
        let t0 = now() - 100.0;
        store.begin("alice", "zero", 0.0, t0);
        store.begin("bob", "neg", -5.0, t0);
        store.begin("carol", "nan", f64::NAN, t0);
        store.begin("dave", "inf", f64::INFINITY, t0);
        assert_eq!(store.segment_count(), 4);
        assert!(store.is_online("alice"));
        assert!(store.is_online("bob"));
        assert!(store.is_online("carol"));
        assert!(store.is_online("dave"));
        assert!(store.score("alice").abs() < 1e-9);
        assert!(store.score("bob").abs() < 1e-9);
        assert!(store.score("carol").abs() < 1e-9);
        assert!(store.score("dave").abs() < 1e-9);
        // Zero-score owners are omitted from scores().
        store.end("alice", "zero", t0 + 50.0);
        let scores = store.scores();
        assert!(!scores.contains_key("alice"));
        assert!(scores.is_empty());
    }

    // 13. Closed and open segments survive a reopen; scores stay consistent.
    // Statistics must never stop relayd from starting.
    #[test]
    fn a_corrupt_availability_file_starts_empty() {
        let dir = TempDir::new("availability-corrupt");
        let path = dir.file("availability");
        fs::write(&path, b"{").unwrap();
        let store = AvailabilityStore::open_with_config(
            &path,
            AVAILABILITY_WINDOW_SECS_DEFAULT,
            DISCONNECT_GRACE_SECS_DEFAULT,
            AVAILABILITY_MAX_SEGMENTS,
        )
        .expect("a corrupt availability file must not block startup");
        assert_eq!(store.segment_count(), 0);
        assert!(!path.exists(), "the bad file must be moved aside");
    }

    #[test]
    fn persistence_roundtrip() {
        let dir = TempDir::new("availability-persist");
        let path = dir.file("availability");
        let t0 = now() - 500.0;
        {
            let store = AvailabilityStore::open_with_config(
                &path,
                AVAILABILITY_WINDOW_SECS_DEFAULT,
                DISCONNECT_GRACE_SECS_DEFAULT,
                AVAILABILITY_MAX_SEGMENTS,
            )
            .unwrap();
            store.begin("alice", "w1", 10.0, t0);
            store.end("alice", "w1", t0 + 100.0);
            store.begin("alice", "w2", 4.0, t0 + 200.0); // left open
        }
        let store = AvailabilityStore::open_with_config(
            &path,
            AVAILABILITY_WINDOW_SECS_DEFAULT,
            DISCONNECT_GRACE_SECS_DEFAULT,
            AVAILABILITY_MAX_SEGMENTS,
        )
        .unwrap();
        assert_eq!(store.segment_count(), 2);
        // The open segment is still open after reload.
        assert!(store.is_online("alice"));
        // Raw: 10 x 100s (closed w1) + 4 x 100s (open w2 up to t0+300) = 1400.
        // first_seen(t0) survived the reload => normalized 1400 × window / 300.
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let score = store.score_at("alice", t0 + 300.0);
        assert!((score - 1400.0 * w / 300.0).abs() < 1.0, "score={score}");
    }

    // 15. A member online one day at 10 tps is not penalized for the six days
    //     before it joined: it matches a 7-day veteran at half its speed.
    #[test]
    fn new_member_not_penalized_for_time_before_joining() {
        let store = open_test("tenure-ratio");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t_now = now();
        // alice: joined 1 day ago, continuously online at 10 tps.
        store.begin("alice", "w1", 10.0, t_now - 86400.0);
        // bob: joined 7 days ago, continuously online at 5 tps.
        store.begin("bob", "w1", 5.0, t_now - w);
        let alice = store.score_at("alice", t_now);
        let bob = store.score_at("bob", t_now);
        assert!((alice - 10.0 * w).abs() < 1e-2, "alice={alice}");
        assert!((bob - 5.0 * w).abs() < 1e-2, "bob={bob}");
        // Ratio 2:1 by throughput — NOT 1:7 and 10:5 scaled by tenure.
        assert!((alice / bob - 2.0).abs() < 1e-6, "ratio={}", alice / bob);
    }

    // 16. A server up only 30 minutes at 10 tps scores the full 10 × window.
    #[test]
    fn thirty_minute_server_normalized_to_full_rate() {
        let store = open_test("thirty-min");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t_now = now();
        store.begin("alice", "w1", 10.0, t_now - 1800.0);
        let score = store.score_at("alice", t_now);
        assert!((score - 10.0 * w).abs() < 1e-2, "score={score}");
    }

    // 17. First-minute floor: elapsed 30s => span 60s, a half-rate ramp.
    #[test]
    fn first_minute_floor() {
        let store = open_test("minute-floor");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 1000.0;
        store.begin("alice", "w1", 10.0, t0);
        // Raw 10 × 30 = 300; normalized = 300 × window / 60 = 5 × window.
        let score = store.score_at("alice", t0 + 30.0);
        assert!((score - 300.0 * w / 60.0).abs() < 1e-3, "score={score}");
        assert!((score - 5.0 * w).abs() < 1e-3, "score={score}");
    }

    // 18. first_seen survives reload AND segment pruning: even after all old
    //     segments are gone, the tenure anchor stays at the original join time.
    #[test]
    fn first_seen_persists_across_reload_and_pruning() {
        let dir = TempDir::new("availability-first-seen-prune");
        let path = dir.file("availability");
        let old = now() - 40.0 * 86400.0; // older than window + audit margin
        {
            let store = AvailabilityStore::open_with_config(
                &path,
                AVAILABILITY_WINDOW_SECS_DEFAULT,
                DISCONNECT_GRACE_SECS_DEFAULT,
                AVAILABILITY_MAX_SEGMENTS,
            )
            .unwrap();
            store.begin("alice", "w1", 10.0, old);
            store.end("alice", "w1", old + 100.0);
        }
        // Reopen: the old segment has been pruned, but first_seen remains.
        let store = AvailabilityStore::open_with_config(
            &path,
            AVAILABILITY_WINDOW_SECS_DEFAULT,
            DISCONNECT_GRACE_SECS_DEFAULT,
            AVAILABILITY_MAX_SEGMENTS,
        )
        .unwrap();
        assert_eq!(store.segment_count(), 0, "old closed segment should be pruned");
        let text = fs::read_to_string(&path).unwrap();
        let json: serde_json::Value = serde_json::from_str(&text).unwrap();
        let first = json["first_seen"]["alice"].as_f64().expect("first_seen persisted");
        assert!((first - old).abs() < 1e-6, "first_seen={first}, old={old}");

        // A new recent segment is scored with the OLD tenure anchor (elapsed
        // > window => factor 1), not as if the owner had just joined.
        let recent = now() - 100.0;
        store.begin("alice", "w1", 10.0, recent);
        let score = store.score_at("alice", recent + 100.0);
        assert!((score - 1000.0).abs() < 1.0, "score={score} (factor 1 expected)");
    }

    // 19. Uptime is the wall-clock union of eligible segments over the
    //     possible time (tenure since first_seen, capped at the window):
    //     overlapping parallel workers count once; a 1-day member with 12h
    //     up is 50% of the 1 day they could have been up (not 12h/7d).
    #[test]
    fn uptime_is_union_of_eligible_time_over_tenure() {
        let store = open_test("uptime-union");
        let t_now = now();
        let t0 = t_now - 86400.0;
        // Two workers overlap: w1 covers the first 12h, w2 covers the whole
        // 24h; the union is 24h, not 36h.
        store.begin("alice", "w1", 10.0, t0);
        store.end("alice", "w1", t0 + 12.0 * 3600.0);
        store.begin("alice", "w2", 5.0, t0);
        store.end("alice", "w2", t0 + 86400.0);
        let u = store.uptime_at("alice", t_now);
        assert!((u.up_secs - 86400.0).abs() < 1.0, "up={}", u.up_secs);
        assert!((u.possible_secs - 86400.0).abs() < 1.0, "possible={}", u.possible_secs);
        assert!((u.pct - 100.0).abs() < 0.01, "pct={}", u.pct);

        // Half the tenure offline: joined 2 days ago, up the first 24h only.
        let store = open_test("uptime-half");
        store.begin("bob", "w1", 10.0, t_now - 2.0 * 86400.0);
        store.end("bob", "w1", t_now - 2.0 * 86400.0 + 86400.0);
        let u = store.uptime_at("bob", t_now);
        assert!((u.up_secs - 86400.0).abs() < 1.0, "up={}", u.up_secs);
        assert!((u.possible_secs - 2.0 * 86400.0).abs() < 1.0, "possible={}", u.possible_secs);
        assert!((u.pct - 50.0).abs() < 0.01, "pct={}", u.pct);

        // An owner with no history has zero uptime and zero possible time.
        let ghost = store.uptime_at("ghost", t_now);
        assert_eq!(ghost, UptimeInfo::default());

        // A long-standing member's possible time is capped at the window.
        let store = open_test("uptime-cap");
        let old = t_now - 30.0 * 86400.0;
        store.begin("carol", "w1", 10.0, old);
        store.end("carol", "w1", old + 100.0);
        let u = store.uptime_at("carol", t_now);
        assert!((u.possible_secs - AVAILABILITY_WINDOW_SECS_DEFAULT).abs() < 1e-6,
            "possible capped at the window: {}", u.possible_secs);
        assert_eq!(u.up_secs, 0.0, "no in-window segment -> no uptime");
    }

    // 20. uptime_at clips to the window the same way scoring does, and an
    //     open segment counts up to `now`.
    #[test]
    fn uptime_clips_to_window_and_open_segment_counts_to_now() {
        let store = open_test("uptime-open");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t_now = now();
        // Open for 1h at the very end of a 2-day tenure.
        store.begin("alice", "w1", 10.0, t_now - 3600.0);
        let u = store.uptime_at("alice", t_now);
        assert!((u.up_secs - 3600.0).abs() < 1.0, "up={}", u.up_secs);
        assert!((u.possible_secs - 3600.0).abs() < 1.0, "possible={}", u.possible_secs);
        assert!((u.pct - 100.0).abs() < 0.01, "pct={}", u.pct);

        // A segment that starts before the window is clipped at the cutoff.
        let store = open_test("uptime-clip");
        store.begin("bob", "w1", 10.0, t_now - 2.0 * w);
        store.end("bob", "w1", t_now - w + 3600.0); // 1h inside the window
        let u = store.uptime_at("bob", t_now);
        assert!((u.up_secs - 3600.0).abs() < 1.0, "up={}", u.up_secs);
        assert!((u.possible_secs - w).abs() < 1e-6, "possible={}", u.possible_secs);
    }

    // 14. Env overrides for window/grace, with fallback to defaults.
    #[test]
    fn env_overrides_window_and_grace() {
        let _guard = env_lock();
        unsafe {
            std::env::set_var("RELAY_AVAILABILITY_WINDOW_SECS", "120");
            std::env::set_var("RELAY_DISCONNECT_GRACE_SECS", "5");
        }
        let dir = TempDir::new("availability-env");
        let path = dir.file("availability");
        let store = AvailabilityStore::open(&path).unwrap();
        assert!((store.window_secs() - 120.0).abs() < 1e-9);
        assert!((store.grace_secs() - 5.0).abs() < 1e-9);

        // Unparseable values fall back to the defaults.
        unsafe {
            std::env::set_var("RELAY_AVAILABILITY_WINDOW_SECS", "abc");
            std::env::set_var("RELAY_DISCONNECT_GRACE_SECS", "-1");
        }
        let dir2 = TempDir::new("availability-env2");
        let path2 = dir2.file("availability");
        let store2 = AvailabilityStore::open(&path2).unwrap();
        assert!((store2.window_secs() - AVAILABILITY_WINDOW_SECS_DEFAULT).abs() < 1e-9);
        assert!((store2.grace_secs() - DISCONNECT_GRACE_SECS_DEFAULT).abs() < 1e-9);

        unsafe {
            std::env::remove_var("RELAY_AVAILABILITY_WINDOW_SECS");
            std::env::remove_var("RELAY_DISCONNECT_GRACE_SECS");
        }
    }

    // 21. The 15 s ticker rebases every eligible worker. A tick with the same
    //     tps must extend the open segment, not append a new one: one hour of
    //     ticks used to add 240 segments per worker until the store hit its
    //     cap and every call became a full scan plus a full clone.
    #[test]
    fn tick_with_unchanged_tps_keeps_one_segment() {
        let store = open_test("tick-steady");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 20_000.0;
        store.begin("alice", "w1", 10.0, t0);
        for i in 1..=1000 {
            store.tick("alice", "w1", 10.0, t0 + 15.0 * i as f64);
        }
        assert_eq!(store.segment_count(), 1, "steady ticks must not add segments");
        let at = t0 + 15_000.0;
        let score = store.score_at("alice", at);
        assert!((score - 10.0 * w).abs() < 1e-3, "score={score}");
        let u = store.uptime_at("alice", at);
        assert!((u.up_secs - 15_000.0).abs() < 1e-6, "up={}", u.up_secs);
    }

    // 21b. The real load: 8 workers ticked every 15 s for a whole day. This
    //      used to leave 46,080 segments a day, so the 200,000 cap was hit in
    //      about 4.3 days and in-window history was dropped. Each worker must
    //      keep one segment, and a full day online must read as 100% uptime.
    #[test]
    fn eight_workers_ticking_for_a_day_keep_one_segment_each() {
        let store = open_test("tick-day");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let day = 86_400.0;
        let t0 = now() - day - 100.0;
        let names: Vec<String> = (0..8).map(|i| format!("w{i}")).collect();
        for name in &names {
            store.begin("alice", name, 10.0, t0);
        }
        for i in 1..=(day / 15.0) as u64 {
            let ts = t0 + 15.0 * i as f64;
            // Measured speed wobbles a little after each job.
            let tps = if i % 3 == 0 { 10.1 } else { 9.95 };
            for name in &names {
                store.tick("alice", name, tps, ts);
            }
        }
        assert_eq!(store.segment_count(), 8, "steady ticks must not add segments");
        let at = t0 + day;
        let u = store.uptime_at("alice", at);
        assert!((u.pct - 100.0).abs() < 1e-6, "uptime={}%", u.pct);
        let score = store.score_at("alice", at);
        assert!((score - 8.0 * 10.0 * w).abs() < 1e-3, "score={score}");
    }

    // 22. Small wobble in measured tps (within the rebase tolerance) does not
    //     split the segment either; the open segment keeps its tps.
    #[test]
    fn tick_within_tolerance_keeps_one_segment() {
        let store = open_test("tick-wobble");
        let t0 = now() - 20_000.0;
        store.begin("alice", "w1", 10.0, t0);
        for i in 1..=200 {
            let tps = if i % 2 == 0 { 10.1 } else { 9.9 };
            store.tick("alice", "w1", tps, t0 + 15.0 * i as f64);
        }
        assert_eq!(store.segment_count(), 1);
    }

    // 23. A real tps change opens exactly one new segment, and older time is
    //     still scored at the old tps.
    #[test]
    fn tick_with_changed_tps_opens_exactly_one_segment() {
        let store = open_test("tick-change");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 20_000.0;
        store.begin("alice", "w1", 10.0, t0);
        for i in 1..=40 {
            store.tick("alice", "w1", 10.0, t0 + 15.0 * i as f64); // to t0+600
        }
        for i in 41..=80 {
            store.tick("alice", "w1", 20.0, t0 + 15.0 * i as f64); // to t0+1200
        }
        assert_eq!(store.segment_count(), 2);
        // Raw: 10 x 615 + 20 x 585 = 17_850 over 1200 s of tenure.
        let score = store.score_at("alice", t0 + 1200.0);
        assert!((score - 17_850.0 * w / 1200.0).abs() < 1.0, "score={score}");
    }

    // 24. A change on a segment younger than a minute waits until the segment
    //     is a minute old, so a busy worker whose average moves after every job
    //     still adds at most one segment a minute. Starting or stopping to
    //     earn (tps to or from 0) applies at once.
    #[test]
    fn tick_rebases_at_most_once_a_minute_except_zero_crossings() {
        let store = open_test("tick-rate");
        let t0 = now() - 20_000.0;
        store.begin("alice", "w1", 10.0, t0);
        for i in 1..=40 {
            // A different tps every tick for 10 minutes.
            let tps = 10.0 + i as f64;
            store.tick("alice", "w1", tps, t0 + 15.0 * i as f64);
        }
        let count = store.segment_count();
        assert!((10..=11).contains(&count), "count={count}");

        let store = open_test("tick-zero");
        store.begin("bob", "w1", 0.0, t0);
        store.tick("bob", "w1", 25.0, t0 + 15.0);
        assert_eq!(store.segment_count(), 2, "0 -> 25 tps applies at once");
        store.tick("bob", "w1", 0.0, t0 + 30.0);
        assert_eq!(store.segment_count(), 3, "25 -> 0 tps applies at once");
    }

    // 25. A store written by the old ticker (one segment per 15 s tick) is
    //     merged on open: back-to-back segments with the same key and tps
    //     become one, and scores and uptime do not change.
    #[test]
    fn open_merges_back_to_back_segments_with_equal_tps() {
        let dir = TempDir::new("availability-merge-on-open");
        let path = dir.file("availability");
        let w = AVAILABILITY_WINDOW_SECS_DEFAULT;
        let t0 = now() - 50_000.0;
        let mut segments = Vec::new();
        for i in 0..1000 {
            let start = t0 + 15.0 * i as f64;
            let end = if i == 999 { None } else { Some(start + 15.0) };
            segments.push(AvailSegment {
                owner: "alice".into(), name: "w1".into(), tps: 10.0, start, end,
            });
        }
        // A tps change and a gap must survive the merge.
        segments.push(AvailSegment {
            owner: "bob".into(), name: "w1".into(), tps: 5.0, start: t0, end: Some(t0 + 100.0),
        });
        segments.push(AvailSegment {
            owner: "bob".into(), name: "w1".into(), tps: 7.0, start: t0 + 100.0, end: Some(t0 + 200.0),
        });
        segments.push(AvailSegment {
            owner: "bob".into(), name: "w1".into(), tps: 7.0, start: t0 + 300.0, end: Some(t0 + 400.0),
        });
        let data = AvailData { segments, first_seen: Default::default() };
        fs::write(&path, serde_json::to_vec(&data).unwrap()).unwrap();

        let store = AvailabilityStore::open_with_config(
            &path, w, DISCONNECT_GRACE_SECS_DEFAULT, AVAILABILITY_MAX_SEGMENTS,
        )
        .unwrap();
        assert_eq!(store.segment_count(), 4, "alice merges to 1, bob keeps 3");
        let at = t0 + 15_000.0;
        let alice = store.score_at("alice", at);
        assert!((alice - 10.0 * w).abs() < 1e-3, "alice={alice}");
        assert!(store.is_online_at("alice", at), "the merged segment is still open");
        let bob_raw = 5.0 * 100.0 + 7.0 * 100.0 + 7.0 * 100.0;
        let bob = store.score_at("bob", at);
        assert!((bob - bob_raw * w / 15_000.0).abs() < 1e-3, "bob={bob}");
        let u = store.uptime_at("bob", at);
        assert!((u.up_secs - 300.0).abs() < 1e-6, "up={}", u.up_secs);
    }

    // 27. begin, end and tick change memory only. They used to rewrite the
    //     whole file (tens of MB at the segment cap) on every call.
    #[test]
    fn mutations_do_not_write_the_file() {
        let dir = TempDir::new("availability-deferred");
        let path = dir.file("availability");
        let store = AvailabilityStore::open_with_config(
            &path,
            AVAILABILITY_WINDOW_SECS_DEFAULT,
            DISCONNECT_GRACE_SECS_DEFAULT,
            AVAILABILITY_MAX_SEGMENTS,
        )
        .unwrap();
        let t0 = now() - 1000.0;
        store.begin("alice", "w1", 10.0, t0);
        store.tick("alice", "w1", 20.0, t0 + 120.0);
        store.end("alice", "w1", t0 + 200.0);
        store.close_owner("alice", t0 + 300.0);
        assert!(!path.exists(), "a mutation wrote the file inline");
        assert_eq!(store.segment_count(), 2);
        store.flush().unwrap();
        store.flush().unwrap();
        assert_eq!(store.disk_writes(), 1, "a clean store is not written again");
        // A no-op tick leaves the store clean.
        store.begin("alice", "w1", 10.0, t0 + 400.0);
        store.flush().unwrap();
        store.tick("alice", "w1", 10.0, t0 + 415.0);
        store.flush().unwrap();
        assert_eq!(store.disk_writes(), 2);
        drop(store);
        let reopened = AvailabilityStore::open_with_config(
            &path,
            AVAILABILITY_WINDOW_SECS_DEFAULT,
            DISCONNECT_GRACE_SECS_DEFAULT,
            AVAILABILITY_MAX_SEGMENTS,
        )
        .unwrap();
        assert_eq!(reopened.segment_count(), 3);
        assert!(reopened.is_online("alice"));
    }

    // 28. begin and end run on the ticker's blocking thread and on worker
    //     register and disconnect, while the saver and Drop flush. Writers
    //     that overlapped used to share one temporary file and could publish
    //     interleaved bytes, or an older snapshot over a newer one, and
    //     relayd then refused to start ("cannot open availability file").
    #[test]
    fn concurrent_mutations_and_flushes_leave_a_file_that_reopens() {
        let dir = TempDir::new("availability-threads");
        let path = dir.file("availability");
        let store = std::sync::Arc::new(
            AvailabilityStore::open_with_config(
                &path,
                AVAILABILITY_WINDOW_SECS_DEFAULT,
                DISCONNECT_GRACE_SECS_DEFAULT,
                AVAILABILITY_MAX_SEGMENTS,
            )
            .unwrap(),
        );
        // Seed a thousand closed segments so each write takes a while.
        let t0 = now() - 100_000.0;
        for i in 0..1000 {
            let ts = t0 + 3.0 * i as f64;
            store.begin("seed", "w1", 5.0, ts);
            store.end("seed", "w1", ts + 1.0);
        }
        let threads: Vec<_> = (0..8)
            .map(|id| {
                let store = store.clone();
                std::thread::spawn(move || {
                    let name = format!("w{id}");
                    for i in 0..20 {
                        // Gaps between segments, so nothing merges on reopen.
                        let ts = t0 + 3.0 * i as f64;
                        store.begin("alice", &name, 10.0, ts);
                        store.flush().unwrap();
                        store.end("alice", &name, ts + 1.0);
                        store.flush().unwrap();
                    }
                })
            })
            .collect();
        for t in threads {
            t.join().unwrap();
        }
        let expected = store.segment_count();
        assert_eq!(expected, 1000 + 8 * 20);
        drop(std::sync::Arc::into_inner(store).unwrap());
        let reopened = AvailabilityStore::open_with_config(
            &path,
            AVAILABILITY_WINDOW_SECS_DEFAULT,
            DISCONNECT_GRACE_SECS_DEFAULT,
            AVAILABILITY_MAX_SEGMENTS,
        )
        .expect("the file must parse after overlapping writes");
        assert_eq!(reopened.segment_count(), expected, "an older snapshot landed last");
    }

    // 26. The store file is written compact. At the old segment volume the
    //     pretty-printed file was 28 MB, about twice the compact size.
    #[test]
    fn persist_writes_compact_json() {
        let dir = TempDir::new("availability-compact");
        let path = dir.file("availability");
        let store = AvailabilityStore::open_with_config(
            &path,
            AVAILABILITY_WINDOW_SECS_DEFAULT,
            DISCONNECT_GRACE_SECS_DEFAULT,
            AVAILABILITY_MAX_SEGMENTS,
        )
        .unwrap();
        store.begin("alice", "w1", 10.0, now() - 100.0);
        store.flush().unwrap();
        let text = fs::read_to_string(&path).unwrap();
        assert!(!text.contains('\n'), "expected compact JSON, got: {text}");
    }
}