//! Abuse-pattern monitoring for the contribution/exchange system (Doug's
//! contribution-system spec §14, Dec 18 2026).
//!
//! Unlimited spare-capacity borrowing creates an abuse risk: members could
//! create disposable requesting accounts to generate positive exchange
//! balances for a provider account they control. Rolling expiry limits
//! accumulation but does not eliminate the attack. This module is
//! MONITORING + VISIBILITY, not enforcement: it detects suspicious reciprocal
//! traffic and disposable-account patterns, counts replayed completion
//! records (duplicate exchange ids) and self-service attempts, and exposes a
//! summary for the dashboard.
//!
//! # Honest identity limitations
//!
//! - Member identity is a self-declared owner name backed by an API key;
//!   there is no external KYM (know-your-member) verification, so an
//!   attacker can freely mint additional "different" owner names.
//! - Duplicate PHYSICAL capacity detection is limited to the owner+worker-
//!   name dedupe done by the availability module; this module cannot see
//!   hardware.
//! - Balanced accounting and expiry alone do NOT make the system abuse-proof.
//!
//! # Detection rules
//!
//! - Reciprocal traffic: for an unordered pair {A,B}, if BOTH A→B and B→A
//!   supplied totals are >= RECIPROCITY_MIN_CREDITS and the max/min direction
//!   ratio is <= RECIPROCITY_RATIO_MAX, raise ONE "reciprocal_traffic" flag
//!   per pair (flagged pairs are remembered, never re-flagged).
//! - Disposable account: an owner whose first-seen exchange is <=
//!   DISPOSABLE_MAX_AGE_SECS old, with >= DISPOSABLE_MIN_COUNTERPARTIES
//!   distinct counterparties (either direction) and total supplied >=
//!   DISPOSABLE_MIN_CREDITS, raises ONE "disposable_account" flag per owner.
//! - `note_duplicate`: counter + "replay_attempt" flag (subject = exchange
//!   id). Never deduped — every replay attempt is signal.
//! - `note_self_service`: counter ONLY, deliberately not flagged.
//!   Self-service (provider == requester) is normal usage — a member
//!   consuming their own capacity — not an abuse signal. The old per-event
//!   flag flooded the dashboard's abuse feed: on a fleet where most requests
//!   run on the requester's own nodes, every request raised a
//!   "provider == requester" flag and buried the real signals. The running
//!   total remains in `AbuseSummary::self_service_count`; "self_service"
//!   flags persisted by older versions are dropped on load.
//!
//! # Persistence
//!
//! `AbuseMonitor::open` persists owner stats, the flagged-pair and
//! flagged-owner sets, counters and the capped flag list. Feed calls change
//! memory only; the shared saver (`crate::persist`) writes the file every
//! few seconds. Per-direction pair flows are NOT persisted: after a
//! restart they are re-accumulated from live feed events. Owners/pairs
//! already flagged stay in the flagged sets, so a flagged pair or owner is
//! never re-flagged after restart even though its flow history is gone.
//! `AbuseMonitor::new` is in-memory only.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::persist::{self, Flush, IfUnreadable, JsonFile};

/// Both directions of a pair must each supply at least this many credits for
/// the pair to be a reciprocal-traffic candidate.
pub const RECIPROCITY_MIN_CREDITS: f64 = 1_000.0;
/// Direction ratio outside [1/RATIO, RATIO] => not reciprocal.
pub const RECIPROCITY_RATIO_MAX: f64 = 3.0;
/// An owner whose first-seen exchange is within this many seconds of "now"
/// counts as new for the disposable-account check (7 days).
pub const DISPOSABLE_MAX_AGE_SECS: f64 = 604_800.0;
/// Distinct counterparties (either direction) required for the disposable
/// check.
pub const DISPOSABLE_MIN_COUNTERPARTIES: usize = 5;
/// Total credits supplied (as provider) required for the disposable check.
pub const DISPOSABLE_MIN_CREDITS: f64 = 10_000.0;
/// Flag list cap: newest kept, oldest dropped.
pub const FLAGS_CAP: usize = 500;

/// One monitoring signal. `kind` is one of "reciprocal_traffic",
/// "disposable_account", "replay_attempt"; `subject` is an owner name, a
/// pair "a<->b", or an exchange id. (Legacy "self_service" flags may still
/// exist in persisted files; they are dropped on load — see note_self_service.)
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AbuseFlag {
    pub ts: f64,
    pub kind: String,
    pub subject: String,
    pub detail: String,
}

/// Dashboard-facing aggregate counts.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct AbuseSummary {
    pub pairs_tracked: usize,
    pub owners_tracked: usize,
    pub duplicate_count: u64,
    pub self_service_count: u64,
    pub open_flags: usize,
}

/// Per-owner stats, tracked from the first `note_exchange` involving the
/// owner (either direction). `exchanges` counts events where the owner
/// appears in EITHER role; `total_supplied` counts credits supplied as
/// provider only.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct OwnerStats {
    /// Epoch seconds of the first exchange involving this owner.
    first_seen: f64,
    /// Credits supplied as provider (disposable-check input).
    total_supplied: f64,
    /// Distinct names seen on the other side, either direction.
    #[serde(default)]
    counterparties: HashSet<String>,
    /// Exchanges involving this owner in either role.
    exchanges: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct AbuseData {
    /// Per-owner stats, keyed by owner name.
    #[serde(default)]
    owners: HashMap<String, OwnerStats>,
    /// Unordered pair keys ("a<->b", sorted) already flagged reciprocal.
    #[serde(default)]
    flagged_pairs: HashSet<String>,
    /// Owners already flagged disposable (flag once per owner).
    #[serde(default)]
    flagged_owners: HashSet<String>,
    /// Replayed completion records rejected (duplicate exchange ids).
    #[serde(default)]
    duplicate_count: u64,
    /// Self-service exchange attempts skipped (provider == requester).
    #[serde(default)]
    self_service_count: u64,
    /// Flags newest-first, capped at FLAGS_CAP (oldest dropped).
    #[serde(default)]
    flags: VecDeque<AbuseFlag>,
}

#[derive(Default)]
struct Inner {
    data: AbuseData,
    /// Per-direction flow totals keyed (provider, requester). NOT persisted:
    /// re-accumulated from live traffic after a restart (see module docs).
    flows: HashMap<(String, String), f64>,
}

/// Unordered pair key. Owner names are restricted to [a-z0-9._-] (see
/// owners.rs), so the "<->" separator cannot collide with a name.
fn pair_key(a: &str, b: &str) -> String {
    if a <= b {
        format!("{a}<->{b}")
    } else {
        format!("{b}<->{a}")
    }
}

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or_default()
}

pub struct AbuseMonitor {
    /// In-memory for `new()`, which never writes.
    file: JsonFile,
    inner: Mutex<Inner>,
}

impl Default for AbuseMonitor {
    fn default() -> Self {
        Self::new()
    }
}

impl AbuseMonitor {
    /// In-memory monitor (no persistence).
    pub fn new() -> Self {
        Self { file: JsonFile::in_memory(), inner: Mutex::new(Inner::default()) }
    }

    /// Persistent monitor: counters + flags + owner stats survive restarts.
    /// Pair flows are NOT persisted — they are recomputed from feed events
    /// after restart (module docs).
    pub fn open(path: impl AsRef<Path>) -> Result<Self, std::io::Error> {
        let path = path.as_ref().to_path_buf();
        let monitor = Self { file: JsonFile::new(&path), inner: Mutex::new(Inner::default()) };
        if let Some(mut data) = persist::load_json::<AbuseData>(&path, IfUnreadable::StartEmpty)? {
            // Legacy cleanup: per-event self_service flags are no longer
            // produced (self-service is counted, not flagged — see
            // note_self_service). Drop persisted ones so the abuse feed shows
            // only real signals after the upgrade.
            data.flags.retain(|f| f.kind != "self_service");
            *monitor.lock() = Inner { data, ..Inner::default() };
        }
        Ok(monitor)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Write pending changes to disk (blocking). No-op for in-memory
    /// monitors. See `crate::persist`.
    pub fn flush(&self) -> Result<(), std::io::Error> {
        self.file.flush(|| self.lock().data.clone())
    }

    /// Completed file writes since open.
    pub fn disk_writes(&self) -> u64 {
        self.file.writes()
    }

    /// Feed EVERY recorded exchange (the relay core calls this alongside the
    /// exchange ledger). `provider` did `credits` of work for `requester`.
    /// Non-finite or negative credit amounts are ignored (defensive; the
    /// relay only feeds recorded exchanges).
    pub fn note_exchange(&self, provider: &str, requester: &str, credits: f64, ts: f64) {
        if !credits.is_finite() || credits < 0.0 {
            return;
        }
        let self_service = provider == requester;
        let mut inner = self.lock();
        // Owner stats for both sides: counterparties count in EITHER
        // direction; total_supplied accrues to the provider only. A
        // self-service pair never reaches here in normal operation (the
        // relay reports those via note_self_service); defensively we track
        // the owner but never count self as a counterparty.
        Self::touch_owner(
            &mut inner,
            provider,
            ts,
            if self_service { None } else { Some(requester) },
            Some(credits),
        );
        if !self_service {
            Self::touch_owner(&mut inner, requester, ts, Some(provider), None);
            // Per-direction flow, keyed (provider, requester).
            let fwd = (provider.to_string(), requester.to_string());
            let bwd = (requester.to_string(), provider.to_string());
            *inner.flows.entry(fwd.clone()).or_default() += credits;
            Self::check_reciprocal(&mut inner, &fwd, &bwd, ts);
        }
        Self::check_disposable(&mut inner, provider, ts);
        self.file.mark_dirty();
    }

    /// A duplicate exchange id was rejected (replayed completion record).
    /// Counted and flagged every time — replays are never deduped.
    pub fn note_duplicate(&self, exchange_id: &str, ts: f64) {
        let mut inner = self.lock();
        inner.data.duplicate_count = inner.data.duplicate_count.saturating_add(1);
        Self::push_flag(
            &mut inner,
            ts,
            "replay_attempt",
            exchange_id,
            "duplicate exchange id rejected (replayed completion record)".to_string(),
        );
        self.file.mark_dirty();
    }

    /// A self-service exchange attempt (provider == requester) was skipped.
    ///
    /// Counted only, deliberately NOT flagged: self-service is normal usage
    /// (a member consuming their own capacity), not an abuse signal. The old
    /// per-event flag flooded the dashboard's abuse feed on fleets where most
    /// requests run on the requester's own nodes. The running total remains
    /// visible in `AbuseSummary::self_service_count`.
    pub fn note_self_service(&self, _owner: &str, _credits: f64, _ts: f64) {
        let mut inner = self.lock();
        inner.data.self_service_count = inner.data.self_service_count.saturating_add(1);
        self.file.mark_dirty();
    }

    /// Flags newest-first, capped at FLAGS_CAP (oldest dropped).
    pub fn flags(&self) -> Vec<AbuseFlag> {
        self.lock().data.flags.iter().cloned().collect()
    }

    pub fn summary(&self) -> AbuseSummary {
        Self::summary_from(&self.lock())
    }

    /// Dashboard-ready JSON: summary + recent flags + per-owner stats
    /// (first_seen, total_supplied, distinct counterparties, exchanges) +
    /// per-pair flow totals (in-memory only; empty after a restart until
    /// traffic re-accumulates).
    pub fn summary_json(&self) -> serde_json::Value {
        let inner = self.lock();
        let summary = Self::summary_from(&inner);
        let mut names: Vec<&String> = inner.data.owners.keys().collect();
        names.sort();
        let mut owners = serde_json::Map::new();
        for name in names {
            let o = &inner.data.owners[name];
            owners.insert(
                name.clone(),
                serde_json::json!({
                    "first_seen": o.first_seen,
                    "total_supplied": o.total_supplied,
                    "distinct_counterparties": o.counterparties.len(),
                    "exchanges": o.exchanges,
                }),
            );
        }
        // Unordered pair flows, deduped and sorted for stable output.
        let mut pair_keys: Vec<String> = Vec::new();
        let mut seen = HashSet::new();
        for (a, b) in inner.flows.keys() {
            let key = pair_key(a, b);
            if seen.insert(key.clone()) {
                pair_keys.push(key);
            }
        }
        pair_keys.sort();
        let mut pairs = serde_json::Map::new();
        for key in &pair_keys {
            let (a, b) = key.split_once("<->").expect("pair key contains separator");
            let ab = inner.flows.get(&(a.to_string(), b.to_string())).copied().unwrap_or(0.0);
            let ba = inner.flows.get(&(b.to_string(), a.to_string())).copied().unwrap_or(0.0);
            pairs.insert(
                key.clone(),
                serde_json::json!({
                    "a": a,
                    "b": b,
                    "a_to_b": ab,
                    "b_to_a": ba,
                    "flagged": inner.data.flagged_pairs.contains(key),
                }),
            );
        }
        serde_json::json!({
            "summary": {
                "pairs_tracked": summary.pairs_tracked,
                "owners_tracked": summary.owners_tracked,
                "duplicate_count": summary.duplicate_count,
                "self_service_count": summary.self_service_count,
                "open_flags": summary.open_flags,
            },
            "flags": inner.data.flags,
            "owners": owners,
            "pairs": pairs,
        })
    }

    fn summary_from(inner: &Inner) -> AbuseSummary {
        let mut seen = HashSet::new();
        for (a, b) in inner.flows.keys() {
            seen.insert(pair_key(a, b));
        }
        AbuseSummary {
            pairs_tracked: seen.len(),
            owners_tracked: inner.data.owners.len(),
            duplicate_count: inner.data.duplicate_count,
            self_service_count: inner.data.self_service_count,
            open_flags: inner.data.flags.len(),
        }
    }

    /// Record one owner's appearance in an exchange. `counterparty` is the
    /// other side's name (None for a defensive self-pair); `supplied` is
    /// Some(credits) only for the provider side.
    fn touch_owner(inner: &mut Inner, name: &str, ts: f64, counterparty: Option<&str>, supplied: Option<f64>) {
        let entry = inner.data.owners.entry(name.to_string()).or_default();
        // first_seen = first event ts; keep the earliest if events arrive
        // out of order.
        if entry.exchanges == 0 || ts < entry.first_seen {
            entry.first_seen = ts;
        }
        entry.exchanges = entry.exchanges.saturating_add(1);
        if let Some(c) = counterparty {
            if c != name {
                entry.counterparties.insert(c.to_string());
            }
        }
        if let Some(c) = supplied {
            entry.total_supplied += c;
        }
    }

    /// Reciprocal-traffic check for one unordered pair, called after the
    /// per-direction flow was updated. Flags ONCE per pair.
    fn check_reciprocal(inner: &mut Inner, fwd: &(String, String), bwd: &(String, String), ts: f64) {
        let a_to_b = inner.flows.get(fwd).copied().unwrap_or(0.0);
        let b_to_a = inner.flows.get(bwd).copied().unwrap_or(0.0);
        if a_to_b < RECIPROCITY_MIN_CREDITS || b_to_a < RECIPROCITY_MIN_CREDITS {
            return;
        }
        let ratio = a_to_b.max(b_to_a) / a_to_b.min(b_to_a);
        if ratio > RECIPROCITY_RATIO_MAX {
            return;
        }
        let key = pair_key(&fwd.0, &fwd.1);
        if inner.data.flagged_pairs.insert(key.clone()) {
            Self::push_flag(
                inner,
                ts,
                "reciprocal_traffic",
                &key,
                format!("mutual supply {key}: a->b={a_to_b:.0} b->a={b_to_a:.0} ratio={ratio:.2}"),
            );
        }
    }

    /// Disposable-account check for the provider side of an exchange. Flags
    /// ONCE per owner.
    fn check_disposable(inner: &mut Inner, owner: &str, ts: f64) {
        if inner.data.flagged_owners.contains(owner) {
            return;
        }
        let Some(entry) = inner.data.owners.get(owner) else {
            return;
        };
        let age = now() - entry.first_seen;
        if age > DISPOSABLE_MAX_AGE_SECS {
            return;
        }
        if entry.counterparties.len() < DISPOSABLE_MIN_COUNTERPARTIES
            || entry.total_supplied < DISPOSABLE_MIN_CREDITS
        {
            return;
        }
        inner.data.flagged_owners.insert(owner.to_string());
        Self::push_flag(
            inner,
            ts,
            "disposable_account",
            owner,
            format!(
                "first seen {}s ago with {} distinct counterparties and {:.0} credits supplied",
                age,
                entry.counterparties.len(),
                entry.total_supplied
            ),
        );
    }

    /// Push a flag newest-first and enforce the cap (oldest dropped).
    fn push_flag(inner: &mut Inner, ts: f64, kind: &str, subject: &str, detail: String) {
        inner.data.flags.push_front(AbuseFlag {
            ts,
            kind: kind.to_string(),
            subject: subject.to_string(),
            detail,
        });
        inner.data.flags.truncate(FLAGS_CAP);
    }
}

impl Flush for AbuseMonitor {
    fn flush(&self) -> std::io::Result<()> {
        AbuseMonitor::flush(self)
    }
}

impl Drop for AbuseMonitor {
    /// Write what the saver has not written yet.
    fn drop(&mut self) {
        if let Err(e) = AbuseMonitor::flush(self) {
            tracing::warn!("abuse monitor flush on drop failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn temp_path(name: &str) -> std::path::PathBuf {
        std::env::temp_dir().join(format!("abuse-test-{name}-{}.json", now() as u64))
    }

    #[test]
    fn reciprocal_pair_flagged_once() {
        let m = AbuseMonitor::new();
        let t = now();
        // Each direction must reach RECIPROCITY_MIN_CREDITS in TOTAL, so two
        // 600-credit exchanges per direction (1200 each) cross the bar.
        m.note_exchange("a", "b", 600.0, t);
        m.note_exchange("b", "a", 600.0, t);
        assert!(m.flags().is_empty(), "600+600 per direction is under the threshold");
        m.note_exchange("a", "b", 600.0, t);
        m.note_exchange("b", "a", 600.0, t);
        let flags = m.flags();
        assert_eq!(flags.len(), 1);
        assert_eq!(flags[0].kind, "reciprocal_traffic");
        assert_eq!(flags[0].subject, "a<->b");
        // More traffic does not re-flag the same pair.
        m.note_exchange("a", "b", 5_000.0, t);
        m.note_exchange("b", "a", 5_000.0, t);
        assert_eq!(m.flags().len(), 1);
    }

    #[test]
    fn one_directional_not_flagged() {
        let m = AbuseMonitor::new();
        let t = now();
        for _ in 0..5 {
            m.note_exchange("a", "b", 1_000.0, t);
        }
        // A->B supplied 5000, B->A supplied 0: no reciprocity.
        assert!(m.flags().is_empty());
    }

    #[test]
    fn disproportionate_not_flagged() {
        let m = AbuseMonitor::new();
        let t = now();
        m.note_exchange("a", "b", 5_000.0, t);
        m.note_exchange("b", "a", 100.0, t);
        // Ratio 50 >> RECIPROCITY_RATIO_MAX (and B->A is under the minimum).
        assert!(m.flags().is_empty());
    }

    #[test]
    fn below_threshold_not_flagged() {
        let m = AbuseMonitor::new();
        let t = now();
        m.note_exchange("a", "b", 500.0, t);
        m.note_exchange("b", "a", 500.0, t);
        // Both directions under RECIPROCITY_MIN_CREDITS.
        assert!(m.flags().is_empty());
    }

    #[test]
    fn disposable_account_flagged() {
        let m = AbuseMonitor::new();
        let t = now();
        // New owner, first_seen recent: 5 distinct counterparties, 10k supplied.
        for i in 0..DISPOSABLE_MIN_COUNTERPARTIES {
            m.note_exchange("newbie", &format!("cp{i}"), 2_000.0, t);
        }
        let flags = m.flags();
        assert_eq!(flags.len(), 1);
        assert_eq!(flags[0].kind, "disposable_account");
        assert_eq!(flags[0].subject, "newbie");
        // Flagged once: more traffic from the same owner does not re-flag.
        m.note_exchange("newbie", "cp9", 5_000.0, t);
        assert_eq!(m.flags().len(), 1);
    }

    #[test]
    fn old_account_not_flagged() {
        let m = AbuseMonitor::new();
        let t = now();
        let old = t - 30.0 * 86400.0;
        // Same volumes as the disposable test, but first_seen 30 days ago.
        m.note_exchange("oldie", "p0", 2_000.0, old);
        for i in 1..DISPOSABLE_MIN_COUNTERPARTIES {
            m.note_exchange("oldie", &format!("p{i}"), 2_000.0, t);
        }
        assert!(m.flags().is_empty(), "30-day-old account is past the disposable window");
    }

    #[test]
    fn duplicate_flags_but_self_service_only_counts() {
        let m = AbuseMonitor::new();
        let t = now();
        m.note_duplicate("ex-1", t);
        m.note_duplicate("ex-1", t + 1.0); // not deduped: each attempt is signal
        m.note_self_service("a", 250.0, t);
        let s = m.summary();
        assert_eq!(s.duplicate_count, 2);
        assert_eq!(s.self_service_count, 1);
        // Self-service is counted but NOT flagged: it is normal usage, not
        // an abuse signal, and must not pollute the abuse feed.
        assert_eq!(s.open_flags, 2);
        let flags = m.flags();
        assert_eq!(flags.iter().filter(|f| f.kind == "replay_attempt").count(), 2);
        assert!(flags.iter().all(|f| f.kind != "self_service"));
        assert_eq!(flags[0].subject, "ex-1");
    }

    #[test]
    fn flags_capped() {
        let m = AbuseMonitor::new();
        let t = now();
        let total = FLAGS_CAP + 50;
        for i in 1..=total {
            m.note_duplicate(&format!("ex-{i}"), t + i as f64);
        }
        let flags = m.flags();
        assert_eq!(flags.len(), FLAGS_CAP);
        // Newest kept, oldest dropped: ex-{total} first, ex-{51} last.
        assert_eq!(flags[0].subject, format!("ex-{total}"));
        assert_eq!(flags[FLAGS_CAP - 1].subject, format!("ex-{}", total - FLAGS_CAP + 1));
        assert_eq!(m.summary().duplicate_count, total as u64);
    }

    #[test]
    fn summary_and_json_shape() {
        let m = AbuseMonitor::new();
        let t = now();
        m.note_exchange("a", "b", 600.0, t);
        m.note_exchange("b", "a", 600.0, t);
        m.note_exchange("a", "b", 600.0, t);
        m.note_exchange("b", "a", 600.0, t); // reciprocal flag on the last event
        m.note_duplicate("ex-x", t);
        m.note_self_service("a", 100.0, t);
        let s = m.summary();
        assert_eq!(s.pairs_tracked, 1);
        assert_eq!(s.owners_tracked, 2);
        assert_eq!(s.duplicate_count, 1);
        assert_eq!(s.self_service_count, 1);
        assert_eq!(s.open_flags, m.flags().len());
        assert_eq!(s.open_flags, 2);
        let json = m.summary_json();
        assert!(json["owners"].is_object());
        assert!(json["pairs"].is_object());
        assert!(json["flags"].is_array());
        assert_eq!(json["summary"]["pairs_tracked"].as_u64(), Some(1));
        assert_eq!(json["summary"]["open_flags"].as_u64(), Some(2));
        // Per-owner stats: first_seen, total_supplied, distinct
        // counterparties, exchanges.
        let a = &json["owners"]["a"];
        assert!((a["first_seen"].as_f64().unwrap() - t).abs() < 1e-6);
        assert!((a["total_supplied"].as_f64().unwrap() - 1200.0).abs() < 1e-6);
        assert_eq!(a["distinct_counterparties"].as_u64(), Some(1));
        assert_eq!(a["exchanges"].as_u64(), Some(4));
        // Per-pair flow totals, flagged.
        let pairs = json["pairs"].as_object().unwrap();
        assert_eq!(pairs.len(), 1);
        let entry = pairs.values().next().unwrap();
        assert!((entry["a_to_b"].as_f64().unwrap() - 1200.0).abs() < 1e-6);
        assert!((entry["b_to_a"].as_f64().unwrap() - 1200.0).abs() < 1e-6);
        assert_eq!(entry["flagged"].as_bool(), Some(true));
    }

    /// Each feed call used to rewrite the file inline; they now change
    /// memory only until a flush.
    #[test]
    fn feed_calls_stay_in_memory_until_flush() {
        let path = temp_path("deferred");
        let _ = fs::remove_file(&path);
        let m = AbuseMonitor::open(&path).unwrap();
        for i in 0..100 {
            m.note_exchange("a", "b", 1.0, now());
            m.note_self_service("a", 1.0, now());
            m.note_duplicate(&format!("ex-{i}"), now());
        }
        assert!(!path.exists(), "a feed call wrote the abuse file inline");
        m.flush().unwrap();
        assert_eq!(m.disk_writes(), 1);
        drop(m);
        let reopened = AbuseMonitor::open(&path).unwrap();
        assert_eq!(reopened.summary().self_service_count, 100);
        assert_eq!(reopened.summary().duplicate_count, 100);
        drop(reopened);
        let _ = fs::remove_file(&path);
    }

    // Statistics must never stop relayd from starting.
    #[test]
    fn a_corrupt_abuse_file_starts_empty() {
        let path = temp_path("corrupt");
        fs::write(&path, b"").unwrap();
        let m = AbuseMonitor::open(&path).expect("a corrupt abuse file must not block startup");
        assert!(m.flags().is_empty());
        assert!(!path.exists(), "the bad file must be moved aside");
    }

    #[test]
    fn persistence_roundtrip() {
        let path = temp_path("persist");
        let t0 = now();
        {
            let m = AbuseMonitor::open(&path).unwrap();
            m.note_exchange("a", "b", 600.0, t0);
            m.note_exchange("b", "a", 600.0, t0);
            m.note_exchange("a", "b", 600.0, t0 + 1.0);
            m.note_exchange("b", "a", 600.0, t0 + 1.0); // reciprocal flag
            m.note_duplicate("ex-1", t0);
            m.note_self_service("a", 500.0, t0);
            // Self-service is counted, not flagged: only reciprocal +
            // duplicate flags are written.
            assert_eq!(m.flags().len(), 2);
            assert_eq!(m.summary().pairs_tracked, 1);
        }
        let m = AbuseMonitor::open(&path).unwrap();
        let s = m.summary();
        // Counters + flags survive.
        assert_eq!(s.duplicate_count, 1);
        assert_eq!(s.self_service_count, 1);
        assert_eq!(s.open_flags, 2);
        // Owner stats (incl. first_seen) survive.
        let json = m.summary_json();
        assert!((json["owners"]["a"]["first_seen"].as_f64().unwrap() - t0).abs() < 1e-6);
        assert!((json["owners"]["a"]["total_supplied"].as_f64().unwrap() - 1200.0).abs() < 1e-6);
        // Pair flows do NOT survive — documented: recomputed from live
        // traffic after restart.
        assert_eq!(s.pairs_tracked, 0);
        assert_eq!(json["pairs"].as_object().unwrap().len(), 0);
        // The flagged pair stays flagged: re-feeding reciprocal traffic
        // above both thresholds raises no second flag.
        m.note_exchange("a", "b", 1_200.0, t0 + 2.0);
        m.note_exchange("b", "a", 1_200.0, t0 + 2.0);
        assert_eq!(m.flags().len(), 2);
        let _ = fs::remove_file(&path);
    }

    #[test]
    fn open_drops_legacy_self_service_flags() {
        // abuse.json written by a pre-fix build: per-event self_service
        // flags must be dropped on load; the counter survives; real signals
        // are untouched.
        let path = temp_path("legacy");
        let t = now();
        let data = serde_json::json!({
            "owners": {},
            "flagged_pairs": [],
            "flagged_owners": [],
            "duplicate_count": 0,
            "self_service_count": 42,
            "flags": [
                {"ts": t, "kind": "self_service", "subject": "doug",
                 "detail": "provider == requester; 10.00 credits skipped"},
                {"ts": t, "kind": "replay_attempt", "subject": "ex-1",
                 "detail": "duplicate exchange id rejected (replayed completion record)"}
            ]
        });
        std::fs::write(&path, data.to_string()).unwrap();
        let m = AbuseMonitor::open(&path).unwrap();
        assert_eq!(m.summary().self_service_count, 42, "counter survives");
        let flags = m.flags();
        assert_eq!(flags.len(), 1, "legacy self_service flag dropped on load");
        assert_eq!(flags[0].kind, "replay_attempt");
        assert_eq!(flags[0].subject, "ex-1");
        let _ = fs::remove_file(&path);
    }
}