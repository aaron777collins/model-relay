//! Contribution exchange ledger: records every ACTUAL member-to-member
//! exchange and computes each owner's PERMANENT earned-credit balance
//! (Doug's contribution-system spec, Dec 18 2026; correction Dec 19 2026:
//! actual earnings never expire).
//!
//! When one member's node performs verified work for another, the provider's
//! balance increases by the work's credit value and the requester's balance
//! decreases by the same amount — whether the network is busy or idle.
//!
//! # Model
//!
//! ```text
//! balance(owner) = supplied_total(owner) - consumed_total(owner)
//! ```
//!
//! - Earned credits NEVER expire. Balances come from per-owner running
//!   totals (updated on every recorded exchange, persisted, and immune to
//!   audit-entry pruning), so spending does not disappear with age either.
//!   The old rolling-window rule is gone: time no longer affects
//!   earned-credit balances (RELAY_EXCHANGE_WINDOW_SECS is deprecated and
//!   no longer read).
//! - Balances may be NEGATIVE (consumed more than supplied so far).
//!   Negative is not a debt: it just means there is no earned balance to
//!   spend for extra priority, and recording continues.
//! - Permanent transaction history is kept for auditing (capped at
//!   EXCHANGE_MAX_ENTRIES, pruned oldest-first). Pruning bounds the audit
//!   log only — it NEVER affects balances, because totals are maintained
//!   independently of entries. `recent` is the audit view.
//! - Contribution-ledger spendable credits are folded into the same credit
//!   path via `reserve_with_credit` (extra credit line on the hold), so all
//!   earned credits are spendable through one reservation mechanism.
//!
//! Each completed exchange is stored as TWO entries sharing one
//! `exchange_id` (the relay lease id): a provider-side entry and a
//! requester-side entry, with equal credit values. Every recorded exchange
//! updates each side's totals exactly once (the entry pair dedupes by
//! `exchange_id`), so one exchange counts exactly once per side.
//!
//! # Reservations
//!
//! Credit reservations prevent double-spend: before credit-based work starts,
//! an estimated credit amount is held against the member's spendable balance
//! (`balance - outstanding reservations`) so concurrent requests cannot spend
//! the same balance. Settling a reservation (`settle`) never deducts again —
//! the exchange entry recorded via `record_exchange` IS the deduction.
//! Reservations for jobs that never completed are released (`release`), and
//! anything older than RESERVATION_TTL_SECS is pruned on `open()` and on
//! every `reserve()` (crash safety; relay jobs are capped at 300s).
//!
//! # Persistence
//!
//! Mutations change memory only and mark the store dirty. The shared
//! saver ([`crate::persist::spawn_saver`]) writes the whole ledger as compact
//! JSON every few seconds, off the async runtime, and dropping the store
//! writes anything still pending. The file holds up to EXCHANGE_MAX_ENTRIES
//! entries (tens of MB), so rewriting it on every request stalled the
//! scheduler and the worker socket loops. A hard crash can lose the last few
//! seconds of records.

use std::collections::{HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::persist::{self, Flush, IfUnreadable, JsonFile};

/// Audit-history cap: entries beyond this are pruned oldest-first. The cap
/// bounds storage only — balances come from per-owner totals that survive
/// pruning, so earned credits never expire.
pub const EXCHANGE_MAX_ENTRIES: usize = 250_000;
/// Reservations older than this many seconds are considered abandoned and
/// pruned on `open()` and on every `reserve()`. Relay jobs are capped at
/// 300s, so 900s leaves generous slack for crash recovery.
pub const RESERVATION_TTL_SECS: f64 = 900.0;

/// One recorded exchange side. Every completed exchange is stored as TWO
/// entries sharing the same `exchange_id` and `credits`: one counted on the
/// provider's supply side, one on the requester's consumption side.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExchangeEntry {
    /// Epoch seconds when the exchange happened.
    pub ts: f64,
    /// Owner whose node did the work.
    pub provider: String,
    /// Owner who consumed the work.
    pub requester: String,
    /// Credit value of the work (always positive).
    pub credits: f64,
    /// Dedupe key (the relay lease id).
    pub exchange_id: String,
}

/// Per-owner cumulative totals: the PERMANENT source of truth for earned
/// balances. Updated on every recorded exchange, persisted, and immune to
/// audit-entry pruning — earned credits survive the passage of time.
/// Balance = supplied_total - consumed_total.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct OwnerTotals {
    /// Credit value supplied as provider, all time.
    pub supplied_total: f64,
    /// Credit value consumed as requester, all time.
    pub consumed_total: f64,
}

/// A pre-work hold on a member's spendable balance (double-spend guard).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Reservation {
    /// Unique reservation id.
    pub id: String,
    /// Member whose balance the reservation holds against.
    pub owner: String,
    /// Estimated credit amount held.
    pub credits: f64,
    /// Epoch seconds when the reservation was placed.
    pub ts: f64,
}

/// Outcome of [`ExchangeStore::record_exchange`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RecordOutcome {
    /// Both-side entries were stored.
    Recorded,
    /// `exchange_id` was already seen: nothing recorded (replay protection).
    /// Also returned for invalid credit values (nothing stored; see
    /// [`ExchangeStats::invalid_count`]).
    Duplicate,
    /// provider == requester: no entries, no net reward, counter bumped.
    SelfService,
}

/// Counters for observability. `invalid_count` tracks record attempts whose
/// credit value was ignored (non-positive or non-finite).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ExchangeStats {
    /// Stored exchange entries (both sides of every exchange).
    pub entries: usize,
    /// Outstanding reservations.
    pub reservations: usize,
    /// Self-service (provider == requester) record attempts.
    pub self_service_count: u64,
    /// Duplicate `exchange_id` record attempts.
    pub duplicate_count: u64,
    /// Record attempts with invalid (<= 0 or non-finite) credit values.
    pub invalid_count: u64,
}

#[derive(Clone, Default, Serialize, Deserialize)]
struct ExchangeData {
    /// Oldest first by `ts`, so pruning pops from the front.
    #[serde(default)]
    entries: VecDeque<ExchangeEntry>,
    /// Permanent per-owner totals (balance source of truth). `#[serde(default)]`
    /// so legacy files without totals load; open() rebuilds them from the
    /// surviving entries when missing.
    #[serde(default)]
    totals: HashMap<String, OwnerTotals>,
    /// Keyed by reservation id (atomic release/settle by id).
    #[serde(default)]
    reservations: HashMap<String, Reservation>,
    #[serde(default)]
    self_service_count: u64,
    #[serde(default)]
    duplicate_count: u64,
    #[serde(default)]
    invalid_count: u64,
}

#[derive(Default)]
struct Inner {
    data: ExchangeData,
    /// Recent exchange ids for dedupe. Not persisted; reseeded from entries
    /// on open. Bounded: when it exceeds EXCHANGE_MAX_ENTRIES it is cleared
    /// and reseeded from the ids of surviving entries. Exchange ids are lease
    /// UUIDs, so an id falling out of the reseed window and being reused is
    /// not a practical concern; the reseed keeps the set from growing past
    /// the audit-history bound without needing per-id eviction.
    seen_ids: HashSet<String>,
}

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or_default()
}

pub struct ExchangeStore {
    max_entries: usize,
    inner: Mutex<Inner>,
    file: JsonFile,
}

impl ExchangeStore {
    /// Open (or create) the ledger at `path`. Earned-credit balances are
    /// PERMANENT: per-owner running totals, no rolling window. Reservations
    /// older than RESERVATION_TTL_SECS and entries over the audit cap are
    /// pruned; pruning never affects balances.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, std::io::Error> {
        Self::open_with_config(path, EXCHANGE_MAX_ENTRIES)
    }

    /// Explicit configuration (test hook): no env lookup.
    pub fn open_with_config(
        path: impl AsRef<Path>,
        max_entries: usize,
    ) -> Result<Self, std::io::Error> {
        let path = path.as_ref().to_path_buf();
        let store = Self {
            max_entries,
            inner: Mutex::new(Inner::default()),
            file: JsonFile::new(&path),
        };
        if let Some(mut data) = persist::load_json::<ExchangeData>(&path, IfUnreadable::Fail)? {
            let mut pruned = false;
            // Crash safety: drop reservations whose job can no longer be live.
            let cutoff = now() - RESERVATION_TTL_SECS;
            let before = data.reservations.len();
            data.reservations.retain(|_, r| r.ts >= cutoff);
            if data.reservations.len() != before {
                pruned = true;
            }
            // Audit-history cap: drop oldest entries beyond the cap. This
            // bounds the audit log only; balances come from totals and are
            // unaffected (earned credits survive the passage of time).
            // Files from older versions may hold entries out of order.
            let entries = data.entries.make_contiguous();
            if !entries.is_sorted_by(|a, b| a.ts <= b.ts) {
                entries.sort_by(|a, b| a.ts.total_cmp(&b.ts));
                pruned = true;
            }
            if data.entries.len() > max_entries {
                Self::prune_entries(&mut data.entries, max_entries);
                pruned = true;
            }
            // Migration: pre-totals files carry entries but no totals.
            // Rebuild totals from the surviving entries (each exchange
            // counted once per side, deduped by exchange id). Files written
            // by this version always persist totals, so later pruning of the
            // audit log can never erase earned balances.
            if data.totals.is_empty() && !data.entries.is_empty() {
                data.totals = Self::totals_from_entries(&data.entries);
                pruned = true;
            }
            // The dedupe index is rebuilt from surviving entries (not persisted).
            let seen_ids = data
                .entries
                .iter()
                .map(|e| e.exchange_id.clone())
                .collect();
            *store.lock() = Inner { data, seen_ids };
            if pruned {
                store.file.mark_dirty();
                let _ = store.flush();
            }
        }
        Ok(store)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Write the ledger to disk if anything changed since the last flush.
    /// Atomic (temporary file + rename). The store lock is held only long
    /// enough to copy the data, so callers are not blocked by the write.
    /// On failure the store stays dirty and the next flush tries again.
    pub fn flush(&self) -> Result<(), std::io::Error> {
        self.file.flush(|| self.lock().data.clone())
    }

    /// Completed file writes since open.
    pub fn disk_writes(&self) -> u64 {
        self.file.writes()
    }

    /// Drop the oldest entries until `len <= max_entries`. Entries are kept
    /// oldest first, so this pops from the front and costs nothing per
    /// surviving entry. It used to sort and shift all of them on every
    /// record once the cap was reached (ST-03).
    fn prune_entries(entries: &mut VecDeque<ExchangeEntry>, max_entries: usize) {
        while entries.len() > max_entries {
            entries.pop_front();
        }
    }

    /// Insert keeping entries oldest first. Records arrive in time order,
    /// so this is a push at the back; a backdated `ts` (or a clock that
    /// stepped back) goes after every entry that is not newer.
    fn insert_entry(entries: &mut VecDeque<ExchangeEntry>, entry: ExchangeEntry) {
        let at = entries.partition_point(|e| e.ts <= entry.ts);
        entries.insert(at, entry);
    }

    /// Rebuild per-owner totals from audit entries (legacy-file migration).
    fn totals_from_entries(entries: &VecDeque<ExchangeEntry>) -> HashMap<String, OwnerTotals> {
        let mut totals: HashMap<String, OwnerTotals> = HashMap::new();
        let mut supplied_seen: HashSet<&str> = HashSet::new();
        let mut consumed_seen: HashSet<&str> = HashSet::new();
        for e in entries {
            if supplied_seen.insert(e.exchange_id.as_str()) {
                totals.entry(e.provider.clone()).or_default().supplied_total += e.credits;
            }
            if consumed_seen.insert(e.exchange_id.as_str()) {
                totals.entry(e.requester.clone()).or_default().consumed_total += e.credits;
            }
        }
        totals
    }

    /// Net balance for `owner`: supplied_total - consumed_total. Earned
    /// credits never expire, so the balance is permanent. May be negative
    /// (see module docs); never treated as a debt.
    pub fn balance(&self, owner: &str) -> f64 {
        let inner = self.lock();
        match inner.data.totals.get(owner) {
            Some(t) => t.supplied_total - t.consumed_total,
            None => 0.0,
        }
    }

    /// Balance as of an explicit `now`. Earned credits never expire, so the
    /// value does not depend on `now`; the parameter is kept for call-site
    /// and test compatibility (historical reconstruction lives in `recent`).
    pub fn balance_at(&self, owner: &str, _now: f64) -> f64 {
        self.balance(owner)
    }

    /// All-time credit value this owner's nodes supplied as provider.
    pub fn supplied_total(&self, owner: &str) -> f64 {
        let inner = self.lock();
        inner.data.totals.get(owner).map(|t| t.supplied_total).unwrap_or(0.0)
    }

    /// All-time credit value this owner consumed as requester.
    pub fn consumed_total(&self, owner: &str) -> f64 {
        let inner = self.lock();
        inner.data.totals.get(owner).map(|t| t.consumed_total).unwrap_or(0.0)
    }

    /// Record one completed exchange: the provider's balance goes up by
    /// `credits`, the requester's goes down by the same amount. Creates BOTH
    /// a provider-side and a requester-side entry (same `exchange_id`).
    /// `provider == requester` is self-service: no entries, no net reward.
    /// A repeated `exchange_id` is a no-op (replay protection). Invalid
    /// credit values (<= 0 or non-finite) are ignored entirely and counted
    /// in ExchangeStats::invalid_count.
    pub fn record_exchange(
        &self,
        provider: &str,
        requester: &str,
        credits: f64,
        exchange_id: &str,
    ) -> RecordOutcome {
        self.record_exchange_at(provider, requester, credits, exchange_id, now())
    }

    /// [`ExchangeStore::record_exchange`] with an explicit timestamp.
    pub fn record_exchange_at(
        &self,
        provider: &str,
        requester: &str,
        credits: f64,
        exchange_id: &str,
        ts: f64,
    ) -> RecordOutcome {
        if !credits.is_finite() || credits <= 0.0 {
            // Invalid credit: store nothing, count it, and report "nothing
            // recorded" (Duplicate) without touching duplicate_count.
            let mut inner = self.lock();
            inner.data.invalid_count += 1;
            self.file.mark_dirty();
            return RecordOutcome::Duplicate;
        }
        let mut inner = self.lock();
        if inner.seen_ids.contains(exchange_id) {
            inner.data.duplicate_count += 1;
            self.file.mark_dirty();
            return RecordOutcome::Duplicate;
        }
        if provider == requester {
            inner.data.self_service_count += 1;
            self.file.mark_dirty();
            return RecordOutcome::SelfService;
        }
        // One exchange -> two entries (provider side + requester side),
        // same exchange_id, same credits.
        let entry = ExchangeEntry {
            ts,
            provider: provider.to_string(),
            requester: requester.to_string(),
            credits,
            exchange_id: exchange_id.to_string(),
        };
        Self::insert_entry(&mut inner.data.entries, entry.clone());
        Self::insert_entry(&mut inner.data.entries, entry);
        // Running totals are the permanent balance source: updated once per
        // Recorded exchange, independent of the audit-entry pruning below.
        inner.data.totals.entry(provider.to_string()).or_default().supplied_total += credits;
        inner.data.totals.entry(requester.to_string()).or_default().consumed_total += credits;
        Self::prune_entries(&mut inner.data.entries, self.max_entries);
        inner.seen_ids.insert(exchange_id.to_string());
        // Bound the dedupe set: ids are bounded by entries (two per id), so
        // clear-and-reseed from surviving entries caps growth.
        if inner.seen_ids.len() > self.max_entries {
            // Collect first: borrowing inner.data.entries inside the
            // seen_ids.extend(..) call conflicts with the DerefMut borrow
            // the receiver needs (E0502 through the MutexGuard).
            let ids: Vec<String> = inner
                .data
                .entries
                .iter()
                .map(|e| e.exchange_id.clone())
                .collect();
            inner.seen_ids.clear();
            inner.seen_ids.extend(ids);
        }
        self.file.mark_dirty();
        RecordOutcome::Recorded
    }

    /// Reserve `credits` against spendable balance (balance - outstanding
    /// reservations). Prunes reservations older than RESERVATION_TTL_SECS
    /// first. `Err("insufficient_balance")` when the hold would push
    /// spendable negative; `Err("invalid_credits")` on non-positive or
    /// non-finite input (garbage in, never a hold).
    pub fn reserve(&self, owner: &str, credits: f64) -> Result<Reservation, &'static str> {
        self.reserve_with_credit(owner, credits, 0.0)
    }

    /// Same as [`Self::reserve`] with an extra spendable credit line: the
    /// hold may draw on `balance + extra_spendable` (e.g. the contribution
    /// ledger's spendable credits, folded into the unified earned-credits
    /// number). Negative/non-finite extra is ignored.
    pub fn reserve_with_credit(&self, owner: &str, credits: f64, extra_spendable: f64) -> Result<Reservation, &'static str> {
        if !credits.is_finite() || credits <= 0.0 {
            return Err("invalid_credits");
        }
        let extra = if extra_spendable.is_finite() && extra_spendable > 0.0 { extra_spendable } else { 0.0 };
        let mut inner = self.lock();
        let now = now();
        // Crash safety: stale holds (job dead, never released) free balance.
        inner
            .data
            .reservations
            .retain(|_, r| r.ts >= now - RESERVATION_TTL_SECS);
        let balance = match inner.data.totals.get(owner) {
            Some(t) => t.supplied_total - t.consumed_total,
            None => 0.0,
        };
        let outstanding: f64 = inner
            .data
            .reservations
            .values()
            .filter(|r| r.owner == owner)
            .map(|r| r.credits)
            .sum();
        // Epsilon: float sums of clean credit values can drift by ~1e-13.
        if credits > balance + extra - outstanding + 1e-9 {
            return Err("insufficient_balance");
        }
        let reservation = Reservation {
            id: Uuid::new_v4().to_string(),
            owner: owner.to_string(),
            credits,
            ts: now,
        };
        inner
            .data
            .reservations
            .insert(reservation.id.clone(), reservation.clone());
        self.file.mark_dirty();
        Ok(reservation)
    }

    /// Cancel a hold (job failed or never ran). Unknown ids are a no-op.
    pub fn release(&self, reservation_id: &str) {
        self.remove_reservation(reservation_id);
    }

    /// Release a hold after actual usage was recorded via
    /// [`ExchangeStore::record_exchange`]. Deducts NOTHING here — the
    /// exchange entry is the deduction; settling only frees the reservation.
    pub fn settle(&self, reservation_id: &str) {
        self.remove_reservation(reservation_id);
    }

    fn remove_reservation(&self, reservation_id: &str) {
        let mut inner = self.lock();
        if inner.data.reservations.remove(reservation_id).is_some() {
            self.file.mark_dirty();
        }
    }

    /// Credits currently held against `owner` (stale holds excluded).
    pub fn outstanding_reserved(&self, owner: &str) -> f64 {
        let now = now();
        let inner = self.lock();
        inner
            .data
            .reservations
            .values()
            .filter(|r| r.owner == owner && r.ts >= now - RESERVATION_TTL_SECS)
            .map(|r| r.credits)
            .sum::<f64>()
            // An empty f64 sum is -0.0; + 0.0 makes it a plain 0 for the
            // dashboard, which would otherwise print "-0" (UI-09).
            + 0.0
    }

    /// Balance - outstanding reservations. May be negative.
    pub fn spendable(&self, owner: &str) -> f64 {
        let now = now();
        let inner = self.lock();
        let balance = match inner.data.totals.get(owner) {
            Some(t) => t.supplied_total - t.consumed_total,
            None => 0.0,
        };
        let outstanding: f64 = inner
            .data
            .reservations
            .values()
            .filter(|r| r.owner == owner && r.ts >= now - RESERVATION_TTL_SECS)
            .map(|r| r.credits)
            .sum();
        balance - outstanding
    }

    /// Owners with spendable balance > 0 (credit-allocation participants).
    pub fn participants(&self) -> Vec<String> {
        let now = now();
        let reservation_cutoff = now - RESERVATION_TTL_SECS;
        let inner = self.lock();
        let mut candidates: HashSet<String> = HashSet::new();
        // Totals are the source of truth: any owner with a nonzero balance
        // participates even if their audit entries were pruned.
        for owner in inner.data.totals.keys() {
            candidates.insert(owner.clone());
        }
        for e in &inner.data.entries {
            candidates.insert(e.provider.clone());
            candidates.insert(e.requester.clone());
        }
        for r in inner.data.reservations.values() {
            candidates.insert(r.owner.clone());
        }
        let mut out: Vec<String> = candidates.into_iter().collect();
        out.sort();
        out.retain(|owner| {
            let balance = match inner.data.totals.get(owner) {
                Some(t) => t.supplied_total - t.consumed_total,
                None => 0.0,
            };
            let outstanding: f64 = inner
                .data
                .reservations
                .values()
                .filter(|r| r.owner == *owner && r.ts >= reservation_cutoff)
                .map(|r| r.credits)
                .sum();
            balance - outstanding > 0.0
        });
        out
    }

    /// Recent entries for `owner` (either side), newest-first, capped at
    /// `limit`. Audit view only: pruning entries here never affects
    /// balances (those come from the permanent totals).
    pub fn recent(&self, owner: &str, limit: usize) -> Vec<ExchangeEntry> {
        let inner = self.lock();
        inner
            .data
            .entries
            .iter()
            .rev()
            .filter(|e| e.provider == owner || e.requester == owner)
            .take(limit)
            .cloned()
            .collect()
    }

    pub fn stats(&self) -> ExchangeStats {
        let inner = self.lock();
        ExchangeStats {
            entries: inner.data.entries.len(),
            reservations: inner.data.reservations.len(),
            self_service_count: inner.data.self_service_count,
            duplicate_count: inner.data.duplicate_count,
            invalid_count: inner.data.invalid_count,
        }
    }
}

impl Flush for ExchangeStore {
    fn flush(&self) -> std::io::Result<()> {
        ExchangeStore::flush(self)
    }
}

impl Drop for ExchangeStore {
    /// Write what the saver has not written yet.
    fn drop(&mut self) {
        if let Err(e) = self.flush() {
            tracing::warn!("exchange ledger flush on drop failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};

    /// Serializes tests that mutate process-wide env vars (cargo runs tests
    /// in parallel threads; same pattern as ledger.rs).
    fn env_lock() -> std::sync::MutexGuard<'static, ()> {
        static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
        LOCK.get_or_init(|| Mutex::new(()))
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    static SEQ: AtomicU64 = AtomicU64::new(0);

    fn temp_path(name: &str) -> std::path::PathBuf {
        let n = SEQ.fetch_add(1, Ordering::SeqCst);
        std::env::temp_dir().join(format!(
            "exchange-test-{name}-{}-{n}.json",
            std::process::id()
        ))
    }

    fn open_tmp(name: &str) -> ExchangeStore {
        ExchangeStore::open(temp_path(name)).unwrap()
    }

    /// An empty f64 sum in Rust is -0.0, which the dashboard used to print
    /// as "-0" (UI-09). Nothing reserved must be a plain 0.
    #[test]
    fn nothing_reserved_is_positive_zero() {
        let store = open_tmp("no-reservations");
        let reserved = store.outstanding_reserved("alice");
        assert_eq!(reserved, 0.0);
        assert!(!reserved.is_sign_negative(), "reserved={reserved:?}");
        assert_eq!(serde_json::json!(reserved).to_string(), "0.0");
    }

    #[test]
    fn matched_entries_both_sides() {
        let store = open_tmp("pairs");
        assert_eq!(
            store.record_exchange("alice", "bob", 25.0, "x1"),
            RecordOutcome::Recorded
        );
        // One entry per side, sharing the exchange id, equal credits.
        for owner in ["alice", "bob"] {
            let entries = store.recent(owner, 100);
            assert_eq!(entries.len(), 2, "owner={owner}");
            assert!(entries.iter().all(|e| e.exchange_id == "x1"));
            assert!(entries.iter().all(|e| e.credits == 25.0));
            assert!(entries
                .iter()
                .all(|e| e.provider == "alice" && e.requester == "bob"));
        }
        assert_eq!(store.stats().entries, 2);
        // Unrelated owners see nothing.
        assert!(store.recent("carol", 100).is_empty());
    }

    #[test]
    fn provider_and_requester_deltas_opposite_equal() {
        let store = open_tmp("deltas");
        assert_eq!(store.balance("alice"), 0.0);
        assert_eq!(store.balance("bob"), 0.0);
        // alice supplies 1000 credit-units to bob.
        store.record_exchange("alice", "bob", 1000.0, "d1");
        assert!((store.balance("alice") - 1000.0).abs() < 1e-9);
        assert!((store.balance("bob") + 1000.0).abs() < 1e-9);
        assert!((store.supplied_total("alice") - 1000.0).abs() < 1e-9);
        assert!((store.consumed_total("bob") - 1000.0).abs() < 1e-9);
    }

    #[test]
    fn self_service_no_net_reward() {
        let store = open_tmp("self-service");
        assert_eq!(
            store.record_exchange("alice", "alice", 500.0, "s1"),
            RecordOutcome::SelfService
        );
        assert_eq!(store.stats().entries, 0);
        assert_eq!(store.stats().self_service_count, 1);
        assert_eq!(store.balance("alice"), 0.0);
    }

    #[test]
    fn duplicate_exchange_id_is_idempotent() {
        let path = temp_path("dup");
        let store = ExchangeStore::open(&path).unwrap();
        assert_eq!(
            store.record_exchange("alice", "bob", 100.0, "d1"),
            RecordOutcome::Recorded
        );
        assert_eq!(
            store.record_exchange("alice", "bob", 100.0, "d1"),
            RecordOutcome::Duplicate
        );
        let stats = store.stats();
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.duplicate_count, 1);
        assert!((store.balance("alice") - 100.0).abs() < 1e-9);
        assert!((store.balance("bob") + 100.0).abs() < 1e-9);
        drop(store);
        // Replay after restart is still refused (dedupe reseeds from entries).
        let store = ExchangeStore::open(&path).unwrap();
        assert_eq!(
            store.record_exchange("alice", "bob", 100.0, "d1"),
            RecordOutcome::Duplicate
        );
        assert_eq!(store.stats().entries, 2);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn earned_credits_survive_passage_of_time() {
        // Acceptance test for the permanent-ledger correction: an exchange
        // recorded at t0 still counts 9 days later — earned credits never
        // expire, and spending does not disappear with age either.
        let path = temp_path("permanent");
        let store = ExchangeStore::open(&path).unwrap();
        let t0 = now() - 8.0 * 86400.0;
        store.record_exchange_at("alice", "bob", 100.0, "old-1", t0);
        let later = t0 + 9.0 * 86400.0;
        assert_eq!(store.balance_at("alice", later), 100.0);
        assert_eq!(store.balance_at("bob", later), -100.0);
        // Current balances agree: permanent, not windowed.
        assert_eq!(store.balance("alice"), 100.0);
        assert_eq!(store.balance("bob"), -100.0);
        // All-time totals are unaffected by elapsed time.
        assert_eq!(store.supplied_total("alice"), 100.0);
        assert_eq!(store.consumed_total("bob"), 100.0);
        // Audit history is retained.
        let recent = store.recent("alice", 10);
        assert_eq!(recent.len(), 2);
        assert!(recent.iter().all(|e| e.exchange_id == "old-1"));
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn negative_balance_allowed_and_not_floored() {
        let store = open_tmp("neg");
        // alice consumes 1000 before supplying anything.
        store.record_exchange("bob", "alice", 1000.0, "n1");
        assert!((store.balance("alice") + 1000.0).abs() < 1e-9);
        assert!((store.spendable("alice") + 1000.0).abs() < 1e-9);
        assert!(!store.participants().contains(&"alice".to_string()));
        assert_eq!(
            store.reserve("alice", 1.0).unwrap_err(),
            "insufficient_balance"
        );
    }

    #[test]
    fn reserve_blocks_double_spend() {
        let store = open_tmp("reserve");
        // Fund alice with 150 spendable credits (alice supplies -> provider +).
        store.record_exchange("alice", "bob", 150.0, "fund-1");
        let r1 = store.reserve("alice", 100.0).expect("first reserve fits");
        assert_eq!(store.spendable("alice"), 50.0);
        assert_eq!(
            store.reserve("alice", 100.0).unwrap_err(),
            "insufficient_balance"
        );
        assert_eq!(store.outstanding_reserved("alice"), 100.0);
        store.settle(&r1.id);
        assert_eq!(store.outstanding_reserved("alice"), 0.0);
        assert!(store.reserve("alice", 100.0).is_ok());
        assert_eq!(store.outstanding_reserved("alice"), 100.0);
    }

    #[test]
    fn settle_does_not_deduct_again() {
        let store = open_tmp("settle");
        // alice supplies 100, then consumes 200 as requester: net -100.
        store.record_exchange("alice", "bob", 100.0, "supply-1");
        let r = store.reserve("alice", 100.0).expect("reserve against balance");
        store.record_exchange("carol", "alice", 200.0, "consume-1");
        assert!((store.balance("alice") + 100.0).abs() < 1e-9);
        store.settle(&r.id);
        // Settlement must NOT deduct again: still -100, not -200.
        assert!((store.balance("alice") + 100.0).abs() < 1e-9);
        assert_eq!(store.outstanding_reserved("alice"), 0.0);
    }

    #[test]
    fn release_refunds_reservation() {
        let store = open_tmp("release");
        store.record_exchange("alice", "seed", 100.0, "fund-1");
        let r = store.reserve("alice", 100.0).expect("reserve fits");
        assert_eq!(store.spendable("alice"), 0.0);
        store.release(&r.id);
        assert_eq!(store.spendable("alice"), 100.0);
        assert_eq!(store.outstanding_reserved("alice"), 0.0);
        // Releasing an unknown id is a no-op.
        store.release("no-such-reservation");
    }

    #[test]
    fn stale_reservations_pruned_on_open() {
        let path = temp_path("stale");
        let stale_ts = now() - 3600.0; // older than RESERVATION_TTL_SECS (900)
        let fresh_ts = now();
        // Build the file with serde_json (hand-escaped format strings are
        // brace-hell and were the source of a past compile error here).
        let value = serde_json::json!({
            "entries": [],
            "reservations": {
                "r-stale": {"id": "r-stale", "owner": "alice", "credits": 50.0, "ts": stale_ts},
                "r-fresh": {"id": "r-fresh", "owner": "bob", "credits": 25.0, "ts": fresh_ts},
            }
        });
        std::fs::write(&path, serde_json::to_string(&value).unwrap()).unwrap();
        let store = ExchangeStore::open(&path).unwrap();
        assert_eq!(store.outstanding_reserved("alice"), 0.0);
        assert_eq!(store.outstanding_reserved("bob"), 25.0);
        assert_eq!(store.stats().reservations, 1);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn a_corrupt_exchange_ledger_opens_from_its_backup() {
        let path = temp_path("backup");
        let store = ExchangeStore::open(&path).unwrap();
        assert_eq!(store.record_exchange("alice", "bob", 250.0, "b-1"), RecordOutcome::Recorded);
        store.flush().unwrap();
        assert_eq!(store.record_exchange("alice", "bob", 100.0, "b-2"), RecordOutcome::Recorded);
        store.flush().unwrap();
        let first = store.supplied_total("alice");
        drop(store);
        std::fs::write(&path, b"{\"entries\":[").unwrap();
        let store = ExchangeStore::open(&path).expect("the backup must be used");
        assert!(store.supplied_total("alice") > 0.0, "the backup holds the first exchange");
        assert!(store.supplied_total("alice") < first, "the second exchange came after the backup");
        for leftover in [path.clone(), crate::persist::backup_path(&path)] {
            let _ = std::fs::remove_file(leftover);
        }
    }

    #[test]
    fn persistence_roundtrip() {
        let path = temp_path("persist");
        {
            let store = ExchangeStore::open(&path).unwrap();
            assert_eq!(
                store.record_exchange("alice", "bob", 250.0, "rt-1"),
                RecordOutcome::Recorded
            );
            assert_eq!(
                store.record_exchange_at("alice", "bob", 75.0, "rt-2", now() - 60.0),
                RecordOutcome::Recorded
            );
            // Bump the counters so their persistence is exercised too.
            assert_eq!(
                store.record_exchange("carol", "carol", 10.0, "rt-ss"),
                RecordOutcome::SelfService
            );
            assert_eq!(
                store.record_exchange("alice", "bob", 250.0, "rt-1"),
                RecordOutcome::Duplicate
            );
            assert_eq!(
                store.record_exchange("alice", "bob", 0.0, "rt-bad"),
                RecordOutcome::Duplicate
            );
            let _ = store.reserve("alice", 100.0).expect("reserve");
            assert_eq!(store.outstanding_reserved("alice"), 100.0);
        }
        let store = ExchangeStore::open(&path).unwrap();
        let stats = store.stats();
        assert_eq!(stats.entries, 4);
        assert_eq!(stats.reservations, 1);
        assert_eq!(stats.self_service_count, 1);
        assert_eq!(stats.duplicate_count, 1);
        assert_eq!(stats.invalid_count, 1);
        assert!((store.balance("alice") - 325.0).abs() < 1e-9);
        assert!((store.balance("bob") + 325.0).abs() < 1e-9);
        assert_eq!(store.outstanding_reserved("alice"), 100.0);
        assert!((store.spendable("alice") - 225.0).abs() < 1e-9);
        // Dedup survives reopen (dedupe ids reseed from entries).
        assert_eq!(
            store.record_exchange("alice", "bob", 1.0, "rt-1"),
            RecordOutcome::Duplicate
        );
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn participants_positive_spendable_only() {
        let store = open_tmp("participants");
        store.record_exchange("alice", "seed", 100.0, "pa"); // alice +100
        store.record_exchange("seed", "bob", 100.0, "pb"); // bob -100
        store.record_exchange("seed", "carol", 50.0, "pc1"); // carol -50
        store.record_exchange("carol", "seed", 50.0, "pc2"); // carol +50 -> net 0
        store.record_exchange("dave", "seed", 100.0, "pd"); // dave +100 ...
        let r = store.reserve("dave", 100.0).expect("reserve"); // ...all reserved away
        store.record_exchange("eve", "seed", 200.0, "pe"); // eve +200
        assert_eq!(
            store.participants(),
            vec!["alice".to_string(), "eve".to_string()]
        );
        store.release(&r.id);
        assert_eq!(
            store.participants(),
            vec![
                "alice".to_string(),
                "dave".to_string(),
                "eve".to_string()
            ]
        );
    }

    #[test]
    fn entry_cap_prunes_oldest_but_balances_survive() {
        let path = temp_path("cap");
        let store = ExchangeStore::open_with_config(&path, 10).unwrap();
        let base = 1_000_000.0;
        for i in 0..15u32 {
            let ts = base + f64::from(i) * 10.0;
            store.record_exchange_at(
                &format!("p{i}"),
                &format!("r{i}"),
                1.0,
                &format!("ex{i}"),
                ts,
            );
        }
        // 15 exchanges * 2 entries = 30; the cap keeps the newest 10 (5 exchanges).
        assert_eq!(store.stats().entries, 10);
        // Oldest audit entries are fully pruned; newest survive.
        assert!(store.recent("p0", 100).is_empty());
        assert_eq!(store.recent("p14", 100).len(), 2);
        // Balances come from totals and SURVIVE pruning: earned credits
        // outlive the audit entries they came from.
        assert_eq!(store.supplied_total("p0"), 1.0);
        assert_eq!(store.consumed_total("r0"), 1.0);
        assert_eq!(store.balance("p0"), 1.0);
        assert_eq!(store.balance("r0"), -1.0);
        assert_eq!(store.balance("p14"), 1.0);
        assert_eq!(store.balance("r10"), -1.0);
        // Time-independence: balance_at agrees regardless of `as_of`.
        let as_of = 1_000_150.0;
        assert_eq!(store.balance_at("p0", as_of), 1.0);
        assert_eq!(store.balance_at("r10", as_of), -1.0);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn invalid_credit_values_ignored() {
        let store = open_tmp("invalid");
        assert_eq!(
            store.record_exchange("alice", "bob", 0.0, "iv-1"),
            RecordOutcome::Duplicate
        );
        assert_eq!(
            store.record_exchange("alice", "bob", -5.0, "iv-2"),
            RecordOutcome::Duplicate
        );
        assert_eq!(
            store.record_exchange("alice", "bob", f64::NAN, "iv-3"),
            RecordOutcome::Duplicate
        );
        let stats = store.stats();
        assert_eq!(stats.entries, 0);
        assert_eq!(stats.invalid_count, 3);
        assert_eq!(stats.duplicate_count, 0);
        assert_eq!(store.balance("alice"), 0.0);
        assert_eq!(store.balance("bob"), 0.0);
    }

    #[test]
    fn exchange_window_env_is_ignored() {
        // RELAY_EXCHANGE_WINDOW_SECS no longer drives balances (the
        // permanent-ledger correction removed the rolling window). Even a
        // tiny value must not expire anything.
        // SAFETY: serialized by env_lock() against other tests mutating
        // process env vars (cargo test runs tests in parallel).
        let _guard = env_lock();
        let path = temp_path("window-env");
        unsafe { std::env::set_var("RELAY_EXCHANGE_WINDOW_SECS", "0.001") };
        let store = ExchangeStore::open(&path).unwrap();
        let t0 = now();
        store.record_exchange_at("alice", "bob", 50.0, "w1", t0 - 3600.0);
        assert_eq!(store.balance("alice"), 50.0);
        assert_eq!(store.balance("bob"), -50.0);
        unsafe { std::env::remove_var("RELAY_EXCHANGE_WINDOW_SECS") };
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn mutations_stay_in_memory_until_flush() {
        // Every mutation used to rewrite the whole file under the store
        // lock. They now only mark the store dirty; the saver (or drop)
        // writes it later.
        let path = temp_path("deferred");
        let _ = std::fs::remove_file(&path);
        {
            let store = ExchangeStore::open(&path).unwrap();
            store.record_exchange("alice", "bob", 40.0, "df-1");
            store.record_exchange("carol", "carol", 5.0, "df-ss");
            store.record_exchange("alice", "bob", 40.0, "df-1");
            store.record_exchange("alice", "bob", -1.0, "df-bad");
            let held = store.reserve("alice", 10.0).expect("reserve");
            store.release(&held.id);
            let kept = store.reserve("alice", 15.0).expect("reserve");
            let settled = store.reserve("alice", 5.0).expect("reserve");
            store.settle(&settled.id);
            assert_eq!(kept.credits, 15.0);
            assert!(!path.exists(), "a mutation wrote the exchange file");
        }
        // Dropping the store flushes what was still pending.
        let store = ExchangeStore::open(&path).unwrap();
        let stats = store.stats();
        assert_eq!(stats.entries, 2);
        assert_eq!(stats.reservations, 1);
        assert_eq!(stats.self_service_count, 1);
        assert_eq!(stats.duplicate_count, 1);
        assert_eq!(stats.invalid_count, 1);
        assert_eq!(store.balance("alice"), 40.0);
        assert_eq!(store.outstanding_reserved("alice"), 15.0);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn mutations_stay_fast_on_a_large_ledger() {
        // With a big audit log, each mutation used to serialize and write
        // the whole file (about 100 ms per call at the 250k cap, in a
        // release build). Mutations must not scale with the ledger size.
        let path = temp_path("large");
        let entries: VecDeque<ExchangeEntry> = (0..100_000u32)
            .map(|i| ExchangeEntry {
                ts: 1_000_000.0 + f64::from(i),
                provider: format!("p{}", i % 50),
                requester: format!("r{}", i % 50),
                credits: 1.0,
                exchange_id: format!("large-{}", i / 2),
            })
            .collect();
        let data = ExchangeData {
            entries,
            totals: HashMap::from([(
                "alice".to_string(),
                OwnerTotals { supplied_total: 1_000.0, consumed_total: 0.0 },
            )]),
            ..ExchangeData::default()
        };
        std::fs::write(&path, serde_json::to_vec(&data).unwrap()).unwrap();
        let store = ExchangeStore::open(&path).unwrap();
        let started = std::time::Instant::now();
        for i in 0..50 {
            let held = store.reserve_with_credit("alice", 1.0, 0.0).expect("reserve");
            store.release(&held.id);
            store.record_exchange("alice", "alice", 1.0, &format!("self-{i}"));
            store.record_exchange("alice", "bob", 1.0, &format!("pair-{i}"));
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(1),
            "200 mutations took {elapsed:?} on a 100k-entry ledger"
        );
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn records_stay_fast_when_the_ledger_is_at_its_cap() {
        // Once the audit log reached its cap, every record sorted all the
        // entries and shifted the whole list to drop the oldest two, under
        // the store lock (ST-03). A record must not scale with the cap.
        let cap = 100_000;
        let path = temp_path("at-cap");
        let entries: VecDeque<ExchangeEntry> = (0..cap as u32)
            .map(|i| ExchangeEntry {
                ts: 1_000_000.0 + f64::from(i),
                provider: format!("p{}", i % 50),
                requester: format!("r{}", i % 50),
                credits: 1.0,
                exchange_id: format!("cap-{}", i / 2),
            })
            .collect();
        let data = ExchangeData { entries, ..ExchangeData::default() };
        std::fs::write(&path, serde_json::to_vec(&data).unwrap()).unwrap();
        let store = ExchangeStore::open_with_config(&path, cap).unwrap();
        let started = std::time::Instant::now();
        for i in 0..2_000 {
            store.record_exchange("alice", "bob", 1.0, &format!("new-{i}"));
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_millis(500),
            "2000 records took {elapsed:?} on a ledger at its {cap}-entry cap"
        );
        // The cap still holds, the oldest entries went first, and the
        // newest are kept.
        assert_eq!(store.stats().entries, cap);
        // 2000 records added 4000 entries, so the first 4000 went.
        let oldest = store.lock().data.entries.front().unwrap().exchange_id.clone();
        assert_eq!(oldest, "cap-2000");
        assert_eq!(store.recent("alice", 1)[0].exchange_id, "new-1999");
        assert_eq!(store.balance("alice"), 2_000.0);
        std::mem::forget(store); // skip the 100k-entry write on drop
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn entries_stay_oldest_first_when_timestamps_arrive_out_of_order() {
        // Pruning drops the oldest by timestamp, not by arrival, so a
        // backdated record (or a clock that stepped back) is pruned first.
        let store = ExchangeStore::open_with_config(temp_path("order"), 4).unwrap();
        store.record_exchange_at("a", "b", 1.0, "late", 300.0);
        store.record_exchange_at("a", "b", 1.0, "early", 100.0);
        store.record_exchange_at("a", "b", 1.0, "middle", 200.0);
        let ids: Vec<String> = store.recent("a", 10).into_iter().map(|e| e.exchange_id).collect();
        assert_eq!(ids, ["late", "late", "middle", "middle"]);
    }

    #[test]
    fn many_self_service_records_cost_one_write() {
        // Fleets that mostly serve their own requests used to rewrite the
        // whole file for every completed request just to bump a counter.
        let path = temp_path("self-writes");
        let store = ExchangeStore::open(&path).unwrap();
        for i in 0..1000 {
            store.record_exchange("alice", "alice", 1.0, &format!("ss-{i}"));
        }
        assert_eq!(store.disk_writes(), 0);
        store.flush().unwrap();
        assert_eq!(store.disk_writes(), 1);
        // Nothing changed since: no second write.
        store.flush().unwrap();
        assert_eq!(store.disk_writes(), 1);
        drop(store);
        let store = ExchangeStore::open(&path).unwrap();
        assert_eq!(store.stats().self_service_count, 1000);
        drop(store);
        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn failed_flush_keeps_the_store_dirty() {
        // A parent that is a regular file makes the write fail.
        let blocker = temp_path("blocker");
        std::fs::write(&blocker, b"not a directory").unwrap();
        let store = ExchangeStore::open(blocker.join("exchange.json")).unwrap();
        store.record_exchange("alice", "bob", 1.0, "ff-1");
        assert!(store.flush().is_err());
        assert!(store.flush().is_err(), "the retry found nothing to write");
        assert_eq!(store.disk_writes(), 0);
        std::mem::forget(store); // its drop would only log the same error
        let _ = std::fs::remove_file(&blocker);
    }

    #[tokio::test]
    async fn spawn_saver_writes_pending_changes() {
        let path = temp_path("saver");
        let store = std::sync::Arc::new(ExchangeStore::open(&path).unwrap());
        let saver = crate::persist::spawn_saver(
            "exchange ledger", store.clone(), std::time::Duration::from_millis(20));
        store.record_exchange("alice", "bob", 7.0, "sv-1");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while store.disk_writes() == 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        saver.abort();
        assert!(store.disk_writes() >= 1, "the saver never wrote the file");
        let reopened = ExchangeStore::open(&path).unwrap();
        assert_eq!(reopened.balance("alice"), 7.0);
        let _ = std::fs::remove_file(&path);
    }
}
