//! Token contribution ledger: per-owner credits earned by serving jobs,
//! weighted by machine speed against a rolling 30-day network-wide speed
//! average (SMA-style bar, per Doug's spec Dec 15 2026).
//!
//! Formula per completed chat job:
//!   s        = effective_speed(tokens, seconds)   (canonical job speed:
//!              completion tokens / FULL work time = prefill + cache +
//!              inference; Doug's Dec 19 one-measurement rule)
//!   s_eff    = clamp(s, MIN_CREDIT_TPS, 3 * bar)
//!   bar      = token-weighted mean of daily EFFECTIVE (clamped) network
//!              speeds over trailing min(days, 30) window
//!   credits  = completion_tokens * (s_eff / bar)
//!
//! The bar is built from the SAME clamped speeds credits are paid on (Doug,
//! Dec 19: effective speed in BOTH numerator and denominator — no mixed
//! raw-vs-clamped comparison). Each job contributes tokens / s_eff seconds
//! to its day bucket, scored against the bar BEFORE the job landed, so the
//! 3x-bar cap never references itself.
//!
//! A machine at exactly the bar earns 1 credit per completion token; twice
//! the bar earns 2x. Below the floor it still earns (at floor/bar at best).
//!
//! Multi-model normalization (Dec 20 2026, Doug's rule): the fleet now runs
//! more than one model, and an XL machine performing at par for its model
//! would otherwise earn fewer credits per token than an XS machine simply
//! because raw tok/s is lower. All accounting is therefore denominated in
//! baseline-model-equivalent units: every completed chat job's speed is
//! scaled by `normalization_ratio(model) = avg_speed(baseline) /
//! avg_speed(model)` (clamped [0.25, 4.0], MIN_MODEL_SAMPLES jobs required)
//! BEFORE it reaches record_job/credit_value, so the bar, credits, and
//! exchange valuation all live in baseline-equivalent space — an XL job at
//! par for its model earns exactly what an XS job at par earns. Per-model
//! daily buckets (tokens/seconds/jobs) are tracked in `model_days` over the
//! same trailing window; worker speed/timing observability samples stay on
//! RAW measured speeds — normalization is an accounting concept only.

use std::collections::HashMap;
use std::path::Path;
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::persist::{self, Flush, IfUnreadable, JsonFile};

/// Minimum accepted speed: jobs slower than this are credited at this floor.
pub const MIN_CREDIT_TPS: f64 = 10.0;
/// Speed cap as a multiple of the bar (3x bar earns 3x credits per token).
pub const SPEED_CAP_MULT: f64 = 3.0;
/// Solvency reserve: this fraction of each earning is locked (not spendable)
/// as a buffer so the network always holds more than it owes
/// (Doug's requirement, Dec 15 2026). Lowered 0.15 -> 0.10 (Doug, Dec 18
/// 2026). Applies to future earnings only; existing locked balances are not
/// recomputed. Tune via RELAY_RESERVE_RATIO.
pub const DEFAULT_RESERVE_RATIO: f64 = 0.10;
/// Rolling window length in days (SMA cap).
pub const WINDOW_DAYS: usize = 30;
/// Surplus freshness window: withdrawal rights expire this long after an
/// owner's last contribution (Doug, Dec 15: 3 days). Tune via env.
pub const SURPLUS_FRESHNESS_SECS_DEFAULT: f64 = 259200.0;
/// Demand cap: surplus allowance may reach this fraction of the owner's
/// 30-day average daily consumption ( Doug's dual-bound, spec v1).
pub const SURPLUS_DEMAND_PCT_DEFAULT: f64 = 0.25;
/// Supply cap: surplus allowance may reach this fraction of the owner's
/// 30-day contribution, spread per day (Doug's dual-bound, spec v1).
pub const SURPLUS_SUPPLY_PCT_DEFAULT: f64 = 0.50;
/// Utilization gate: surplus draws only while busy slots stay below this
/// fraction of connected capacity (and the queue is empty).
pub const SURPLUS_UTIL_THRESHOLD_DEFAULT: f64 = 0.50;
/// Per-owner token-rate cap on surplus draws (tok/s). Doug's build plan
/// default; tune via RELAY_MAX_SURPLUS_TPS.
pub const MAX_SURPLUS_TPS_DEFAULT: f64 = 50.0;
/// Per-owner daily surplus token cap. Doug's build plan default; tune via
/// RELAY_MAX_SURPLUS_DAILY.
pub const MAX_SURPLUS_DAILY_DEFAULT: f64 = 50_000.0;
/// Slice of the reserve funding the onboarding trial pool (spec v1): trial
/// slice of the 15% reserve accrues to a network trial fund, not to owners.
pub const RESERVE_TRIAL_SLICE_DEFAULT: f64 = 0.05;
/// One-time onboarding grant for new owners (spec v1). Tune via
/// RELAY_SURPLUS_TRIAL_CREDITS.
pub const SURPLUS_TRIAL_CREDITS_DEFAULT: f64 = 500.0;
/// Daily buckets kept on disk (window + margin).
const KEEP_DAYS: usize = 60;
/// Minimum jobs in the trailing window before a model's average speed is
/// trusted for normalization (one noisy sample must not set the ratio).
pub const MIN_MODEL_SAMPLES: u64 = 5;
/// Normalization ratio clamp bounds: a runaway ratio (tiny/huge measured
/// averages) can never pay more than 4x or less than 0.25x of raw.
pub const MAX_NORMALIZATION_RATIO: f64 = 4.0;
pub const MIN_NORMALIZATION_RATIO: f64 = 0.25;
/// Default baseline model id: all accounting is denominated in this model's
/// units. Configurable via RELAY_BASELINE_MODEL because model ids change.
pub const DEFAULT_BASELINE_MODEL: &str = "qwen4-35b-a3b-ud-iq4_xs";

fn entry_key_of(owner: &str) -> String {
    owner.to_string()
}

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or_default()
}

/// UTC calendar day as "YYYY-MM-DD" from an epoch seconds value.
fn day_key(epoch: f64) -> String {
    let days = (epoch / 86400.0).floor() as i64;
    // Civil-from-days algorithm (Howard Hinnant), avoids chrono dependency.
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02}")
}

/// The ONE canonical effective speed: completion tokens per second of FULL
/// query work time. `seconds` is the worker-measured backend job time —
/// prefill + cache + inference — so TTFT/prefill and cache time are already
/// inside it, not added to it (relay-side allocation/connect transit is NOT
/// in the worker clock and is measured separately).
///
/// Doug (Dec 19): this single computation is the source of truth for the
/// credit equation. The per-job s_eff, the bar aggregation, the worker-table
/// speed samples, the owner avg_speed display, and the exchange valuation
/// ALL draw from it, so both sides of `credits = tokens * (s_eff / bar)` —
/// numerator and denominator — are built from the same core elements:
/// apples-to-apples by construction. Unusable timings return 0.0 so callers
/// can guard on it before crediting.
pub fn effective_speed(tokens: u64, seconds: f64) -> f64 {
    if seconds.is_finite() && seconds > 0.0 {
        tokens as f64 / seconds
    } else {
        0.0
    }
}

#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct OwnerCredits {
    pub credits: f64,
    /// Locked solvency reserve (credits * reserve_ratio); not spendable.
    #[serde(default)]
    pub locked: f64,
    pub jobs: u64,
    pub completion_tokens: u64,
    /// Sum of (speed x tokens) for the owner's recent-speed display.
    pub speed_weighted: f64,
    pub last_job_at: f64,
    /// Last time this owner's machines generated tokens (contribution clock).
    /// Surplus withdrawal rights expire SURPLUS_FRESHNESS_SECS after this
    /// (Doug, Dec 15). Mirrors last_job_at for contributed jobs; kept
    /// separate so future spend paths can tell the two apart.
    #[serde(default)]
    pub last_contribution_at: f64,
}

/// Surplus eligibility verdict for one owner (request-path gate).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct SurplusVerdict {
    /// True when the owner contributed within the freshness window.
    pub fresh: bool,
    /// Dual-bound allowance in tokens (0.0 when not earned yet).
    pub allowance: f64,
}

/// Per-owner daily contribution bucket (tokens generated that day).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct OwnerDayBucket {
    /// Completion tokens this owner's machines served that day.
    pub tokens: u64,
    /// Generation seconds behind those tokens (speed context).
    pub seconds: f64,
}

/// Per-model daily bucket (multi-model normalization, Dec 20 2026): RAW
/// measured tokens/seconds/jobs for one model on one day. Feeds the trailing
/// window average speed used to normalize credit accounting into
/// baseline-model-equivalent units. `jobs` is a separate counter so the
/// MIN_MODEL_SAMPLES guard can be checked without inferring it from tokens.
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize)]
pub struct ModelDayBucket {
    /// Completion tokens served on this model that day (raw).
    pub tokens: u64,
    /// Backend job seconds behind those tokens (raw, full work time).
    pub seconds: f64,
    /// Completed chat jobs counted for this model that day.
    #[serde(default)]
    pub jobs: u64,
}

impl OwnerCredits {
    /// Spendable credits = total minus locked reserve.
    pub fn spendable(&self) -> f64 {
        (self.credits - self.locked).max(0.0)
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct DayBucket {
    /// Total completion tokens served network-wide that day.
    tokens: u64,
    /// Total backend job seconds network-wide that day (FULL work time:
    /// prefill + cache + inference; RAW, unclamped speeds).
    seconds: f64,
    /// Full-work seconds those tokens would have taken at EFFECTIVE speed:
    /// sum of tokens / s_eff per job, where s_eff = clamp(job speed, floor,
    /// 3x pre-job bar). The bar aggregates THIS, so numerator and denominator
    /// use the same kind of speed (Doug, Dec 19). 0.0 on records written
    /// before this field existed; bar_from falls back to raw `seconds` for
    /// those legacy days until they age out of the window.
    #[serde(default)]
    eff_seconds: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct LedgerData {
    owners: HashMap<String, OwnerCredits>,
    /// Daily network-wide buckets, keyed "YYYY-MM-DD", kept newest-last.
    days: HashMap<String, DayBucket>,
    /// Per-owner daily contribution buckets: owner -> day -> bucket.
    /// Feeds the 30d rolling contribution/consumption sums for surplus
    /// allowance (dual-bound cap). Kept aligned with `days` trimming.
    #[serde(default)]
    owner_days: HashMap<String, HashMap<String, OwnerDayBucket>>,
    /// Per-owner daily consumption buckets: owner -> day -> completion tokens
    /// consumed (demand side of the dual-bound allowance). Trimmed to
    /// KEEP_DAYS calendar days by `trim_consumption`.
    #[serde(default)]
    consumption_days: HashMap<String, HashMap<String, OwnerDayBucket>>,
    /// Same as consumption_days but ONLY for requests served by the owner's
    /// OWN connected workers (Doug, Dec 16: own-server usage is tracked
    /// separately from other people's servers and is never restricted).
    #[serde(default)]
    own_consumption_days: HashMap<String, HashMap<String, OwnerDayBucket>>,
    /// Per-model daily buckets (multi-model normalization, Dec 20 2026):
    /// model -> day -> raw tokens/seconds/jobs. Fed by the same guarded path
    /// as credit recording; trimmed with the same KEEP_DAYS logic. Old
    /// ledger files open fine (serde default = empty map); old binaries
    /// ignore this field (no deny_unknown_fields).
    #[serde(default)]
    model_days: HashMap<String, HashMap<String, ModelDayBucket>>,
    /// Network solvency counters (spec v1 invariant): surplus tokens drawn
    /// must never exceed surplus tokens actually generated. Both accumulate
    /// over the trailing window; a draw that would breach is refused.
    #[serde(default)]
    surplus_drawn: f64,
    #[serde(default)]
    surplus_generated: f64,
    /// Network trial pool (spec v1): credits carved out of the reserve's
    /// trial slice, funding one-time onboarding grants.
    #[serde(default)]
    trial_pool: f64,
    /// Owners who already claimed their one-time trial grant (anti-churn:
    /// the flag persists across restarts; a re-created owner with the same
    /// name does NOT get a second grant).
    #[serde(default)]
    trial_claimed: std::collections::HashSet<String>,
}

#[derive(Default)]
struct Inner {
    data: LedgerData,
    /// Per-owner surplus tokens drawn today (rate-limit + daily-cap window).
    surplus_today: HashMap<String, f64>,
    /// UTC day the surplus_today counters belong to (resets on day change).
    surplus_day: String,
}

/// Mutations stay in memory; the shared saver (`crate::persist`) writes
/// the file every few seconds.
pub struct LedgerStore {
    file: JsonFile,
    reserve_ratio: f64,
    freshness_secs: f64,
    demand_pct: f64,
    supply_pct: f64,
    util_threshold: f64,
    max_surplus_tps: f64,
    max_surplus_daily: f64,
    trial_slice: f64,
    trial_credits: f64,
    /// Baseline model id for credit normalization (Dec 20 2026): all
    /// accounting is denominated in this model's units. Read from
    /// RELAY_BASELINE_MODEL at open; defaults to DEFAULT_BASELINE_MODEL.
    baseline_model: String,
    inner: Mutex<Inner>,
}

/// The tunable settings of a ledger. `from_env` reads them from the
/// RELAY_* variables relayd is configured with; tests build one directly so
/// they never change the process environment.
#[derive(Debug, Clone, PartialEq)]
pub struct LedgerConfig {
    /// RELAY_RESERVE_RATIO, in [0, 1).
    pub reserve_ratio: f64,
    /// RELAY_SURPLUS_FRESHNESS_SECS, above 0.
    pub freshness_secs: f64,
    /// RELAY_SURPLUS_DEMAND_PCT, 0 or more.
    pub demand_pct: f64,
    /// RELAY_SURPLUS_SUPPLY_PCT, 0 or more.
    pub supply_pct: f64,
    /// RELAY_SURPLUS_UTIL_THRESHOLD, in [0, 1].
    pub util_threshold: f64,
    /// RELAY_MAX_SURPLUS_TPS, above 0.
    pub max_surplus_tps: f64,
    /// RELAY_MAX_SURPLUS_DAILY, above 0.
    pub max_surplus_daily: f64,
    /// RELAY_RESERVE_TRIAL_SLICE, in [0, 1).
    pub trial_slice: f64,
    /// RELAY_SURPLUS_TRIAL_CREDITS, 0 or more.
    pub trial_credits: f64,
    /// RELAY_BASELINE_MODEL: the model credits are normalized to (Dec 20
    /// 2026). Model ids change, so this is configurable; an empty value
    /// falls back to the default rather than disabling normalization.
    pub baseline_model: String,
}

impl Default for LedgerConfig {
    fn default() -> Self {
        Self {
            reserve_ratio: DEFAULT_RESERVE_RATIO,
            freshness_secs: SURPLUS_FRESHNESS_SECS_DEFAULT,
            demand_pct: SURPLUS_DEMAND_PCT_DEFAULT,
            supply_pct: SURPLUS_SUPPLY_PCT_DEFAULT,
            util_threshold: SURPLUS_UTIL_THRESHOLD_DEFAULT,
            max_surplus_tps: MAX_SURPLUS_TPS_DEFAULT,
            max_surplus_daily: MAX_SURPLUS_DAILY_DEFAULT,
            trial_slice: RESERVE_TRIAL_SLICE_DEFAULT,
            trial_credits: SURPLUS_TRIAL_CREDITS_DEFAULT,
            baseline_model: DEFAULT_BASELINE_MODEL.to_string(),
        }
    }
}

impl LedgerConfig {
    /// Read every setting from the process environment.
    pub fn from_env() -> Self {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    /// Read every setting through `get`. A missing, unparseable or out of
    /// range value keeps its default.
    pub fn from_vars(get: impl Fn(&str) -> Option<String>) -> Self {
        let num = |name: &str, valid: fn(f64) -> bool, default: f64| {
            get(name)
                .and_then(|v| v.trim().parse::<f64>().ok())
                .filter(|v| valid(*v))
                .unwrap_or(default)
        };
        let d = Self::default();
        Self {
            reserve_ratio: num("RELAY_RESERVE_RATIO", |v| (0.0..1.0).contains(&v), d.reserve_ratio),
            freshness_secs: num("RELAY_SURPLUS_FRESHNESS_SECS", |v| v > 0.0, d.freshness_secs),
            demand_pct: num("RELAY_SURPLUS_DEMAND_PCT", |v| v >= 0.0, d.demand_pct),
            supply_pct: num("RELAY_SURPLUS_SUPPLY_PCT", |v| v >= 0.0, d.supply_pct),
            util_threshold: num("RELAY_SURPLUS_UTIL_THRESHOLD", |v| (0.0..=1.0).contains(&v),
                                d.util_threshold),
            max_surplus_tps: num("RELAY_MAX_SURPLUS_TPS", |v| v > 0.0, d.max_surplus_tps),
            max_surplus_daily: num("RELAY_MAX_SURPLUS_DAILY", |v| v > 0.0, d.max_surplus_daily),
            trial_slice: num("RELAY_RESERVE_TRIAL_SLICE", |v| (0.0..1.0).contains(&v), d.trial_slice),
            trial_credits: num("RELAY_SURPLUS_TRIAL_CREDITS", |v| v >= 0.0, d.trial_credits),
            baseline_model: get("RELAY_BASELINE_MODEL")
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .unwrap_or(d.baseline_model),
        }
    }
}

impl LedgerStore {
    /// Open with the settings in the process environment (see
    /// `LedgerConfig::from_env`).
    pub fn open(path: impl AsRef<Path>) -> Result<Self, std::io::Error> {
        Self::open_with(path, LedgerConfig::from_env())
    }

    /// Open with explicit settings; reads no environment variables.
    pub fn open_with(path: impl AsRef<Path>, config: LedgerConfig) -> Result<Self, std::io::Error> {
        let path = path.as_ref().to_path_buf();
        let LedgerConfig {
            reserve_ratio,
            freshness_secs,
            demand_pct,
            supply_pct,
            util_threshold,
            max_surplus_tps,
            max_surplus_daily,
            trial_slice,
            trial_credits,
            baseline_model,
        } = config;
        let store = Self {
            file: JsonFile::new(&path),
            reserve_ratio,
            freshness_secs,
            demand_pct,
            supply_pct,
            util_threshold,
            max_surplus_tps,
            max_surplus_daily,
            trial_slice,
            trial_credits,
            baseline_model,
            inner: Mutex::new(Inner::default()),
        };
        if let Some(mut data) = persist::load_json(&path, IfUnreadable::Fail)? {
            Self::trim_consumption(&mut data);
            *store.lock() = Inner { data, ..Inner::default() };
        }
        Ok(store)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Write pending changes to disk (blocking). See `crate::persist`.
    pub fn flush(&self) -> Result<(), std::io::Error> {
        self.file.flush(|| self.lock().data.clone())
    }

    /// Completed file writes since open.
    pub fn disk_writes(&self) -> u64 {
        self.file.writes()
    }

    /// Current bar: token-weighted mean of daily EFFECTIVE network speeds
    /// over the trailing window (each day contributes raw tokens over the
    /// day's effective full-work seconds; legacy days without effective
    /// data fall back to raw seconds). Day 1 = that day's average;
    /// day N = mean of last min(N, 30) days.
    /// Returns None when no jobs have been recorded yet.
    pub fn bar(&self) -> Option<f64> {
        let inner = self.lock();
        Self::bar_from(&inner.data)
    }

    fn bar_from(data: &LedgerData) -> Option<f64> {
        if data.days.is_empty() {
            return None;
        }
        let mut days: Vec<(&String, &DayBucket)> = data.days.iter().collect();
        days.sort_by(|a, b| a.0.cmp(b.0));
        let take = days.len().min(WINDOW_DAYS);
        let window = &days[days.len() - take..];
        let tokens: u64 = window.iter().map(|(_, b)| b.tokens).sum();
        // Effective seconds where recorded; day buckets written before
        // eff_seconds existed fall back to their raw seconds so a
        // pre-upgrade ledger keeps producing a bar until those days age out.
        let seconds: f64 = window
            .iter()
            .map(|(_, b)| {
                if b.eff_seconds > 0.0 {
                    b.eff_seconds
                } else {
                    b.seconds
                }
            })
            .sum();
        if seconds <= 0.0 {
            return None;
        }
        Some(tokens as f64 / seconds)
    }

    /// Record one completed chat job. `speed` is the job's canonical
    /// effective speed — callers MUST pass `effective_speed(tokens, seconds)`
    /// (full query work time: prefill + cache + inference); both the per-job
    /// s_eff and the bar accumulation draw from that one measurement, so
    /// numerator and denominator are apples-to-apples by construction. The
    /// credit multiplier is derived from the current bar (floor + cap
    /// applied). `ttft` is time-to-first-token in seconds (None for
    /// non-streaming or old workers); kept in the signature for call-site
    /// compatibility but no longer used in the bar math.
    /// Returns the credits earned (for tests/logging).
    pub fn record_job(&self, owner: &str, tokens: u64, seconds: f64, speed: f64, ttft: Option<f64>) -> f64 {
        if tokens == 0 || !speed.is_finite() || speed <= 0.0 {
            return 0.0;
        }
        let _ = ttft;
        let entry_key = owner.to_string();
        let mut inner = self.lock();
        // Full query work time (Doug, Dec 19): the bar, the credit speed and
        // the owner avg_speed display all use the worker's FULL job time —
        // prefill + cache + inference. `speed` arrives as the ONE canonical
        // computation, effective_speed(tokens, seconds); s_eff and the bar's
        // eff_seconds denominator both draw from it, so numerator and
        // denominator are built from the same core elements — apples-to-
        // apples by construction. Relay-side allocation/connect transit is
        // NOT in the worker clock and is measured separately. This supersedes
        // the earlier generation-only approach (seconds − TTFT): Doug wants
        // the honest full-cost metric, defensible for a future crypto release.
        // Score against the bar BEFORE this job's tokens land in today's
        // bucket: a job must not move the bar it is credited against
        // (otherwise the first job of a new day sets its own multiplier).
        let bar = Self::bar_from(&inner.data).unwrap_or(speed);
        let cap = bar * SPEED_CAP_MULT;
        let s_eff = speed.clamp(MIN_CREDIT_TPS, cap.max(MIN_CREDIT_TPS));
        let credits = tokens as f64 * (s_eff / bar);

        let day = day_key(now());
        let bucket = inner.data.days.entry(day.clone()).or_default();
        bucket.tokens = bucket.tokens.saturating_add(tokens);
        bucket.seconds += seconds;
        // Apples-to-apples bar: this job counts toward the network bar at its
        // EFFECTIVE full-work speed s_eff — the same clamped value its credits
        // are paid on — not its raw speed. s_eff was scored against the bar
        // BEFORE this job landed (see above), so a job's bar contribution
        // never references itself: the 3x-bar cap is relative to the pre-job bar.
        bucket.eff_seconds += tokens as f64 / s_eff;

        let stamp = now();
        // Reserve accounting (spec v1): the trial slice is carved out BEFORE
        // per-owner locking — owners lock (1 - trial_slice) of their earnings;
        // trial_slice of ALL earnings accrues to the network trial pool.
        let owner_lock = credits * self.reserve_ratio * (1.0 - self.trial_slice);
        let trial_accrual = credits * self.reserve_ratio * self.trial_slice;
        {
            let entry = inner.data.owners.entry(owner.to_string()).or_default();
            entry.credits += credits;
            entry.locked += owner_lock;
            entry.jobs = entry.jobs.saturating_add(1);
            entry.completion_tokens = entry.completion_tokens.saturating_add(tokens);
            // Owner avg_speed display uses full-work speed too, so it stays
            // apples-to-apples with the full-work-time network bar.
            entry.speed_weighted += speed * tokens as f64;
            entry.last_job_at = stamp;
            // Contribution clock (surplus freshness).
            entry.last_contribution_at = stamp;
        }
        // Trial pool accrual.
        inner.data.trial_pool += trial_accrual;
        // Solvency invariant: every contributed token is surplus capacity
        // the network can lawfully draw against.
        inner.data.surplus_generated += tokens as f64;
        let bucket = inner.data.owner_days
            .entry(entry_key)
            .or_default()
            .entry(day.clone())
            .or_default();
        bucket.tokens = bucket.tokens.saturating_add(tokens);
        bucket.seconds += seconds;

        // Trim old daily buckets (collect owned keys first: the borrow of
        // `keys` must not overlap the mutable borrow for removal).
        if inner.data.days.len() > KEEP_DAYS {
            let mut keys: Vec<String> = inner.data.days.keys().cloned().collect();
            keys.sort();
            let excess = keys.len() - KEEP_DAYS;
            for key in &keys[..excess] {
                inner.data.days.remove(key);
            }
            // Drop the same expired days from every owner's buckets so the
            // 30d contribution sums never read trimmed-out history.
            for owner_days in inner.data.owner_days.values_mut() {
                for key in &keys[..excess] {
                    owner_days.remove(key);
                }
            }
            // Same for per-model buckets (multi-model normalization): the
            // trailing-window averages must never read trimmed-out history.
            for model_days in inner.data.model_days.values_mut() {
                for key in &keys[..excess] {
                    model_days.remove(key);
                }
            }
        }

        self.file.mark_dirty();
        credits
    }

    /// Pure valuation: the credit value of `tokens` of work completed at
    /// `speed` tok/s under the CURRENT bar. Identical formula to record_job
    /// (floor + cap against the bar) but records nothing. The rolling exchange
    /// ledger uses this so exchange credit-values match legacy ledger credits
    /// exactly. Returns 0.0 for degenerate inputs, matching record_job.
    pub fn credit_value(&self, tokens: u64, speed: f64) -> f64 {
        if tokens == 0 || !speed.is_finite() || speed <= 0.0 {
            return 0.0;
        }
        let bar = self.bar().unwrap_or(speed);
        let cap = bar * SPEED_CAP_MULT;
        let s_eff = speed.clamp(MIN_CREDIT_TPS, cap.max(MIN_CREDIT_TPS));
        tokens as f64 * (s_eff / bar)
    }

    /// Baseline model id: all accounting is denominated in this model's
    /// units (multi-model normalization, Dec 20 2026). Configurable via
    /// RELAY_BASELINE_MODEL; defaults to DEFAULT_BASELINE_MODEL.
    pub fn baseline_model(&self) -> &str {
        &self.baseline_model
    }

    /// Record one completed chat job's RAW measured stats for `model`
    /// (multi-model normalization, Dec 20 2026). Called from the SAME guarded
    /// path as credit recording (tokens > 0, finite seconds > 0) so only jobs
    /// that affect accounting affect the per-model averages. The job's own
    /// stats land AFTER its ratio is computed (see RelayCore::record_stats),
    /// so a job never normalizes against itself. Empty model ids are skipped.
    pub fn record_model_stats(&self, model: &str, tokens: u64, seconds: f64) {
        if model.is_empty() || tokens == 0 || !seconds.is_finite() || seconds <= 0.0 {
            return;
        }
        let mut inner = self.lock();
        let bucket = inner.data.model_days
            .entry(model.to_string())
            .or_default()
            .entry(day_key(now()))
            .or_default();
        bucket.tokens = bucket.tokens.saturating_add(tokens);
        bucket.seconds += seconds;
        bucket.jobs = bucket.jobs.saturating_add(1);
        // Trim expired days alongside the owner/day buckets so per-model
        // averages never read trimmed-out history.
        if inner.data.days.len() > KEEP_DAYS {
            let mut keys: Vec<String> = inner.data.days.keys().cloned().collect();
            keys.sort();
            let excess = keys.len() - KEEP_DAYS;
            for days in inner.data.model_days.values_mut() {
                for key in &keys[..excess] {
                    days.remove(key);
                }
            }
        }
        self.file.mark_dirty();
    }

    /// Windowed (tokens, seconds, jobs) sums for one model over the trailing
    /// WINDOW_DAYS. None when the model has no usable data in the window.
    fn model_window_stats(&self, model: &str) -> Option<(u64, f64, u64)> {
        let inner = self.lock();
        let days = inner.data.model_days.get(model)?;
        let cutoff = Self::cutoff_day();
        let mut tokens = 0u64;
        let mut seconds = 0f64;
        let mut jobs = 0u64;
        for (day, bucket) in days.iter() {
            if day.as_str() < cutoff.as_str() {
                continue;
            }
            tokens = tokens.saturating_add(bucket.tokens);
            seconds += bucket.seconds;
            jobs = jobs.saturating_add(bucket.jobs);
        }
        if tokens == 0 || seconds <= 0.0 {
            return None;
        }
        Some((tokens, seconds, jobs))
    }

    /// Trailing-window average speed for `model` (tok/s): Σtokens / Σseconds
    /// over the same window as the bar. Windowed rather than all-time so a
    /// re-quantized model or hardware change adapts instead of being averaged
    /// against its own past. None when the model has no usable data.
    pub fn model_avg_speed(&self, model: &str) -> Option<f64> {
        let (tokens, seconds, _) = self.model_window_stats(model)?;
        Some(tokens as f64 / seconds)
    }

    /// Normalization ratio for `model` against the baseline (Dec 20 2026):
    /// avg_speed(baseline) / avg_speed(model), clamped to
    /// [MIN_NORMALIZATION_RATIO, MAX_NORMALIZATION_RATIO]. Returns 1.0 — a
    /// no-op — when: model == baseline; either average is unavailable; or the
    /// model has fewer than MIN_MODEL_SAMPLES jobs in the window (one noisy
    /// sample must not set the ratio). Doug's example: XS avg 100, XL avg 80
    /// -> 1.25, so an XL job at par for its model earns what an XS job at par
    /// earns.
    pub fn normalization_ratio(&self, model: &str) -> f64 {
        if model.is_empty() || model == self.baseline_model {
            return 1.0;
        }
        let Some((_, _, jobs)) = self.model_window_stats(model) else {
            return 1.0;
        };
        if jobs < MIN_MODEL_SAMPLES {
            return 1.0;
        }
        let Some(model_avg) = self.model_avg_speed(model) else {
            return 1.0;
        };
        let Some(baseline_avg) = self.model_avg_speed(&self.baseline_model) else {
            return 1.0;
        };
        if model_avg <= 0.0 || baseline_avg <= 0.0 || !model_avg.is_finite() || !baseline_avg.is_finite() {
            return 1.0;
        }
        (baseline_avg / model_avg).clamp(MIN_NORMALIZATION_RATIO, MAX_NORMALIZATION_RATIO)
    }

    /// Per-model window snapshot for the status API (Dec 20 2026): raw
    /// tokens/seconds/jobs + average speed + credit ratio + baseline flag.
    /// Sorted by model id for stable output. Ratios are computed AFTER the
    /// lock is released (normalization_ratio re-locks; holding both would
    /// deadlock).
    pub fn models_snapshot(&self) -> Vec<(String, serde_json::Value)> {
        let entries: Vec<(String, u64, f64, u64)> = {
            let inner = self.lock();
            let cutoff = Self::cutoff_day();
            let mut out = Vec::new();
            for (model, days) in &inner.data.model_days {
                let mut tokens = 0u64;
                let mut seconds = 0f64;
                let mut jobs = 0u64;
                for (day, bucket) in days.iter() {
                    if day.as_str() < cutoff.as_str() {
                        continue;
                    }
                    tokens = tokens.saturating_add(bucket.tokens);
                    seconds += bucket.seconds;
                    jobs = jobs.saturating_add(bucket.jobs);
                }
                out.push((model.clone(), tokens, seconds, jobs));
            }
            out
        };
        let mut result: Vec<(String, serde_json::Value)> = entries.into_iter()
            .map(|(model, tokens, seconds, jobs)| {
                let avg = if seconds > 0.0 { tokens as f64 / seconds } else { 0.0 };
                (model.clone(), serde_json::json!({
                    "jobs": jobs,
                    "tokens": tokens,
                    "seconds": seconds,
                    "avg_tok_s": avg,
                    "credit_ratio": self.normalization_ratio(&model),
                    "is_baseline": model == self.baseline_model,
                }))
            })
            .collect();
        result.sort_by(|a, b| a.0.cmp(&b.0));
        result
    }

    /// Current reserve ratio (fraction of earned credits locked).
    pub fn reserve_ratio(&self) -> f64 {
        self.reserve_ratio
    }

    pub fn owner(&self, name: &str) -> Option<OwnerCredits> {
        self.lock().data.owners.get(name).copied()
    }

    pub fn snapshot(&self) -> HashMap<String, OwnerCredits> {
        self.lock().data.owners.clone()
    }

    /// Names of every owner the ledger knows about (dashboard union view).
    pub fn owner_names(&self) -> Vec<String> {
        self.lock().data.owners.keys().cloned().collect()
    }

    /// Total credits across all owners (dashboard sanity check).
    pub fn total_credits(&self) -> f64 {
        // An empty f64 sum is -0.0; + 0.0 makes it a plain 0 (UI-09).
        self.lock().data.owners.values().map(|o| o.credits).sum::<f64>() + 0.0
    }

    /// Freshness window for surplus rights (seconds since last contribution).
    pub fn freshness_secs(&self) -> f64 {
        self.freshness_secs
    }

    /// Utilization gate threshold (busy-slot fraction above which surplus
    /// draws are refused).
    pub fn surplus_util_threshold(&self) -> f64 {
        self.util_threshold
    }

    /// Per-owner token-rate cap on surplus draws (tok/s). v1 enforces the
    /// daily cap at the gate; this rate is exposed for the dashboard and
    /// future per-request enforcement (the relay does not measure generation
    /// time at the gate point, so a live tok/s check would need worker
    /// feedback — deferred to v2).
    pub fn max_surplus_tps(&self) -> f64 {
        self.max_surplus_tps
    }

    /// Per-owner daily surplus token cap.
    pub fn max_surplus_daily(&self) -> f64 {
        self.max_surplus_daily
    }

    /// Tokens this owner's machines generated over the trailing 30-day
    /// window (supply side of the surplus dual-bound allowance).
    pub fn contribution_30d(&self, owner: &str) -> u64 {
        let inner = self.lock();
        let Some(days) = inner.data.owner_days.get(owner) else {
            return 0;
        };
        Self::rolling_sum(days)
    }

    /// Generation seconds over the same trailing window (speed context for
    /// the owner's contribution quality).
    pub fn contribution_seconds_30d(&self, owner: &str) -> f64 {
        let inner = self.lock();
        let Some(days) = inner.data.owner_days.get(owner) else {
            return 0.0;
        };
        days.values().map(|b| b.seconds).sum()
    }

    /// Seconds since the owner last contributed; f64::MAX when never.
    pub fn since_last_contribution(&self, owner: &str) -> f64 {
        let inner = self.lock();
        match inner.data.owners.get(owner) {
            Some(o) if o.last_contribution_at > 0.0 => {
                now() - o.last_contribution_at
            }
            _ => f64::MAX,
        }
    }

    /// True when the owner is inside the freshness window (surplus-eligible
    /// on this axis). Never-contributed owners are not fresh.
    pub fn is_fresh(&self, owner: &str) -> bool {
        self.since_last_contribution(owner) <= self.freshness_secs
    }

    /// Record one completion's consumption on SOMEONE ELSE'S worker for
    /// the demand side of the dual-bound allowance. Called from the request
    /// path once a chat response finishes successfully (completion tokens
    /// only). Own-server completions go to `record_own_consumption`
    /// instead — the two buckets never overlap.
    pub fn record_consumption(&self, owner: &str, tokens: u64) {
        if tokens == 0 {
            return;
        }
        let mut inner = self.lock();
        let today = day_key(now());
        let days = inner.data.consumption_days.entry(entry_key_of(owner)).or_default();
        let new_day = !days.contains_key(&today);
        let bucket = days.entry(today).or_default();
        bucket.tokens = bucket.tokens.saturating_add(tokens);
        if new_day {
            Self::trim_consumption(&mut inner.data);
        }
        self.file.mark_dirty();
    }

    /// Completion tokens the owner consumed on OTHER people's workers over
    /// the trailing 30-day window (demand side of the dual-bound allowance).
    /// Own-server usage lives in `own_consumption_30d` and never counts here.
    pub fn consumption_30d(&self, owner: &str) -> u64 {
        let inner = self.lock();
        let Some(days) = inner.data.consumption_days.get(owner) else {
            return 0;
        };
        let cutoff = Self::cutoff_day();
        days.iter()
            .filter(|(day, _)| day.as_str() >= cutoff.as_str())
            .map(|(_, b)| b.tokens)
            .sum()
    }

    /// Record completion tokens the owner consumed on their OWN workers.
    /// Separate bucket: own-server usage is tracked apart from borrowed
    /// capacity (Doug, Dec 16) and is excluded from the surplus dual-bound
    /// demand cap — you may always use your own machines.
    pub fn record_own_consumption(&self, owner: &str, tokens: u64) {
        if tokens == 0 {
            return;
        }
        let mut inner = self.lock();
        let today = day_key(now());
        let days = inner.data.own_consumption_days.entry(entry_key_of(owner)).or_default();
        let new_day = !days.contains_key(&today);
        let bucket = days.entry(today).or_default();
        bucket.tokens = bucket.tokens.saturating_add(tokens);
        if new_day {
            Self::trim_consumption(&mut inner.data);
        }
        self.file.mark_dirty();
    }

    /// Completion tokens the owner consumed on their OWN workers over the
    /// trailing 30-day window (display + separate accounting).
    pub fn own_consumption_30d(&self, owner: &str) -> u64 {
        let inner = self.lock();
        let Some(days) = inner.data.own_consumption_days.get(owner) else {
            return 0;
        };
        let cutoff = Self::cutoff_day();
        days.iter()
            .filter(|(day, _)| day.as_str() >= cutoff.as_str())
            .map(|(_, b)| b.tokens)
            .sum()
    }

    /// Completion tokens the owner consumed on OTHER people's workers over
    /// the trailing 30-day window (borrowed-capacity usage; this is the
    /// figure the surplus dual-bound demand cap applies to).
    ///
    /// Bucket semantics: `consumption_days` records OTHER-server usage only
    /// (the request path routes own-server completions exclusively to
    /// `own_consumption_days`), so this is the same figure as
    /// `consumption_30d`. Kept as a distinct name so call sites state their
    /// intent and the two buckets can never be conflated.
    pub fn other_consumption_30d(&self, owner: &str) -> u64 {
        self.consumption_30d(owner)
    }

    /// Surplus allowance for an owner, in completion tokens per request-day:
    ///
    /// ```text
    ///     allowance = min(
    ///         DEMAND_PCT * avg_daily_consumption(30d),
    ///         SUPPLY_PCT * tokens_contributed(30d) / 30
    ///     )
    /// ```
    ///
    /// The dual bound (Doug's spec): demand alone lets a former heavy user
    /// extract off stale history; supply alone ignores how much they actually
    /// need. Both axes cap it. Returns 0.0 when either axis is empty — a new
    /// owner must earn contribution first (correct per spec).
    pub fn surplus_allowance(&self, owner: &str) -> f64 {
        // Demand side counts only consumption on OTHER people's workers:
        // an owner's own servers are always theirs to use (Doug, Dec 16),
        // so own-server usage must not inflate or gate the surplus cap.
        let demand_cap = self.demand_pct
            * self.other_consumption_30d(owner) as f64 / WINDOW_DAYS as f64;
        let supply_cap = self.supply_pct
            * self.contribution_30d(owner) as f64 / WINDOW_DAYS as f64;
        demand_cap.min(supply_cap)
    }

    /// Attempt a surplus draw of `tokens` for `owner`. Enforces the per-owner
    /// daily cap and the network solvency invariant (drawn <= generated).
    /// Returns Ok(()) and records the draw, or Err with a distinct reason
    /// code for the request path.
    pub fn surplus_draw(&self, owner: &str, tokens: u64) -> Result<(), &'static str> {
        if tokens == 0 {
            return Ok(());
        }
        let mut inner = self.lock();
        let today = day_key(now());
        if inner.surplus_day != today {
            inner.surplus_today.clear();
            inner.surplus_day = today.clone();
        }
        let drawn_today = inner.surplus_today.get(owner).copied().unwrap_or(0.0);
        if drawn_today + tokens as f64 > self.max_surplus_daily {
            return Err("surplus_daily_cap");
        }
        if inner.data.surplus_drawn + tokens as f64 > inner.data.surplus_generated {
            return Err("surplus_unavailable");
        }
        *inner.surplus_today.entry(owner.to_string()).or_default() += tokens as f64;
        inner.data.surplus_drawn += tokens as f64;
        self.file.mark_dirty();
        Ok(())
    }

    /// Surplus tokens this owner has drawn today (rate/daily-cap display).
    pub fn surplus_drawn_today(&self, owner: &str) -> f64 {
        let inner = self.lock();
        if inner.surplus_day != day_key(now()) {
            return 0.0;
        }
        inner.surplus_today.get(owner).copied().unwrap_or(0.0)
    }

    /// Network solvency snapshot: (drawn, generated) over the ledger window.
    pub fn solvency(&self) -> (f64, f64) {
        let inner = self.lock();
        (inner.data.surplus_drawn, inner.data.surplus_generated)
    }

    /// One-time onboarding trial grant (spec v1): new owners may claim a
    /// fixed trial credit amount, funded from the network trial pool. The
    /// claim is permanent per owner NAME (anti-churn: re-creating an account
    /// with the same name does not re-grant). Returns Err when already
    /// claimed or the trial pool cannot fund the grant.
    pub fn claim_trial(&self, owner: &str) -> Result<f64, &'static str> {
        let mut inner = self.lock();
        if inner.data.trial_claimed.contains(owner) {
            return Err("trial_already_claimed");
        }
        let grant = self.trial_credits;
        if inner.data.trial_pool < grant {
            return Err("trial_pool_empty");
        }
        inner.data.trial_pool -= grant;
        inner.data.trial_claimed.insert(owner.to_string());
        // Trial credits behave like earned credits: spendable, owner priority.
        // They are NOT reserve-locked (they are a grant, not earnings).
        let entry = inner.data.owners.entry(owner.to_string()).or_default();
        entry.credits += grant;
        self.file.mark_dirty();
        Ok(grant)
    }

    /// Whether an owner already claimed their one-time trial.
    pub fn trial_claimed(&self, owner: &str) -> bool {
        let inner = self.lock();
        inner.data.trial_claimed.contains(owner)
    }

    /// Network trial pool balance (funds onboarding grants).
    pub fn trial_pool(&self) -> f64 {
        let inner = self.lock();
        inner.data.trial_pool
    }

    /// Trial grant size (per claim).
    pub fn trial_credits(&self) -> f64 {
        self.trial_credits
    }

    /// Test/admin helper: credit an owner directly (bypasses the speed math).
    /// Used by e2e tests to put owners on the Tier-1 path; not called from
    /// the request path.
    #[doc(hidden)]
    pub fn credit_owner_for_test(&self, owner: &str, credits: f64) {
        let mut inner = self.lock();
        // Reserve accounting (spec v1): the trial slice is carved out BEFORE
        // per-owner locking — owners lock (1 - trial_slice) of their earnings;
        // trial_slice of ALL earnings accrues to the network trial pool.
        // (Computed before the entry borrow to avoid overlapping mutable
        // borrows of `inner.data`.)
        let owner_lock = credits * self.reserve_ratio * (1.0 - self.trial_slice);
        let trial_accrual = credits * self.reserve_ratio * self.trial_slice;
        let entry = inner.data.owners.entry(owner.to_string()).or_default();
        entry.credits += credits;
        entry.locked += owner_lock;
        inner.data.trial_pool += trial_accrual;
        self.file.mark_dirty();
    }

    /// Full surplus eligibility verdict for the request path.
    pub fn surplus_eligibility(&self, owner: &str) -> SurplusVerdict {
        let fresh = self.is_fresh(owner);
        let allowance = self.surplus_allowance(owner);
        SurplusVerdict { fresh, allowance }
    }

    /// Drop consumption buckets older than KEEP_DAYS calendar days, and
    /// owners left with none. Readers only look back WINDOW_DAYS, so this
    /// changes no figure; it stops the file growing by a bucket per owner
    /// per day forever. Runs on open and when a new day bucket appears.
    fn trim_consumption(data: &mut LedgerData) {
        let days_ago = (now() / 86400.0).floor() as i64 - (KEEP_DAYS as i64 - 1);
        let oldest = day_key(days_ago as f64 * 86400.0);
        for map in [&mut data.consumption_days, &mut data.own_consumption_days] {
            for days in map.values_mut() {
                days.retain(|day, _| day.as_str() >= oldest.as_str());
            }
            map.retain(|_, days| !days.is_empty());
        }
    }

    /// Sum tokens over the trailing WINDOW_DAYS of a per-owner day map.
    fn rolling_sum(days: &HashMap<String, OwnerDayBucket>) -> u64 {
        let cutoff = Self::cutoff_day();
        days.iter()
            .filter(|(day, _)| day.as_str() >= cutoff.as_str())
            .map(|(_, b)| b.tokens)
            .sum()
    }

    /// "YYYY-MM-DD" boundary: today minus (WINDOW_DAYS - 1) days, i.e. the
    /// window covers WINDOW_DAYS calendar days including today.
    fn cutoff_day() -> String {
        let days = (now() / 86400.0).floor() as i64 - (WINDOW_DAYS as i64 - 1);
        day_key(days as f64 * 86400.0)
    }
}

impl Flush for LedgerStore {
    fn flush(&self) -> std::io::Result<()> {
        LedgerStore::flush(self)
    }
}

impl Drop for LedgerStore {
    /// Write what the saver has not written yet.
    fn drop(&mut self) {
        if let Err(e) = LedgerStore::flush(self) {
            tracing::warn!("ledger flush on drop failed: {e}");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{InTempDir, TempDir};
    use std::fs;

    fn temp_store(name: &str) -> InTempDir<LedgerStore> {
        InTempDir::open(&format!("ledger-{name}"), "ledger", |p| LedgerStore::open(p).unwrap())
    }

    /// A ledger opened with `config` instead of the process environment.
    fn temp_store_with(name: &str, config: LedgerConfig) -> InTempDir<LedgerStore> {
        InTempDir::open(&format!("ledger-{name}"), "ledger",
                        |p| LedgerStore::open_with(p, config).unwrap())
    }

    /// Settings read from `vars` instead of the process environment.
    fn config_from(vars: &[(&str, &str)]) -> LedgerConfig {
        LedgerConfig::from_vars(|name| {
            vars.iter().find(|(key, _)| *key == name).map(|(_, value)| value.to_string())
        })
    }

    /// Two tests that pick the same name must not share a ledger file. The
    /// name used to be the name plus the time in whole seconds.
    #[test]
    fn temp_stores_with_the_same_name_do_not_share_a_file() {
        let first = temp_store("same-name");
        first.record_job("alice", 1000, 20.0, 50.0, None);
        first.flush().unwrap();
        let second = temp_store("same-name");
        assert!(second.owner("alice").is_none(), "the second store read the first one's file");
    }

    /// An empty f64 sum in Rust is -0.0; the dashboard total must be a
    /// plain 0 before anyone has contributed (UI-09).
    #[test]
    fn total_credits_with_no_owners_is_positive_zero() {
        let store = temp_store("no-owners");
        let total = store.total_credits();
        assert_eq!(total, 0.0);
        assert!(!total.is_sign_negative(), "total={total:?}");
    }

    #[test]
    fn bar_is_none_before_any_jobs() {
        let store = temp_store("empty");
        assert!(store.bar().is_none());
    }

    #[test]
    fn day_one_bar_equals_that_days_average() {
        let store = temp_store("day1");
        // Two jobs same day: 100 tok in 10s (10 tok/s) + 100 tok in 5s (20 tok/s).
        store.record_job("alice", 100, 10.0, 10.0, None);
        store.record_job("alice", 100, 5.0, 20.0, None);
        // Token-weighted day average = 200 tok / 15 s = 13.33 tok/s.
        let bar = store.bar().unwrap();
        assert!((bar - 200.0 / 15.0).abs() < 0.01, "bar={bar}");
    }

    #[test]
    fn median_speed_earns_one_credit_per_token() {
        let store = temp_store("median");
        // Seed the bar at 50 tok/s.
        store.record_job("seed", 500, 10.0, 50.0, None);
        let bar = store.bar().unwrap();
        assert!((bar - 50.0).abs() < 0.01);
        // A job at exactly the bar earns 1.0 credit per token.
        let credits = store.record_job("alice", 1000, 20.0, 50.0, None);
        assert!((credits - 1000.0).abs() < 1.0, "credits={credits}");
    }

    #[test]
    fn double_speed_earns_double_credits() {
        let store = temp_store("double");
        store.record_job("seed", 500, 10.0, 50.0, None);
        // 100 tok/s = 2x the 50 tok/s bar -> 2 credits per token.
        let credits = store.record_job("alice", 1000, 10.0, 100.0, None);
        assert!((credits - 2000.0).abs() < 2.0, "credits={credits}");
    }

    #[test]
    fn below_floor_earns_floor_multiplier() {
        let store = temp_store("floor");
        store.record_job("seed", 500, 10.0, 50.0, None);
        // 5 tok/s is below the 10 tok/s floor: credited at floor/bar = 0.2x.
        let credits = store.record_job("alice", 1000, 200.0, 5.0, None);
        assert!((credits - 200.0).abs() < 1.0, "credits={credits}");
    }

    #[test]
    fn above_cap_earns_capped_multiplier() {
        let store = temp_store("cap");
        store.record_job("seed", 500, 10.0, 50.0, None);
        // 200 tok/s = 4x bar, capped at 3x -> 3 credits per token.
        let credits = store.record_job("alice", 1000, 5.0, 200.0, None);
        assert!((credits - 3000.0).abs() < 3.0, "credits={credits}");
    }

    #[test]
    fn bar_uses_effective_speeds_not_raw() {
        // Doug's apples-to-apples requirement (Dec 19): the bar must be built
        // from the same clamped (effective) speeds credits are paid on. A
        // sub-floor job must NOT drag the network bar down to its raw speed.
        let store = temp_store("effbar-floor");
        // Seed the bar at 50 tok/s (500 tok / 10 eff-seconds).
        store.record_job("seed", 500, 10.0, 50.0, None);
        // 1000 tokens at 5 tok/s = 200 raw seconds; s_eff floors to 10.
        let credits = store.record_job("alice", 1000, 200.0, 5.0, None);
        assert!((credits - 200.0).abs() < 1.0, "credits={credits}");
        // Effective bar: 1500 tok / (10 + 1000/10) eff-seconds = 13.64 tok/s.
        // The RAW bar would be 1500 / 210 = 7.14 tok/s — the old code let one
        // slow job drag the whole network average to its own pace, which is
        // the mixed raw-vs-clamped comparison this test pins down.
        let bar = store.bar().unwrap();
        assert!((bar - 1500.0 / 110.0).abs() < 0.01, "bar={bar}");
        assert!(bar > 1500.0 / 210.0 + 1.0, "bar must not follow raw speed");
    }

    #[test]
    fn bar_uses_full_work_time_ignoring_ttft() {
        // Doug's full-work-time decision (Dec 19): the bar divides tokens by
        // the worker's FULL backend job time (prefill + cache + inference).
        // TTFT is NOT subtracted — this supersedes the earlier generation-only
        // approach, which Doug rejected in favor of the honest full-cost
        // metric (relay transit is measured separately, not priced here).
        let store = temp_store("fullwork");
        // Streaming job: 1000 tokens, 20s of backend work, first token at 5s.
        // Full-work speed = 1000 / 20 = 50 tok/s (ttft ignored entirely).
        store.record_job("alice", 1000, 20.0, 50.0, Some(5.0));
        let bar = store.bar().unwrap();
        // First job seeds the bar at its own full-work speed: 1000 / 20.
        assert!((bar - 1000.0 / 20.0).abs() < 0.5, "bar={bar}");
        // The bar must NOT exceed the full-work speed (50): if TTFT were
        // still subtracted it would sit at 1000 / 15 ≈ 66.7.
        assert!(bar < 55.0, "bar must use full work time, got {bar}");
    }

    #[test]
    fn ttft_does_not_affect_the_bar() {
        // TTFT is now irrelevant to the bar: the same job recorded with no
        // TTFT sample, a small TTFT, and a large TTFT must all seed the
        // identical bar (tokens / full-work seconds).
        let a = temp_store("ttft-none");
        let b = temp_store("ttft-some");
        let c = temp_store("ttft-big");
        a.record_job("alice", 1000, 20.0, 50.0, None);
        b.record_job("alice", 1000, 20.0, 50.0, Some(5.0));
        c.record_job("alice", 1000, 20.0, 50.0, Some(15.0));
        for (name, store) in [("none", &a), ("5s", &b), ("15s", &c)] {
            let bar = store.bar().unwrap();
            assert!((bar - 50.0).abs() < 0.01, "ttft={name} bar={bar}");
        }
    }

    #[test]
    fn effective_speed_is_the_canonical_full_work_computation() {
        // Doug (Dec 19): ONE canonical computation — tokens / FULL work
        // time (prefill + cache + inference) — feeds both sides of the
        // credit equation. Unusable timings fall back to 0.0 so callers
        // can guard on the value.
        assert!((effective_speed(1000, 20.0) - 50.0).abs() < 1e-9);
        assert!((effective_speed(10, 1.0) - 10.0).abs() < 1e-9);
        assert_eq!(effective_speed(1000, 0.0), 0.0);
        assert_eq!(effective_speed(1000, -5.0), 0.0);
        assert_eq!(effective_speed(1000, f64::NAN), 0.0);
        // The ledger pays s_eff clamped FROM this same value: with no
        // clamping in play, credits must equal tokens * (speed / bar).
        let store = temp_store("canon");
        store.record_job("seed", 500, 10.0, effective_speed(500, 10.0), None);
        let bar = store.bar().unwrap();
        let speed = effective_speed(1000, 25.0); // 40 tok/s: inside [floor, 3x bar]
        let credits = store.record_job("alice", 1000, 25.0, speed, None);
        assert!((credits - 1000.0 * (speed / bar)).abs() < 1e-6, "credits={credits}");
    }

    #[test]
    fn bar_effective_and_credits_bounded_at_cap() {
        // A job above the 3x-bar cap earns at most SPEED_CAP_MULT credits per
        // token, and counts toward the bar at the CAP, not its raw speed.
        let store = temp_store("effbar-cap");
        store.record_job("seed", 500, 10.0, 50.0, None);
        // 1000 tokens at 500 tok/s = 2 raw seconds; s_eff caps at 150.
        let credits = store.record_job("alice", 1000, 2.0, 500.0, None);
        assert!((credits - 3000.0).abs() < 3.0, "credits={credits}");
        assert!(credits <= SPEED_CAP_MULT * 1000.0 + 1e-6, "credits bounded");
        // Effective bar: 1500 tok / (10 + 1000/150) eff-seconds = 90.0 tok/s.
        // The RAW bar would be 1500 / 12 = 125 — the old code let a 500 tok/s
        // spike inflate the denominator every slower machine is scored against.
        let bar = store.bar().unwrap();
        assert!((bar - 90.0).abs() < 0.01, "bar={bar}");
    }

    #[test]
    fn legacy_day_buckets_fall_back_to_raw_seconds() {
        // A ledger written before eff_seconds existed must still produce a
        // bar (from raw tokens/seconds), and new records blend on top.
        let dir = TempDir::new("ledger-legacy");
        let path = dir.file("ledger");
        let legacy = serde_json::json!({
            "owners": {},
            "days": {
                "2026-12-15": { "tokens": 1000, "seconds": 20.0 }
            }
        });
        std::fs::write(&path, serde_json::to_string(&legacy).unwrap()).unwrap();
        let store = LedgerStore::open(&path).unwrap();
        let bar = store.bar().unwrap();
        assert!((bar - 50.0).abs() < 0.01, "legacy bar={bar}");
        // A new job at 50 tok/s (no clamping): today contributes 500 tok /
        // 10 eff-seconds. Blended bar = 1500 / (20 + 10) = 50.
        store.record_job("alice", 500, 10.0, 50.0, None);
        let bar = store.bar().unwrap();
        assert!((bar - 50.0).abs() < 0.01, "blended bar={bar}");
    }

    #[test]
    fn per_owner_accumulation() {
        let store = temp_store("owners");
        store.record_job("seed", 500, 10.0, 50.0, None);
        store.record_job("alice", 1000, 20.0, 50.0, None);
        store.record_job("bob", 500, 5.0, 100.0, None);
        let alice = store.owner("alice").unwrap();
        let bob = store.owner("bob").unwrap();
        assert!(alice.credits > 0.0 && bob.credits > 0.0);
        assert_eq!(alice.jobs, 1);
        assert_eq!(bob.jobs, 1);
        // Bob at 2x bar earned twice per token on half the tokens: same credits.
        assert!((bob.credits - alice.credits).abs() < 1.0,
                "alice={} bob={}", alice.credits, bob.credits);
    }

    #[test]
    fn zero_tokens_or_bad_speed_earns_nothing() {
        let store = temp_store("zero");
        assert_eq!(store.record_job("alice", 0, 5.0, 20.0, None), 0.0);
        assert_eq!(store.record_job("alice", 100, 5.0, -1.0, None), 0.0);
        assert!(store.owner("alice").is_none());
    }

    #[test]
    fn reserve_locks_fraction_of_earned_credits() {
        let store = temp_store("reserve");
        store.record_job("seed", 500, 10.0, 50.0, None);
        // Seed job also locks its own reserve; check alice's entry specifically.
        store.record_job("alice", 1000, 20.0, 50.0, None);
        let alice = store.owner("alice").unwrap();
        // Default reserve 10% with 5% trial slice: owners lock
        // 1000 * 0.10 * 0.95 = 95.0; the 5.0 trial accrual funds onboarding.
        assert!((alice.locked - 95.0).abs() < 1.0, "locked={}", alice.locked);
        assert!((alice.spendable() - 905.0).abs() < 1.0, "spendable={}", alice.spendable());
        assert!(alice.spendable() < alice.credits);
    }

    #[test]
    fn reserve_ratio_env_override() {
        let config = config_from(&[("RELAY_RESERVE_RATIO", "0.5")]);
        assert!((config.reserve_ratio - 0.5).abs() < 0.001);
        let store = temp_store_with("reserve-env", config);
        assert!((store.reserve_ratio() - 0.5).abs() < 0.001);
        store.record_job("alice", 1000, 20.0, 50.0, None);
        let alice = store.owner("alice").unwrap();
        // 50% reserve, 5% trial slice: locked = 1000 * 0.5 * 0.95 = 475.
        assert!((alice.locked - 475.0).abs() < 1.0, "locked={}", alice.locked);
    }

    #[test]
    fn config_keeps_defaults_for_missing_or_bad_values() {
        assert_eq!(config_from(&[]), LedgerConfig::default());
        let bad = config_from(&[
            ("RELAY_RESERVE_RATIO", "1.5"),
            ("RELAY_SURPLUS_FRESHNESS_SECS", "0"),
            ("RELAY_SURPLUS_DEMAND_PCT", "-1"),
            ("RELAY_SURPLUS_UTIL_THRESHOLD", "2"),
            ("RELAY_MAX_SURPLUS_TPS", "abc"),
            ("RELAY_RESERVE_TRIAL_SLICE", "1"),
            ("RELAY_SURPLUS_TRIAL_CREDITS", "-5"),
        ]);
        assert_eq!(bad, LedgerConfig::default());
        let good = config_from(&[
            ("RELAY_SURPLUS_FRESHNESS_SECS", " 60 "),
            ("RELAY_SURPLUS_SUPPLY_PCT", "0.75"),
            ("RELAY_MAX_SURPLUS_DAILY", "10"),
        ]);
        assert_eq!(good.freshness_secs, 60.0);
        assert_eq!(good.supply_pct, 0.75);
        assert_eq!(good.max_surplus_daily, 10.0);
    }

    #[test]
    fn spendable_never_negative() {
        let store = temp_store("neg");
        let o = store.owner("nobody");
        assert!(o.is_none());
        // A zero-credit owner would have spendable() == 0, never negative.
        store.record_job("alice", 0, 5.0, 20.0, None);
        if let Some(a) = store.owner("alice") {
            assert!(a.spendable() >= 0.0);
        }
    }

    /// Every ledger mutation used to rewrite the file inline, on the
    /// worker socket loop. They now change memory only until a flush.
    #[test]
    fn mutations_stay_in_memory_until_flush() {
        let dir = TempDir::new("ledger-deferred");
        let path = dir.file("ledger");
        let store = LedgerStore::open(&path).unwrap();
        store.record_job("alice", 1000, 20.0, 50.0, None);
        store.record_model_stats("m", 1000, 20.0);
        store.record_consumption("bob", 1000);
        store.record_own_consumption("alice", 10);
        assert!(!path.exists(), "a mutation wrote the ledger file inline");
        store.flush().unwrap();
        store.flush().unwrap();
        assert_eq!(store.disk_writes(), 1);
        let reopened = LedgerStore::open(&path).unwrap();
        assert!(reopened.owner("alice").is_some());
        assert_eq!(reopened.consumption_30d("bob"), 1000);
        drop(reopened);
    }

    // A ledger cut short by a power cut used to stop relayd from starting.
    // It now falls back to the copy kept by the previous write.
    #[test]
    fn a_corrupt_ledger_opens_from_its_backup() {
        let dir = TempDir::new("ledger-backup");
        let path = dir.file("ledger");
        let store = LedgerStore::open(&path).unwrap();
        store.record_job("alice", 1000, 20.0, 50.0, None);
        store.flush().unwrap();
        store.record_job("bob", 1000, 20.0, 50.0, None);
        store.flush().unwrap();
        drop(store);
        fs::write(&path, b"").unwrap();
        let store = LedgerStore::open(&path).expect("the backup must be used");
        assert!(store.owner("alice").is_some(), "the backup holds alice");
        assert!(store.owner("bob").is_none(), "bob came after the backup");

        // With no good copy left, the ledger refuses to open.
        fs::write(&path, b"{").unwrap();
        fs::write(crate::persist::backup_path(&path), b"{").unwrap();
        assert!(LedgerStore::open(&path).is_err());
    }

    // A ledger that could not be saved used to fail with no log line, so a
    // restart lost every credit earned since. The failure is now recorded
    // (and logged by crate::persist), and the credits are written once the
    // directory can be written again.
    #[test]
    fn a_ledger_that_cannot_be_saved_is_reported_and_saved_later() {
        let dir = TempDir::new("ledger-unwritable");
        let blocker = dir.path().join("blocker");
        fs::write(&blocker, b"").unwrap();
        let path = blocker.join("ledger.json");
        let store = LedgerStore::open(&path).unwrap();
        store.record_job("alice", 1000, 20.0, 50.0, None);
        assert!(store.flush().is_err());
        assert!(crate::persist::failing_files().contains(&path), "the failed save must be recorded");
        fs::remove_file(&blocker).unwrap();
        store.flush().expect("the next flush retries the save");
        assert!(!crate::persist::failing_files().contains(&path));
        drop(store);
        let reopened = LedgerStore::open(&path).unwrap();
        assert!(reopened.owner("alice").unwrap().credits > 0.0, "credits lost");
        drop(reopened);
    }

    #[test]
    fn persistence_roundtrip() {
        let dir = TempDir::new("ledger-persist");
        let path = dir.file("ledger");
        {
            let store = LedgerStore::open(&path).unwrap();
            store.record_job("alice", 1000, 20.0, 50.0, None);
        }
        let store = LedgerStore::open(&path).unwrap();
        let alice = store.owner("alice").unwrap();
        assert!(alice.credits > 0.0, "credits lost across reload");
        assert!(store.bar().is_some());
    }

    #[test]
    fn contribution_sum_accumulates_per_owner() {
        let store = temp_store("contrib");
        store.record_job("seed", 500, 10.0, 50.0, None);
        store.record_job("alice", 1000, 20.0, 50.0, None);
        store.record_job("alice", 500, 10.0, 50.0, None);
        store.record_job("bob", 300, 6.0, 50.0, None);
        assert_eq!(store.contribution_30d("alice"), 1500);
        assert_eq!(store.contribution_30d("bob"), 300);
        assert_eq!(store.contribution_30d("nobody"), 0);
        let seconds = store.contribution_seconds_30d("alice");
        assert!((seconds - 30.0).abs() < 0.01, "seconds={seconds}");
    }

    #[test]
    fn freshness_true_after_contribution() {
        let store = temp_store("fresh");
        store.record_job("alice", 100, 5.0, 20.0, None);
        assert!(store.is_fresh("alice"));
        assert!(store.since_last_contribution("alice") < 60.0);
    }

    #[test]
    fn freshness_false_for_unknown_owner() {
        let store = temp_store("freshless");
        assert!(!store.is_fresh("never-heard-of-me"));
        assert_eq!(store.since_last_contribution("never-heard-of-me"), f64::MAX);
    }

    #[test]
    fn freshness_expiry_after_window() {
        // A one-second window so the expiry is observable.
        let store = temp_store_with("fresh-window",
            LedgerConfig { freshness_secs: 1.0, ..LedgerConfig::default() });
        assert!((store.freshness_secs() - 1.0).abs() < 0.001);
        store.record_job("alice", 100, 5.0, 20.0, None);
        assert!(store.is_fresh("alice"));
        std::thread::sleep(std::time::Duration::from_millis(1200));
        assert!(!store.is_fresh("alice"), "rights must expire after the window");
    }

    #[test]
    fn owner_day_buckets_persist_across_reload() {
        let dir = TempDir::new("ledger-ownerdays");
        let path = dir.file("ledger");
        {
            let store = LedgerStore::open(&path).unwrap();
            store.record_job("alice", 700, 14.0, 50.0, None);
        }
        let store = LedgerStore::open(&path).unwrap();
        assert_eq!(store.contribution_30d("alice"), 700);
        assert!(store.is_fresh("alice"));
    }
    #[test]
    fn consumption_sums_per_owner() {
        let store = temp_store("consume");
        store.record_consumption("alice", 1000);
        store.record_consumption("alice", 500);
        store.record_consumption("bob", 200);
        assert_eq!(store.consumption_30d("alice"), 1500);
        assert_eq!(store.consumption_30d("bob"), 200);
        assert_eq!(store.consumption_30d("nobody"), 0);
    }

    #[test]
    fn own_and_other_consumption_tracked_separately() {
        let store = temp_store("ownsplit");
        // Two buckets, never overlapping: record_consumption = other-server,
        // record_own_consumption = own-server.
        store.record_consumption("alice", 1000);
        store.record_own_consumption("alice", 400);
        assert_eq!(store.consumption_30d("alice"), 1000);
        assert_eq!(store.own_consumption_30d("alice"), 400);
        assert_eq!(store.other_consumption_30d("alice"), 1000);
        // Unknown owner: all zeros, never panics.
        assert_eq!(store.own_consumption_30d("nobody"), 0);
        assert_eq!(store.other_consumption_30d("nobody"), 0);
    }

    #[test]
    fn own_consumption_does_not_gate_surplus_allowance() {
        let store = temp_store("owngate");
        // Heavy consumption on OWN servers only + contribution: the demand
        // side of the dual bound counts OTHER-server consumption only, so
        // own-server usage neither inflates nor restricts the allowance.
        store.record_own_consumption("alice", 100_000);
        store.record_job("alice", 600, 12.0, 50.0, None);
        let allowance = store.surplus_allowance("alice");
        assert!(allowance.abs() < 0.01,
            "own-server consumption must not feed the demand cap, got {allowance}");
        // Once she consumes on OTHER servers, the demand side activates.
        // (The request path records own-server usage ONLY in the own
        // bucket; record_consumption is the other-server bucket.)
        store.record_consumption("alice", 3600);
        assert_eq!(store.other_consumption_30d("alice"), 3600);
        assert_eq!(store.own_consumption_30d("alice"), 100_000);
        assert!(store.surplus_allowance("alice") > 0.0);
    }

    #[test]
    fn zero_tokens_consumption_is_noop() {
        let store = temp_store("consume0");
        store.record_consumption("alice", 0);
        assert_eq!(store.consumption_30d("alice"), 0);
    }

    #[test]
    fn dual_bound_allowance_takes_the_min() {
        let store = temp_store("dual");
        // Demand side: 3000 tokens consumed / 30 days = 100/day avg.
        // Supply side: 600 tokens contributed / 30 = 20/day avg.
        // demand_cap = 0.25 * 100 = 25; supply_cap = 0.50 * 20 = 10 -> min 10.
        store.record_consumption("alice", 3000);
        store.record_job("alice", 600, 12.0, 50.0, None);
        let allowance = store.surplus_allowance("alice");
        assert!((allowance - 10.0).abs() < 0.01, "allowance={allowance}");
    }

    #[test]
    fn dual_bound_supply_caps_stale_demand() {
        let store = temp_store("stale");
        // Heavy past consumption, no current contribution: supply cap = 0.
        store.record_consumption("ghost", 100_000);
        let allowance = store.surplus_allowance("ghost");
        assert!(allowance.abs() < 0.01, "allowance={allowance}");
        assert!(!store.surplus_eligibility("ghost").fresh);
    }

    #[test]
    fn new_owner_has_zero_allowance() {
        let store = temp_store("newbie");
        let verdict = store.surplus_eligibility("brand-new");
        assert!(verdict.allowance.abs() < 0.01);
        assert!(!verdict.fresh);
    }

    #[test]
    fn pure_contributor_without_consumption_has_zero_allowance() {
        // Dual bound: demand cap is 0 when the owner never consumed, so the
        // allowance is 0 even with contribution history. This is the spec's
        // "new owner must earn first" behavior — documented, not a bug.
        let store = temp_store("earner");
        store.record_job("contributor", 1000, 20.0, 50.0, None);
        assert!(store.is_fresh("contributor"));
        assert!(store.surplus_allowance("contributor").abs() < 0.01);
    }

    #[test]
    fn contributing_both_sides_unlocks_allowance() {
        let store = temp_store("both");
        // Consumption + contribution both present: dual-bound min is > 0.
        store.record_consumption("alice", 3000);
        store.record_job("alice", 600, 12.0, 50.0, None);
        assert!(store.is_fresh("alice"));
        assert!(store.surplus_allowance("alice") > 0.0);
        let verdict = store.surplus_eligibility("alice");
        assert!(verdict.fresh && verdict.allowance > 0.0);
    }
    #[test]
    fn surplus_draw_records_and_caps_daily() {
        let store = temp_store("draw");
        // Seed generated capacity via contribution (also the solvency backing).
        store.record_job("alice", 60_000, 1200.0, 50.0, None);
        assert!(store.surplus_draw("alice", 400).is_ok());
        assert!((store.surplus_drawn_today("alice") - 400.0).abs() < 0.01);
        // Draw up to the daily cap (50000 default): 49600 more is fine.
        assert!(store.surplus_draw("alice", 49_600).is_ok());
        // One more token breaches the daily cap.
        assert_eq!(store.surplus_draw("alice", 1), Err("surplus_daily_cap"));
        let (drawn, generated) = store.solvency();
        assert!((drawn - 50_000.0).abs() < 0.01);
        assert!((generated - 60_000.0).abs() < 0.01);
    }

    #[test]
    fn solvency_invariant_refers_unbacked_draws() {
        let store = temp_store("solvency");
        // No contribution: generated = 0, any draw breaches the invariant.
        assert_eq!(store.surplus_draw("ghost", 10), Err("surplus_unavailable"));
        // After contributing 100 tokens, draws up to 100 are backed.
        store.record_job("alice", 100, 2.0, 50.0, None);
        assert!(store.surplus_draw("alice", 100).is_ok());
        assert_eq!(store.surplus_draw("alice", 1), Err("surplus_unavailable"));
    }

    #[test]
    fn zero_token_draw_is_noop() {
        let store = temp_store("draw0");
        assert!(store.surplus_draw("alice", 0).is_ok());
        assert_eq!(store.surplus_drawn_today("alice"), 0.0);
    }
    #[test]
    fn trial_grant_is_one_time_per_owner() {
        // Fund the trial pool via earnings (trial slice accrues).
        let store = temp_store("trial");
        store.record_job("seed", 100_000, 2000.0, 50.0, None);
        assert!(store.trial_pool() > 0.0);
        let grant = store.claim_trial("newbie").unwrap();
        assert!((grant - 500.0).abs() < 0.01, "grant={grant}");
        let newbie = store.owner("newbie").unwrap();
        assert!((newbie.credits - 500.0).abs() < 0.01);
        assert!(store.trial_claimed("newbie"));
        // Second claim refused (anti-churn).
        assert_eq!(store.claim_trial("newbie"), Err("trial_already_claimed"));
    }

    #[test]
    fn trial_pool_carved_from_reserve_slice() {
        let store = temp_store("trial-slice");
        // Default reserve 10%, trial slice 5%: of 1000 earned credits,
        // owners lock 1000 * 0.10 * 0.95 = 95.0; trial pool gets 1000 *
        // 0.10 * 0.05 = 5.0.
        store.record_job("alice", 1000, 20.0, 50.0, None);
        let alice = store.owner("alice").unwrap();
        assert!((alice.locked - 95.0).abs() < 0.5, "locked={}", alice.locked);
        assert!((store.trial_pool() - 5.0).abs() < 0.5, "pool={}", store.trial_pool());
    }

    #[test]
    fn trial_claim_refused_when_pool_empty() {
        let store = temp_store("trial-empty");
        // No earnings: pool is empty.
        assert_eq!(store.claim_trial("newbie"), Err("trial_pool_empty"));
        assert!(!store.trial_claimed("newbie"));
    }

    #[test]
    fn trial_credits_not_reserve_locked() {
        let store = temp_store("trial-lock");
        store.record_job("seed", 100_000, 2000.0, 50.0, None);
        store.claim_trial("newbie").unwrap();
        let newbie = store.owner("newbie").unwrap();
        // Trial grant is spendable in full (no reserve lock on grants).
        assert!(newbie.locked.abs() < 0.01, "locked={}", newbie.locked);
        assert!((newbie.spendable() - 500.0).abs() < 0.01);
    }

    // --- Multi-model credit normalization (Dec 20 2026) ------------------

    /// Seed `count` jobs of a model at `speed` tok/s: each job is
    /// `tokens` tokens taking `tokens / speed` seconds.
    fn seed_model(store: &LedgerStore, model: &str, count: u64, tokens: u64, speed: f64) {
        for _ in 0..count {
            store.record_model_stats(model, tokens, tokens as f64 / speed);
        }
    }

    #[test]
    fn normalization_ratio_no_data_is_one() {
        // No model data at all: every ratio is a no-op (system behaves
        // exactly as before this feature).
        let store = temp_store("norm-nodata");
        assert_eq!(store.normalization_ratio("any-model"), 1.0);
        assert_eq!(store.normalization_ratio(""), 1.0);
        // Baseline itself is always 1.0 even with data.
        seed_model(&store, store.baseline_model(), 10, 100, 100.0);
        assert_eq!(store.normalization_ratio(store.baseline_model()), 1.0);
    }

    #[test]
    fn normalization_ratio_doug_example() {
        // Doug's exact example: baseline avg 100 tok/s, XL avg 80 tok/s ->
        // ratio = 100/80 = 1.25. An XL job at par earns what an XS job at
        // par earns.
        let store = temp_store("norm-doug");
        seed_model(&store, store.baseline_model(), 10, 1000, 100.0);
        seed_model(&store, "xl-model", 10, 1000, 80.0);
        let ratio = store.normalization_ratio("xl-model");
        assert!((ratio - 1.25).abs() < 1e-9, "ratio={ratio}");
    }

    #[test]
    fn normalization_ratio_min_samples_guard() {
        // Below MIN_MODEL_SAMPLES jobs in the window, a model's average is
        // not trusted: ratio stays 1.0 even with a wildly different speed.
        let store = temp_store("norm-min");
        seed_model(&store, store.baseline_model(), 10, 1000, 100.0);
        seed_model(&store, "xl-model", MIN_MODEL_SAMPLES - 1, 1000, 80.0);
        assert_eq!(store.normalization_ratio("xl-model"), 1.0);
        // At the threshold it activates.
        store.record_model_stats("xl-model", 1000, 12.5);
        let ratio = store.normalization_ratio("xl-model");
        assert!((ratio - 1.25).abs() < 1e-9, "ratio={ratio}");
    }

    #[test]
    fn normalization_ratio_clamp_bounds() {
        // Runaway ratios clamp to [0.25, 4.0]. A model SLOWER than the
        // baseline gets ratio > 1 (baseline_avg / model_avg): 10x slower ->
        // 10.0, clamped to 4.0. A model FASTER than the baseline gets ratio
        // < 1: 100x faster -> 0.01, clamped to 0.25.
        let store = temp_store("norm-clamp");
        seed_model(&store, store.baseline_model(), 10, 1000, 100.0);
        seed_model(&store, "slow-model", 10, 1000, 10.0); // 10x slower
        assert!((store.normalization_ratio("slow-model") - MAX_NORMALIZATION_RATIO).abs() < 1e-9);
        seed_model(&store, "fast-model", 10, 1000, 10_000.0); // 100x faster
        assert!((store.normalization_ratio("fast-model") - MIN_NORMALIZATION_RATIO).abs() < 1e-9);
    }

    #[test]
    fn normalization_ratio_baseline_without_data_is_one() {
        // Model has data but the baseline does not: ratio stays 1.0 (the
        // system is a no-op until baseline data exists).
        let store = temp_store("norm-nobase");
        seed_model(&store, "xl-model", 10, 1000, 80.0);
        assert_eq!(store.normalization_ratio("xl-model"), 1.0);
    }

    #[test]
    fn model_stats_record_and_average() {
        let store = temp_store("model-avg");
        // 3 jobs: 1000 tok in 10s (100), 500 tok in 5s (100) => avg 100.
        store.record_model_stats("m", 1000, 10.0);
        store.record_model_stats("m", 500, 5.0);
        let avg = store.model_avg_speed("m").unwrap();
        assert!((avg - 100.0).abs() < 1e-9, "avg={avg}");
        // Degenerate inputs are rejected (same guard as credits).
        store.record_model_stats("m", 0, 5.0);
        store.record_model_stats("m", 100, 0.0);
        store.record_model_stats("m", 100, -1.0);
        store.record_model_stats("", 100, 5.0);
        let avg2 = store.model_avg_speed("m").unwrap();
        assert!((avg2 - 100.0).abs() < 1e-9, "guards must not pollute: avg={avg2}");
        assert!(store.model_avg_speed("unknown").is_none());
    }

    #[test]
    fn model_stats_persist_across_reload() {
        let dir = TempDir::new("ledger-modeldays");
        let path = dir.file("ledger");
        {
            let store = LedgerStore::open(&path).unwrap();
            seed_model(&store, "m", 6, 1000, 80.0);
            seed_model(&store, store.baseline_model(), 6, 1000, 100.0);
        }
        let store = LedgerStore::open(&path).unwrap();
        let avg = store.model_avg_speed("m").unwrap();
        assert!((avg - 80.0).abs() < 1e-9, "avg={avg}");
        let ratio = store.normalization_ratio("m");
        assert!((ratio - 1.25).abs() < 1e-9, "ratio={ratio}");
    }

    #[test]
    fn old_ledger_without_model_days_opens_fine() {
        // A ledger written before model_days existed must open (serde
        // default = empty map) and behave as a no-op.
        let dir = TempDir::new("ledger-oldmodel");
        let path = dir.file("ledger");
        let legacy = serde_json::json!({
            "owners": {},
            "days": { "2026-12-15": { "tokens": 1000, "seconds": 20.0 } }
        });
        std::fs::write(&path, serde_json::to_string(&legacy).unwrap()).unwrap();
        let store = LedgerStore::open(&path).unwrap();
        assert!(store.model_avg_speed("anything").is_none());
        assert_eq!(store.normalization_ratio("anything"), 1.0);
        assert!(store.models_snapshot().is_empty());
    }

    #[test]
    fn credit_value_matches_record_job_on_normalized_speed() {
        // Parity: for identical inputs, credit_value == record_job credits.
        // With normalization applied upstream (s_adj), both pricing paths
        // must agree — Doug's example: XL at 80 tok/s raw, ratio 1.25, bar
        // 100 => s_adj = 100 => 1.0 credit/token (raw would be 0.8).
        let store = temp_store("norm-parity");
        seed_model(&store, store.baseline_model(), 10, 1000, 100.0);
        seed_model(&store, "xl-model", 10, 1000, 80.0);
        let ratio = store.normalization_ratio("xl-model");
        assert!((ratio - 1.25).abs() < 1e-9);
        // Seed the bar at 100 (baseline-equivalent space).
        store.record_job("seed", 500, 5.0, 100.0, None);
        let s_adj = 80.0 * ratio; // = 100.0: XL at par for its model.
        assert!((s_adj - 100.0).abs() < 1e-9);
        let credits = store.record_job("alice", 1000, 12.5, s_adj, None);
        assert!((credits - 1000.0).abs() < 1.0, "credits={credits}");
        // Pure valuation agrees exactly.
        let value = store.credit_value(1000, s_adj);
        assert!((value - credits).abs() < 1e-6, "value={value} credits={credits}");
    }

    #[test]
    fn bar_lives_in_normalized_space() {
        // When a normalized-speed job lands, the bar's eff_seconds is built
        // from the ADJUSTED speed: numerator and denominator stay in
        // baseline-equivalent units (Doug's Dec 19 apples-to-apples rule).
        let store = temp_store("norm-bar");
        seed_model(&store, store.baseline_model(), 10, 1000, 100.0);
        seed_model(&store, "xl-model", 10, 1000, 80.0);
        let ratio = store.normalization_ratio("xl-model");
        // Seed the bar at 100.
        store.record_job("seed", 500, 5.0, 100.0, None);
        // XL job: 1000 raw tokens in 12.5s (80 tok/s raw), s_adj = 100.
        let s_adj = 80.0 * ratio;
        store.record_job("alice", 1000, 12.5, s_adj, None);
        // Bar: 1500 tok / (5 + 10) eff-seconds = 100 — the bar did NOT move
        // toward the raw 80 tok/s speed.
        let bar = store.bar().unwrap();
        assert!((bar - 100.0).abs() < 0.01, "bar={bar}");
    }

    #[test]
    fn models_snapshot_reports_window_stats() {
        let store = temp_store("norm-snapshot");
        seed_model(&store, store.baseline_model(), 6, 1000, 100.0);
        seed_model(&store, "xl-model", 6, 1000, 80.0);
        let snapshot = store.models_snapshot();
        assert_eq!(snapshot.len(), 2);
        // Sorted by model id: baseline (qwen...) sorts before "xl-model".
        let (baseline_id, baseline) = &snapshot[0];
        assert_eq!(baseline_id, store.baseline_model());
        assert_eq!(baseline["jobs"], 6);
        assert_eq!(baseline["tokens"], 6000);
        assert!((baseline["avg_tok_s"].as_f64().unwrap() - 100.0).abs() < 1e-9);
        assert!(baseline["is_baseline"].as_bool().unwrap());
        let (_, xl) = &snapshot[1];
        assert_eq!(xl["jobs"], 6);
        assert!((xl["avg_tok_s"].as_f64().unwrap() - 80.0).abs() < 1e-9);
        assert!((xl["credit_ratio"].as_f64().unwrap() - 1.25).abs() < 1e-9);
        assert!(!xl["is_baseline"].as_bool().unwrap());
    }

    #[test]
    fn baseline_model_env_override() {
        let store = temp_store_with("baseline-env",
            config_from(&[("RELAY_BASELINE_MODEL", "custom-baseline")]));
        assert_eq!(store.baseline_model(), "custom-baseline");
        // An empty value falls back to the default, never disables
        // normalization.
        assert_eq!(config_from(&[("RELAY_BASELINE_MODEL", "  ")]).baseline_model,
                   DEFAULT_BASELINE_MODEL);
    }

    /// Fill both consumption maps for `owner` with one bucket per day for
    /// `ages` days ago, the way months of daily use would leave them (ST-14).
    fn seed_consumption_history(store: &LedgerStore, owner: &str, ages: std::ops::Range<u64>) {
        let mut inner = store.lock();
        let data = &mut inner.data;
        for age in ages {
            let day = day_key(now() - age as f64 * 86400.0);
            for map in [&mut data.consumption_days, &mut data.own_consumption_days] {
                map.entry(owner.to_string()).or_default().entry(day.clone()).or_default().tokens = 1;
            }
        }
    }

    fn oldest_kept_day() -> String {
        day_key(now() - (KEEP_DAYS as f64 - 1.0) * 86400.0)
    }

    /// Consumption buckets older than KEEP_DAYS are dropped when a new day
    /// bucket is recorded, so the ledger file does not grow forever (ST-14).
    #[test]
    fn consumption_history_is_trimmed_to_keep_days_on_record() {
        let store = temp_store("consumption-trim");
        seed_consumption_history(&store, "alice", 1..200);
        // An owner who stopped using the relay is trimmed too.
        seed_consumption_history(&store, "gone", 100..200);
        store.record_consumption("alice", 5);
        store.record_own_consumption("alice", 7);
        let today = day_key(now());
        let oldest = oldest_kept_day();
        let inner = store.lock();
        for map in [&inner.data.consumption_days, &inner.data.own_consumption_days] {
            let days = &map["alice"];
            assert!(days.len() <= KEEP_DAYS, "kept {} days", days.len());
            assert!(days.keys().all(|d| d.as_str() >= oldest.as_str()));
            assert!(days[&today].tokens >= 5, "today's bucket survives");
            assert!(!map.contains_key("gone"), "fully expired owner removed");
        }
        drop(inner);
        // Readers still see the whole 30-day window.
        assert_eq!(store.consumption_30d("alice"), 5 + 29);
        assert_eq!(store.own_consumption_30d("alice"), 7 + 29);
    }

    /// A ledger saved before the trim existed is cleaned up on open (ST-14).
    #[test]
    fn consumption_history_is_trimmed_on_open() {
        let dir = TempDir::new("ledger-test-consumption-open");
        let path = dir.file("ledger");
        let store = LedgerStore::open(&path).unwrap();
        seed_consumption_history(&store, "alice", 0..200);
        store.file.mark_dirty();
        store.flush().unwrap();
        drop(store);

        let reopened = LedgerStore::open(&path).unwrap();
        let oldest = oldest_kept_day();
        {
            let inner = reopened.lock();
            for map in [&inner.data.consumption_days, &inner.data.own_consumption_days] {
                let days = &map["alice"];
                assert_eq!(days.len(), KEEP_DAYS);
                assert!(days.keys().all(|d| d.as_str() >= oldest.as_str()));
            }
        }
        assert_eq!(reopened.consumption_30d("alice"), 30);
        drop(reopened);
    }
}


