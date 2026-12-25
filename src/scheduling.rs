use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, Notify};

use base64::{engine::general_purpose::STANDARD, Engine as _};

use crate::protocol::{
    BENCHMARK_TOKENS, MAX_FRAME, OWNER_SAMPLES, RelayError, SPEED_FASTEST, ServerFrame,
    WorkerFrame,
};
use crate::comms;
use crate::routing::{matching_prefix, same_scope, WorkerRecord};
use crate::ledger::{effective_speed, LedgerStore, MIN_CREDIT_TPS, SPEED_CAP_MULT};
use crate::usage::UsageStore;
use crate::abuse::AbuseMonitor;
use crate::availability::AvailabilityStore;
use crate::exchange::ExchangeStore;
use crate::worker_state::{Retained, WorkerStateStore};

pub const WAIT: Duration = Duration::from_secs(20);
pub const REISSUE_WAIT: Duration = Duration::from_secs(8);
pub const JOB: Duration = Duration::from_secs(600);
/// Bad-worker detection: consecutive failures that trigger suspension.
pub const BAD_STRIKES: u32 = 3;
/// Worker "timeout" errors in a row that start counting as strikes. One is
/// tolerated as a long prefill; a second in a row looks like a wedged
/// backend, so it strikes for itself and for the first one.
pub const TIMEOUT_STRIKES: u32 = 2;
/// How long a bad worker is suspended (out of routing) after BAD_STRIKES
/// consecutive failures. Decays automatically; one healthy job clears strikes.
pub const SUSPEND_SECS: u64 = 300;
/// Exponential backoff ceiling: repeated suspensions grow 300s -> 900s ->
/// 2700s -> ... capped here (1 hour). A healthy job or an explicit
/// un-pause resets the ladder to the base 300s.
pub const SUSPEND_MAX_SECS: u64 = 3600;
/// Successive suspensions multiply by this.
pub const SUSPEND_FACTOR: u64 = 3;
/// How long a strike keeps a worker behind clean workers in the routing
/// order: 7 days. Routing strikes are sticky on purpose, to keep the
/// network healthy. Successes do not wear them off; only this long expiry,
/// a dashboard un-pause, or a clean registration benchmark clears them.
/// They are separate from `failures`, the run of failures in a row that
/// drives suspension, which a real answer still resets as on main.
pub const STRIKE_EXPIRY_SECS: u64 = 7 * 24 * 60 * 60;
/// Most strike times a worker keeps for the routing order (the oldest is
/// dropped past this).
pub const RANK_STRIKES_KEPT: usize = 16;
/// Reap leases whose worker has not reported anything for this long, so a
/// wedged job cannot pin a worker's slot forever. Every Headers, Chunk and
/// Stats frame restarts the clock, so a long answer that keeps streaming
/// is never cut off by it.
pub const LEASE_REAP: Duration = Duration::from_secs(315);
/// Reap any lease older than this, even one that is still streaming: a
/// backend that never stops generating must not hold a slot forever.
pub const LEASE_MAX: Duration = Duration::from_secs(3600);
pub const BENCHMARK: Duration = Duration::from_secs(90);
/// How many of a worker's models the registration benchmark tries.
pub const BENCHMARK_MODELS: usize = 3;
/// A benchmark job in flight: its lease and the channel its answer comes on.
type BenchmarkJob = (Arc<Lease>, mpsc::Receiver<Downstream>);
/// Vision probes are tiny; a backend that cannot take them answers fast.
pub const PROBE: Duration = Duration::from_secs(60);
/// How often models with no vision answer yet are probed again.
pub const VISION_RETRY: Duration = Duration::from_secs(60);
/// Longest wait between retry probes of one model. Each retry of a model
/// that still gave no answer waits twice as long as the one before
/// (60s, 120s, 240s, ...) up to this, so a model that never fits in memory
/// does not load and evict the serving model every minute.
pub const VISION_RETRY_MAX_SECS: u64 = 3600;
/// Vision probes in flight at once per worker: each is an image chat that
/// can make the backend load another model.
pub const VISION_PROBES_AT_ONCE: usize = 2;
pub const MAX_WAITING: usize = 128;
pub const MAX_WORKERS: usize = 128;
/// Most cache keys the hub remembers a dashboard client number for. Every
/// conversation brings a new key, so the least recently used one is dropped
/// past this; a dropped key gets a fresh number if it comes back.
pub const MAX_CLIENT_KEYS: usize = 4096;
pub const CHANNEL_CAPACITY: usize = 64;
/// How long one answer item waits for room in a client's full channel
/// before the client counts as too slow. Main waited this long on the
/// worker's frame loop; the wait now runs on its own task (see
/// RelayCore::forward), so a client that pauses reading for a moment
/// still gets its whole answer and the worker's other jobs never wait.
pub const CLIENT_GRACE: Duration = Duration::from_secs(2);
/// Most answer bytes held for one client while its channel is full.
pub const CLIENT_BACKLOG_CAP: usize = 8 * 1024 * 1024;
pub const MAX_SPEED: f64 = 100_000.0;
/// Prefix-match records older than this score zero (bounded retention).
pub const RECORD_TTL: f64 = 30.0 * 60.0;
/// Cap on response bytes accumulated per lease for reply assembly.
pub const REPLY_CAP: usize = 1024 * 1024;
/// Error-hold cap: how much of an HTTP error body (status >= 400) the hub
/// holds back while it decides whether the worker or the caller is at
/// fault. Error bodies are small; a bigger one is released to the client
/// as is and judged by its status alone.
pub const ERROR_HOLD_CAP: usize = 64 * 1024;

/// Phrases in a 4xx error body that mean the worker's backend failed, not
/// that the request was bad. llama.cpp reports a CUDA out-of-memory as a
/// 400 "invalid_request_error" (live bug, Dec 24 2026), so the status alone
/// cannot tell the two apart. Matched case-insensitively.
const WORKER_FAULT_MARKERS: &[&str] = &[
    "out of memory", "cuda", "cublas", "cudnn", "failed to allocate",
    "unable to allocate", "model is loading", "loading model", "no slots",
    "ggml", "device-side assert", "kv cache",
    // Ollama, when the llama.cpp process under it died.
    "llama runner",
    // Metal on Apple GPUs ("kIOGPUCommandBufferCallbackErrorOutOfMemory",
    // "Insufficient Memory").
    "outofmemory", "insufficient memory",
];

/// Who an HTTP error a worker relayed from its backend is down to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// The worker's backend failed: strike it and fail the job over.
    Worker,
    /// Anything else: pass the answer to the caller untouched, with no
    /// strike. That includes a plain 500, because llama-server answers a
    /// bad conversation (a Jinja template error such as "Conversation
    /// roles must alternate") with one, and 501, which means the backend
    /// does not support what was asked.
    Caller,
}

/// Judge an HTTP error a worker relayed from its backend.
/// - Worker: 408, 429, 502, 503 or 504 (the backend is down, overloaded
///   or did not answer in time), or any 4xx or 5xx whose body names a
///   resource failure (see WORKER_FAULT_MARKERS: CUDA or Metal out of
///   memory, a crashed runner).
/// - Caller: everything else, a plain 500 and 501 included, and every
///   other 4xx (a plain 400 invalid request, 401, 404, 413, 422).
pub fn judge_error(status: u16, body: &[u8]) -> Fault {
    if !(400..=599).contains(&status) {
        return Fault::Caller;
    }
    if matches!(status, 408 | 429 | 502 | 503 | 504) {
        return Fault::Worker;
    }
    let text = String::from_utf8_lossy(body).to_ascii_lowercase();
    if WORKER_FAULT_MARKERS.iter().any(|marker| text.contains(marker)) {
        return Fault::Worker;
    }
    Fault::Caller
}

/// True when an HTTP error a worker relayed from its backend is certainly
/// the worker's fault (see judge_error).
pub fn is_worker_fault(status: u16, body: &[u8]) -> bool {
    judge_error(status, body) == Fault::Worker
}

/// True for the statuses a backend uses to refuse a vision probe because
/// the model takes no images: 400, 404, 415 or 422. The body still has to
/// pass is_worker_fault (a CUDA out-of-memory is also a 400). Any other
/// status, 401 and 403 included, refuses text requests too, so it says
/// nothing about vision.
fn refuses_images(status: u16) -> bool {
    matches!(status, 400 | 404 | 415 | 422)
}

// --- Contribution / exchange system (design Dec 21 2026, earned-credit priority) --
// Earned Credits are a PERMANENT owned balance (they never expire) and a
// currency: using the network spends them (reserve/settle as today). The
// single canonical number is `earned_credits()` = exchange balance +
// contribution spendable (design D5). Under contention, credit holders are
// never queued behind members without credits: credit holders claim capacity
// first (proportional to earned balance — equal balances share 50/50), and
// the general class splits the remaining capacity by contribution weight
// (availability score) with unused shares redistributed. When all slots are
// busy with general work and a credit holder arrives, the most recently
// started general job is bumped (503 preempted). See crate::availability,
// crate::exchange, crate::abuse.

/// How often the availability ticker folds worker eligibility + verified
/// throughput into the rolling availability score. A worker's score accrues
/// while it is eligible (connected, unpaused, not suspended); offline and
/// paused time earns nothing.
pub const AVAIL_TICK: Duration = Duration::from_secs(15);
/// Credit estimate used to reserve before a credit-based request starts, when
/// the caller did not send max_tokens. Reconciled against actual usage on
/// completion (spec: reserve estimated credit, then reconcile).
pub const CREDIT_ESTIMATE_DEFAULT: f64 = 512.0;
/// Upper bound on the max_tokens used for a credit reservation estimate, so a
/// request cannot reserve an absurd hold.
pub const CREDIT_ESTIMATE_MAX_TOKENS: u64 = 4096;

/// Per-worker earned-credit bump cooldown (seconds): at most one bump
/// preemption per worker per window, so a saturated network cannot thrash.
/// Overridable via the `PREEMPT_COOLDOWN_SECS` env var.
pub const PREEMPT_COOLDOWN_SECS: f64 = 30.0;

/// The configured bump-preemption cooldown in milliseconds, read from
/// `PREEMPT_COOLDOWN_SECS` when set (invalid values fall back to the default).
fn preempt_cooldown_ms() -> u64 {
    std::env::var("PREEMPT_COOLDOWN_SECS")
        .ok()
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|value| value.is_finite() && *value >= 0.0)
        .map(|value| (value * 1000.0) as u64)
        .unwrap_or((PREEMPT_COOLDOWN_SECS * 1000.0) as u64)
}

/// Owner-affinity window (seconds, Dec 23 2026): after the machine owner's
/// own request uses one of their workers, guest and borrowed traffic is kept
/// OFF that worker for this window so it cannot destroy the owner's warm KV
/// prefix cache between queries (the owner's own requests are always
/// eligible). Overridable via the `RELAY_OWNER_AFFINITY_SECS` env var.
pub const OWNER_AFFINITY_SECS: f64 = 600.0;

/// The configured owner-affinity window in milliseconds, read from
/// `RELAY_OWNER_AFFINITY_SECS` once, when the core is built (invalid values fall back
/// to the default).
fn owner_affinity_ms() -> u64 {
    std::env::var("RELAY_OWNER_AFFINITY_SECS")
        .ok()
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|value| value.is_finite() && *value >= 0.0)
        .map(|value| (value * 1000.0) as u64)
        .unwrap_or((OWNER_AFFINITY_SECS * 1000.0) as u64)
}

/// Preemption slot-hold (seconds, Dec 23 2026): when an owner-recall
/// preemption frees a slot, the freed slot is held for the preempting
/// session for this window — the queued waiters woken by notify_waiters
/// cannot steal it before the preemptor re-acquires the core lock and
/// re-scans. Overridable via the `RELAY_PREEMPT_HOLD_SECS` env var.
pub const PREEMPT_HOLD_SECS: f64 = 5.0;

/// The configured preemption slot-hold in milliseconds, read from
/// `RELAY_PREEMPT_HOLD_SECS` once, when the core is built (invalid values fall back
/// to the default).
fn preempt_hold_ms() -> u64 {
    std::env::var("RELAY_PREEMPT_HOLD_SECS")
        .ok()
        .and_then(|value| value.trim().parse::<f64>().ok())
        .filter(|value| value.is_finite() && *value >= 0.0)
        .map(|value| (value * 1000.0) as u64)
        .unwrap_or((PREEMPT_HOLD_SECS * 1000.0) as u64)
}

/// Suspension rounds without recovery before a worker is auto-paused
/// (quarantined out of routing until a human un-pauses it). 0 disables.
/// Set via RELAY_AUTO_PAUSE_SUSPENSIONS.
fn auto_pause_suspensions() -> u32 {
    std::env::var("RELAY_AUTO_PAUSE_SUSPENSIONS")
        .ok()
        .and_then(|value| value.trim().parse::<u32>().ok())
        .filter(|value| *value <= 50)
        .unwrap_or(3)
}

/// Which allocation admitted a lease (drives caller bookkeeping and which
/// balance a completed request is metered against).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Allocation {
    /// Not a contributing-member request (guest, probe, benchmark, or the
    /// caller's own machine): no contribution bookkeeping.
    #[default]
    None,
    /// Availability-based basic share during competition.
    Avail,
    /// Earned-credit share (positive earned credits, reservation held).
    /// Under contention this is the normal admission path for credit
    /// holders: they claim capacity before the general class.
    Credit,
}

/// Per-caller live bookkeeping for allocation control (spec: aggregate all of
/// a member's connections — additional connections must not raise entitlement).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CallerLoad {
    /// Active (running or queued) leases attributable to this caller.
    pub active: usize,
    /// Of those, how many are running/queued on the availability share.
    pub avail: usize,
    /// Of those, how many are credit-based (holding a reservation).
    pub credit: usize,
}

/// Live network-capacity snapshot for the dashboard (contribution system).
/// Paused and suspended workers count as online only. `total_tok_s` weights
/// each routable worker's measured throughput by its slots, and
/// `available_tok_s` by its free slots, so "free" can never exceed the total.
#[derive(Debug, Clone, Copy, Default, serde::Serialize)]
pub struct CapacityInfo {
    pub workers_online: usize,
    pub workers_available: usize,
    pub total_slots: usize,
    pub busy_slots: usize,
    pub available_slots: usize,
    pub total_tok_s: f64,
    pub available_tok_s: f64,
    /// Idle share of network throughput right now: slot-weighted available
    /// tok/s ÷ slot-weighted total tok/s × 100 (0 when no measured speed).
    pub idle_tok_s_pct: f64,
    /// Idle share of network slots right now: available_slots ÷ total_slots × 100.
    pub idle_slots_pct: f64,
}

/// Availability-ticker action for one worker this tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AvailTick {
    /// Worker became eligible: open a segment at its current throughput.
    Begin,
    /// Worker stopped being eligible (offline/paused/suspended): close it.
    End,
    /// Still eligible: rebase the open segment to current throughput.
    Rebase,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum TerminalKind {
    End,
    /// `budget: true` = the worker reported this failure as a time-budget
    /// expiry (reason "timeout": no bytes from the backend for 300s). One
    /// may be a long query (a large fresh prefill), so it does not strike;
    /// a run of them is a wedged backend and does (see note_timeout).
    /// `reason` is the worker's raw
    /// reason string (None for old workers): it feeds the comms outcome
    /// and the hang-failure tracker verbatim.
    /// `reply` is the backend's own HTTP error reply, when the worker sent
    /// it (see WorkerFrame::Error): the answer of last resort for a job
    /// that cannot fail over.
    Error { budget: bool, reason: Option<String>, reply: Option<HeldResponse> },
    Cancelled,
}

/// True when a member using `used` slots is still under its fair `share`.
/// Shares are float fractions of capacity, so a share that is a whole
/// number in exact maths can come out a hair above it (a third of 9 as
/// 3.0000000000000004); the margin stops that admitting a member already
/// at its share.
fn below_share(used: usize, share: f64) -> bool {
    (used as f64) + 1e-9 < share
}

/// One place in the relay's wait queue, counted in `RelayCore::waiting`.
/// Dropping it gives the place back, so a queued request that wakes up,
/// times out, or is dropped because its client disconnected leaves the
/// queue exactly once.
struct QueuePlace<'a>(&'a AtomicUsize);

impl<'a> QueuePlace<'a> {
    /// Take a place, or None when MAX_WAITING requests already wait.
    fn take(waiting: &'a AtomicUsize) -> Option<Self> {
        // Count first, then check: a refused place is dropped here, which
        // takes its count back off.
        let place = QueuePlace(waiting);
        (waiting.fetch_add(1, Ordering::Relaxed) < MAX_WAITING).then_some(place)
    }
}

impl Drop for QueuePlace<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

enum Choice {
    Lease(Arc<Lease>),
    /// Owner-recall preemption: cancel the victim and reissue its request on
    /// another worker (existing machinery).
    Preempt(Arc<Lease>),
    /// Earned-credit bump (§5.2): cancel an in-flight general job to make
    /// room for a credit holder; the bumped caller gets 503 preempted.
    Bump(Arc<Lease>),
    Wait,
}

/// Admission decision for a member drawing on NETWORK capacity (contribution
/// system, spec §8-§13). Returned by RelayCore::admit while the core lock is
/// held.
#[derive(Debug)]
enum Admit {
    /// General-class admission: the availability-entitlement share
    /// (contribution-weighted, with unused-share redistribution; negative
    /// balance never reduces it) over the capacity left after the
    /// credit-class claim.
    Avail,
    /// Credit-paid admission (credit holder within its balance-weighted
    /// credit-class entitlement) with a held reservation id (double-spend
    /// safe).
    Credit(String),
    /// Capped for now: queue instead of taking a slot.
    Wait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobKind {
    Chat,
    /// Server-initiated vision probe (1x1 image through the worker's job
    /// channel -> backend /chat/completions). Success => vision-capable.
    Probe,
    Benchmark,
}

#[derive(Debug)]
pub enum Downstream {
    Headers { status: u16, content_type: String },
    Chunk(Vec<u8>),
    End,
    /// The request was reissued on another worker (failover or owner
    /// recall). Carries the replacement lease, so the api layer attributes
    /// the response, the activity entry and its stats to the worker that
    /// actually serves it, and cancels the right job if the client leaves.
    Moved(Arc<Lease>),
    Failed(RelayError),
}

/// A worker's complete HTTP error response, held back by error-hold. When
/// failover finds no other worker, the caller gets this instead of a
/// generic 502, so the backend's own message (e.g. "cudaMemGetInfo: out of
/// memory") still reaches them.
#[derive(Debug, Clone, PartialEq, Eq)]
struct HeldResponse {
    status: u16,
    content_type: String,
    body: Vec<u8>,
}

/// Answer items waiting, in order, for room in a client's full channel.
#[derive(Default)]
struct Backlog {
    items: std::collections::VecDeque<Downstream>,
    bytes: usize,
    /// A task is delivering `items`; new items queue behind them.
    draining: bool,
}

pub struct Session {
    /// Items that found `tx` full, waiting for room (see RelayCore::forward).
    backlog: Mutex<Backlog>,
    pub caller: Option<String>,
    pub key_id: Option<String>,
    pub min_context: u64,
    pub preference: String,
    pub cache_key: Option<String>,
    /// True when the request carries image_url content parts.
    pub vision: bool,
    pub model: String,
    pub body: serde_json::Value,
    pub kind: JobKind,
    /// When the relay finished reading this request and began routing it
    /// (set at session creation, right before allocation). Anchor for the
    /// relay-side lifecycle timing: full request time runs from this
    /// instant until the response has been fully relayed back (see
    /// Timing::record_lifecycle). Queueing/allocation waits happen after
    /// this point, so they are included in the measured request time.
    pub request_started: Instant,
    pub tx: mpsc::Sender<Downstream>,
    pub response_started: AtomicBool,
    /// When set, routing targets this exact worker and no other (dashboard
    /// "Chat" popup). A disconnected or non-serving worker fails the request
    /// rather than silently spilling to another backend.
    pub pinned: Option<String>,
    /// Per-request preempt-once flag (bump guard §5.2 #3): set when this
    /// request is preempted as a victim, so its job — including a reissued
    /// lease carrying the same session — can never be preempted again.
    pub preempted: AtomicBool,
    /// Failover attempts already consumed by this session (Dec 22 2026).
    /// Headers-hold keeps the entire prefill window — up to the first
    /// content byte — failover-eligible, so a backend that dies before
    /// producing tokens costs the caller nothing but latency; this counter
    /// bounds how many reissues a single request may burn
    /// (RELAY_FAILOVER_ATTEMPTS, default 2).
    pub attempts: AtomicU32,
    /// Ids of every worker this session has been leased to. A reissue
    /// (failover or owner recall) never goes back to one of them, so a
    /// request with two bad workers does not bounce A, B, A and strike the
    /// same machine twice. Filled in `lease_locked`; empty on the first
    /// `reserve`, so first routing is unaffected.
    pub tried: Mutex<HashSet<String>>,
    /// Stable signature of this query (comms::query_signature over cache
    /// key + model + body), computed once here. Identical retries and
    /// failover reissues of the same query share it, powering cross-worker
    /// hang-failure correlation (comms::FailureTracker).
    pub sig: String,
    /// Precomputed request excerpt (comms::extract_request_text, 8 KiB
    /// cap). The comms log entry (drop_lease) and the failure tracker's
    /// excerpt read this instead of walking the body under the core lock
    /// at drop time — the walk happens once, here, before any lock.
    pub request_text: String,
    /// Opt-in per-request relay_stats SSE event (`x-relay-stats: 1`). True
    /// only when the client sent the header; when the response is a
    /// streaming chat completion (text/event-stream), one extra
    /// `data: {"relay_stats":{...}}` event is emitted at the end of the
    /// stream. False everywhere else, keeping the OpenAI-compatible
    /// surface byte-for-byte unchanged for other clients.
    pub stats_optin: bool,
    /// Stable per-request session identity (uuid). Powers the preemption
    /// slot-hold: a worker whose slot was freed by an owner-recall
    /// preemption is only eligible to this exact session while the hold
    /// is live.
    pub id: String,
}

impl Session {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        caller: Option<String>,
        key_id: Option<String>,
        min_context: u64,
        preference: String,
        cache_key: Option<String>,
        vision: bool,
        model: String,
        body: serde_json::Value,
        kind: JobKind,
    ) -> (Arc<Self>, mpsc::Receiver<Downstream>) {
        let (session, rx) = Self::with_pin(None, caller, key_id, min_context, preference,
                                             cache_key, vision, model, body, kind, false);
        (session, rx)
    }

    /// Like `new`, but with an explicit worker pin (dashboard chat popup).
    #[allow(clippy::too_many_arguments)]
    pub fn with_pin(
        pinned: Option<String>,
        caller: Option<String>,
        key_id: Option<String>,
        min_context: u64,
        preference: String,
        cache_key: Option<String>,
        vision: bool,
        model: String,
        body: serde_json::Value,
        kind: JobKind,
        stats_optin: bool,
    ) -> (Arc<Self>, mpsc::Receiver<Downstream>) {
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        // Signature + request excerpt are computed once, before the session
        // is shared: every later lease attempt reads the same values without
        // re-walking the body under the core lock (see drop_lease).
        let sig = comms::query_signature(cache_key.as_deref(), &model, &body);
        let request_text = comms::extract_request_text(&body, 8192);
        let session = Arc::new(Self {
            backlog: Mutex::new(Backlog::default()),
            caller,
            key_id,
            min_context,
            preference,
            cache_key,
            vision,
            model,
            body,
            kind,
            request_started: Instant::now(),
            tx,
            response_started: AtomicBool::new(false),
            pinned,
            preempted: AtomicBool::new(false),
            attempts: AtomicU32::new(0),
            tried: Mutex::new(HashSet::new()),
            sig,
            request_text,
            stats_optin,
            id: uuid::Uuid::new_v4().to_string(),
        });
        (session, rx)
    }
}

/// Worker-selection timing recorded on each lease at assignment time
/// (Feature D). Durations are milliseconds. `select_ms` is the TOTAL find
/// time from request acceptance (reserve() entry) until the worker was
/// assigned, INCLUDING any queue wait; `queue_ms` is the waiting-for-a-free
/// worker portion (0.0 when one was immediately available); `cache_ms` is
/// the WorkerRecord prefix/cache-matching time within selection (None when
/// no matching ran — e.g. pinned routing or a body with no messages).
#[derive(Debug, Clone, Copy, Default)]
pub struct SelectionTiming {
    pub select_ms: f64,
    pub queue_ms: f64,
    pub cache_ms: Option<f64>,
}

/// Send a session the item that ends its answer (End or Failed). The
/// channel is full when the client is behind, so the item then waits for
/// room on its own task instead of being dropped: a client that catches up
/// must still learn how its answer ended, or its stream would wait forever.
/// The wait ends when the client reads or goes away (its receiver drops).
fn send_last(session: &Session, item: Downstream) {
    {
        let mut backlog = session.backlog.lock().unwrap_or_else(|e| e.into_inner());
        if backlog.draining {
            // Content is still waiting for room: this goes after it.
            backlog.items.push_back(item);
            return;
        }
    }
    if let Err(mpsc::error::TrySendError::Full(item)) = session.tx.try_send(item) {
        let tx = session.tx.clone();
        tokio::spawn(async move {
            let _ = tx.send(item).await;
        });
    }
}

fn selection_timing(find_start: Instant, queue_ms: f64, cache_ms: Option<f64>) -> SelectionTiming {
    SelectionTiming {
        select_ms: find_start.elapsed().as_secs_f64() * 1000.0,
        queue_ms,
        cache_ms,
    }
}

/// Fill activity entry `id` (0 = none) with a job's Stats values and the
/// lease's selection timing. Applying it twice is harmless.
fn enrich_activity(core: &mut Core, id: u64, tokens: u64, seconds: f64, ttft: Option<f64>,
                   sel: Option<SelectionTiming>) {
    if id == 0 {
        return;
    }
    if let Some(entry) = core.activity.iter_mut().find(|entry| entry.id == id) {
        entry.tokens = Some(tokens);
        entry.secs = Some(seconds);
        entry.ttft = ttft;
        entry.queue_ms = sel.map(|s| s.queue_ms);
        entry.select_ms = sel.map(|s| s.select_ms);
        entry.cache_ms = sel.and_then(|s| s.cache_ms);
    }
}

/// Per-request stats snapshot stashed on the lease when the worker's Stats
/// frame arrives (Feature A: opt-in relay_stats SSE event).
#[derive(Debug, Clone, Copy, Default)]
pub struct RelayStatsSnapshot {
    pub tokens: u64,
    pub prompt_tokens: Option<u64>,
    pub cached_tokens: Option<u64>,
    pub seconds: f64,
    pub ttft_secs: Option<f64>,
    pub queue_ms: Option<f64>,
    pub select_ms: Option<f64>,
    pub cache_ms: Option<f64>,
}

pub struct Lease {
    pub id: String,
    pub worker: String,
    pub session: Arc<Session>,
    pub kind: JobKind,
    pub started: Instant,
    /// Milliseconds after `started` when the worker last sent a frame for
    /// this lease. The reaper measures silence from here.
    last_activity_ms: AtomicU64,
    pub abandoned: AtomicBool,
    pub preempted: AtomicBool,
    pub has_headers: AtomicBool,
    /// Response bytes accumulated (capped at REPLY_CAP) so the assistant
    /// reply can be appended to the worker's prefix record on success.
    /// Cleared on any incomplete/oversized/ambiguous outcome.
    pub accumulated: Mutex<Vec<u8>>,
    pub accumulated_too_big: AtomicBool,
    /// Prefix-match score (shared conversation messages from index zero)
    /// the router computed for this request against this worker's record.
    /// >= 1 means the request arrived warm for this backend's KV cache.
    pub warm_score: AtomicUsize,
    /// Which allocation admitted this lease (contribution system). Drives
    /// caller bookkeeping on drop and which balance completion is metered
    /// against.
    pub allocation: Allocation,
    /// Credit reservation held for Credit-allocated work. Settled when the
    /// completion Stats frame arrives (record_stats) and released here if the
    /// lease ends without stats (failure/abandon), so a hold can never leak.
    pub reservation: Mutex<Option<String>>,
    /// Selection timing for this lease's assignment (Feature D). None for
    /// leases created outside reserve() (probes, failover reissues).
    pub selection: Option<SelectionTiming>,
    /// True when the worker replied with a streaming content type
    /// (`text/event-stream`). Gates the opt-in relay_stats event so
    /// non-streaming responses never get an SSE event.
    pub streaming: AtomicBool,
    /// Snapshot of this lease's Stats frame (Feature A), set when the Stats
    /// frame arrives; None until then.
    pub stats_snapshot: Mutex<Option<RelayStatsSnapshot>>,
    /// Activity-ring entry id correlated with this lease (Feature B); 0 when
    /// no activity entry has been recorded for it yet.
    pub activity_id: AtomicU64,
    /// Backend job seconds reported by the worker's Stats frame, stashed for
    /// relay-side lifecycle reconciliation when the lease completes cleanly
    /// (see RelayCore::record_lifecycle). None until the Stats frame arrives.
    backend_secs: Mutex<Option<f64>>,
    /// Headers-hold (Dec 22 2026): the worker's Headers frame is stashed
    /// here instead of being forwarded immediately. It is delivered right
    /// before the first valid Chunk (or before the terminal item when the
    /// lease ends with an empty body), so `session.response_started` — the
    /// failover/preemptability line — only flips at the first content byte.
    /// The whole prefill window stays failover-eligible.
    stashed_headers: Mutex<Option<(u16, String)>>,
    /// HTTP status from the worker's Headers frame (0 until it arrives).
    status: AtomicU16,
    /// Error-hold (Dec 24 2026): for a status >= 400 the body is held here
    /// (Some) instead of being forwarded, so the terminal frame can decide
    /// whether this is the worker's fault (fail over, strike) or the
    /// caller's (deliver as is). None when nothing is held: a 2xx/3xx
    /// response, or an error body already released past ERROR_HOLD_CAP.
    held_error: Mutex<Option<Vec<u8>>>,
    /// Comms capture: how this lease attempt ended ("ok", "timeout",
    /// "stall", "worker_disconnected", "backend_error", "preempted",
    /// "reaped", "bad_chunk", "abandoned"). First terminal path to write
    /// wins; read once in drop_lease when the comms entry is emitted.
    outcome: Mutex<Option<String>>,
    /// 1-based attempt ordinal of this session this lease is (set in
    /// lease_locked from session.attempts before any failover increment).
    pub attempt: u32,
    /// Worker display name captured at lease time. The worker may already
    /// be gone when the lease drops (close_worker removes it first), so the
    /// comms entry cannot look the name up then.
    pub worker_name: String,
    /// One-shot guard: exactly one failover per lease, even when two
    /// terminal paths (reaper + worker frame) race on the same lease.
    failovering: AtomicBool,
}

impl std::fmt::Debug for Lease {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Lease")
            .field("id", &self.id)
            .field("worker", &self.worker)
            .field("attempt", &self.attempt)
            .finish_non_exhaustive()
    }
}

impl Lease {
    /// Claim this lease as a preemption victim, once: flag it and its
    /// session preempted (guard §5.2 #3). Victim selection skips flagged
    /// jobs, so a claim made under the core lock, in the same critical
    /// section as the selection, stops a second preemptor from picking
    /// the same victim. False when it was already claimed.
    fn claim_preempt(&self) -> bool {
        if self.preempted.swap(true, Ordering::AcqRel) {
            return false;
        }
        self.session.preempted.store(true, Ordering::Relaxed);
        true
    }

    pub fn new(session: Arc<Session>, worker: String) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            worker,
            kind: session.kind,
            session,
            started: Instant::now(),
            last_activity_ms: AtomicU64::new(0),
            abandoned: AtomicBool::new(false),
            preempted: AtomicBool::new(false),
            has_headers: AtomicBool::new(false),
            accumulated: Mutex::new(Vec::new()),
            accumulated_too_big: AtomicBool::new(false),
            warm_score: AtomicUsize::new(0),
            allocation: Allocation::default(),
            reservation: Mutex::new(None),
            selection: None,
            streaming: AtomicBool::new(false),
            stats_snapshot: Mutex::new(None),
            activity_id: AtomicU64::new(0),
            backend_secs: Mutex::new(None),
            stashed_headers: Mutex::new(None),
            status: AtomicU16::new(0),
            held_error: Mutex::new(None),
            outcome: Mutex::new(None),
            attempt: 1,
            worker_name: String::new(),
            failovering: AtomicBool::new(false),
        }
    }

    /// The worker just reported on this lease: restart the reaper's clock.
    fn touch(&self) {
        let ms = self.started.elapsed().as_millis() as u64;
        self.last_activity_ms.fetch_max(ms, Ordering::Relaxed);
    }

    /// How long the worker has been silent on this lease.
    fn idle(&self) -> Duration {
        self.started.elapsed()
            .saturating_sub(Duration::from_millis(self.last_activity_ms.load(Ordering::Relaxed)))
    }
}

#[derive(Default)]
pub struct Speed {
    pub benchmark: Option<f64>,
    pub samples: VecDeque<f64>,
    /// Prefill-speed samples (prompt_tokens / time-to-first-token), chat
    /// jobs only, last OWNER_SAMPLES kept. Empty for old workers that never
    /// report ttft.
    pub prefill: VecDeque<f64>,
}

impl Speed {
    fn record(&mut self, kind: JobKind, value: f64) {
        if !value.is_finite() || value <= 0.0 || value > MAX_SPEED {
            return;
        }
        match kind {
            JobKind::Benchmark => self.benchmark = Some(value),
            JobKind::Probe => {}
            JobKind::Chat => {
                self.samples.push_back(value);
                while self.samples.len() > OWNER_SAMPLES {
                    self.samples.pop_front();
                }
            }
        }
    }

    fn record_prefill(&mut self, value: f64) {
        if !value.is_finite() || value <= 0.0 || value > MAX_SPEED {
            return;
        }
        self.prefill.push_back(value);
        while self.prefill.len() > OWNER_SAMPLES {
            self.prefill.pop_front();
        }
    }
}

pub struct WorkerState {
    pub id: String,
    pub name: String,
    pub owner: String,
    /// Worker binary version reported in the Register frame (None for old
    /// workers that don't send it). Set before `attach`, read-only after.
    pub version: Option<String>,
    pub slots: u32,
    pub models: Vec<String>,
    pub contexts: HashMap<String, u64>,
    /// model -> discovered vision capability. Missing = unknown (never
    /// vision-routed until a probe says otherwise). Filled by the server-side
    /// probe (see RelayCore::probe_vision), not by worker registration.
    pub vision: Mutex<HashMap<String, bool>>,
    /// Vision retry backoff per model with no answer yet: retry probes
    /// sent so far, and when the next one may go.
    pub vision_retry: Mutex<HashMap<String, (u32, tokio::time::Instant)>>,
    pub connected_at: f64,
    pub last_assigned: AtomicU64,
    pub last_request: AtomicU64,
    /// Epoch-milliseconds of the last request the machine OWNER dispatched
    /// to this worker (0 = never). Opens the owner-affinity window: while
    /// now - owner_last_used_ms < OWNER_AFFINITY_SECS, guest and borrowed
    /// requests are ineligible here so they cannot destroy the owner's warm
    /// KV prefix cache. Refreshed at healthy completion too, so a long
    /// owner job anchors the window at completion, not dispatch.
    pub owner_last_used_ms: AtomicU64,
    /// Preemption slot-hold: (session id, until epoch-ms). Set on the
    /// victim's worker when an owner-recall preemption frees a slot, so
    /// the freed slot can only be taken by the preempting session until
    /// the hold expires. Accessed ONLY under the core lock.
    pub hold: Mutex<Option<(String, u64)>>,
    /// Stable dashboard client number of the most recent request on this
    /// worker (0 = none yet).
    pub last_client: AtomicU32,
    pub cmd: mpsc::UnboundedSender<ServerFrame>,
    pub closing: AtomicBool,
    /// Signalled when another connection registers with this worker's name
    /// and owner. The connection loop then pings its socket and closes it
    /// if nothing comes back quickly: a reconnect after a network drop or
    /// sleep otherwise leaves the old half-open socket registered, with free
    /// slots, until the ping stall. Two live machines sharing a name both
    /// answer and both stay.
    pub liveness_check: Notify,
    pub paused: AtomicBool,
    pub job_count: AtomicUsize,
    /// Consecutive backend failures (worker Error frames, relay-side job
    /// timeouts, backend errors). Reset to zero on the first success.
    /// SUSPEND after BAD_STRIKES.
    pub failures: AtomicU32,
    /// Epoch seconds of each recent strike, oldest first, for the routing
    /// order (see STRIKE_EXPIRY_SECS). Not reset by a success.
    pub strike_times: Mutex<Vec<u64>>,
    /// Timeouts in a row (worker Error frames with reason "timeout": no
    /// bytes from the backend for 300s). Reset to zero by a real answer.
    /// One is tolerated as a long prefill; from TIMEOUT_STRIKES in a row on
    /// each one is a strike, because that is how a wedged backend looks.
    pub timeouts: AtomicU32,
    /// Epoch-seconds suspension marker. A worker is bad while this is in the
    /// future; decays to eligible once the suspension passes, then one probe
    /// request either resets the failures or re-suspends it.
    pub suspended_until: AtomicU64,
    /// How many times this worker has been suspended without an intervening
    /// recovery. Drives the exponential backoff ladder (see SUSPEND_SECS /
    /// SUSPEND_FACTOR / SUSPEND_MAX_SECS). Reset on a healthy job and on an
    /// explicit un-pause from the dashboard.
    pub suspensions: AtomicU32,
    /// Generation counter: bumps on reconnect so a frame from a stale
    /// generation cannot clear the current bad state.
    pub generation: AtomicU64,
    /// Cumulative hang failures (Dec 22 2026): every chat attempt that died
    /// on this worker before delivering a completed response — worker Error
    /// frames, reaps, disconnects mid-flight, bad chunks. Distinct from the
    /// consecutive `failures` strikes: this counter NEVER resets on success
    /// (it is a lifetime total for the dashboard), while strikes do.
    pub hang_failures: AtomicU32,
    /// Bounded prefix-match record: the last successful request's messages
    /// plus its assistant reply (see crate::routing). One record per backend.
    record: Mutex<Option<WorkerRecord>>,
    speed: Mutex<Speed>,
    /// Prompt-cache statistics for the dashboard (see CacheStats).
    cache_stats: Mutex<CacheStats>,
    /// Time-allocation totals (see Timing): prefill vs generation seconds
    /// across measured jobs. Powers the owner dashboard's "where does my
    /// compute time go" view.
    timing: Mutex<Timing>,
    /// Epoch-milliseconds of the last earned-credit bump preemption off this
    /// worker. Drives the per-worker bump cooldown (PREEMPT_COOLDOWN_SECS).
    last_preempt_ms: AtomicU64,
    /// Most recent job assignment's selection timing (Feature D). Stored
    /// under one mutex as Option<SelectionTiming> in ms (chosen over an
    /// AtomicU64 microsecond counter so "never assigned" is a clean null
    /// and cache_ms keeps its None-vs-0 distinction). Updated at assignment
    /// in lease_locked; exposed as last_select_ms / last_queue_ms /
    /// last_select_cache_ms in /api/status.
    last_selection: Mutex<Option<SelectionTiming>>,
}

impl WorkerState {
    pub fn new(name: String, owner: String, slots: u32, models: Vec<String>,
               contexts: HashMap<String, u64>, vision: HashMap<String, bool>,
               cmd: mpsc::UnboundedSender<ServerFrame>) -> Self {
        Self {
            id: String::new(),
            name,
            owner,
            version: None,
            slots,
            models,
            contexts,
            vision: Mutex::new(vision),
            vision_retry: Mutex::new(HashMap::new()),
            connected_at: epoch(),
            last_assigned: AtomicU64::new(0),
            last_request: AtomicU64::new(0),
            owner_last_used_ms: AtomicU64::new(0),
            hold: Mutex::new(None),
            last_client: AtomicU32::new(0),
            cmd,
            closing: AtomicBool::new(false),
            liveness_check: Notify::new(),
            paused: AtomicBool::new(false),
            job_count: AtomicUsize::new(0),
            failures: AtomicU32::new(0),
            strike_times: Mutex::new(Vec::new()),
            timeouts: AtomicU32::new(0),
            suspended_until: AtomicU64::new(0),
            suspensions: AtomicU32::new(0),
            generation: AtomicU64::new(0),
            hang_failures: AtomicU32::new(0),
            record: Mutex::new(None),
            speed: Mutex::new(Speed::default()),
            cache_stats: Mutex::new(CacheStats::default()),
            timing: Mutex::new(Timing::default()),
            last_preempt_ms: AtomicU64::new(0),
            last_selection: Mutex::new(None),
        }
    }

    /// The pause and health state kept across reconnects.
    fn retained(&self) -> Retained {
        Retained {
            paused: self.paused.load(Ordering::Relaxed),
            failures: self.failures.load(Ordering::Relaxed),
            timeouts: self.timeouts.load(Ordering::Relaxed),
            suspended_until: self.suspended_until.load(Ordering::Relaxed),
            suspensions: self.suspensions.load(Ordering::Relaxed),
            hang_failures: self.hang_failures.load(Ordering::Relaxed),
            owner_last_used_ms: self.owner_last_used_ms.load(Ordering::Relaxed),
            saved_at: 0,
        }
    }

    fn restore(&self, state: &Retained) {
        self.paused.store(state.paused, Ordering::Relaxed);
        self.failures.store(state.failures, Ordering::Relaxed);
        // The saved state has no strike times: count restored strikes as
        // struck now.
        let now = epoch() as u64;
        for _ in 0..state.failures.min(RANK_STRIKES_KEPT as u32) {
            self.add_rank_strike(now);
        }
        self.timeouts.store(state.timeouts, Ordering::Relaxed);
        self.suspended_until.store(state.suspended_until, Ordering::Relaxed);
        self.suspensions.store(state.suspensions, Ordering::Relaxed);
        self.hang_failures.store(state.hang_failures, Ordering::Relaxed);
        self.owner_last_used_ms.store(state.owner_last_used_ms, Ordering::Relaxed);
    }

    fn busy(&self) -> usize {
        self.job_count.load(Ordering::Relaxed)
    }

    /// Strikes that still count for the routing order at `now` (epoch
    /// seconds): each one younger than STRIKE_EXPIRY_SECS.
    pub fn ranking_strikes(&self, now: u64) -> u32 {
        let times = self.strike_times.lock().unwrap_or_else(|e| e.into_inner());
        times.iter().filter(|&&at| now.saturating_sub(at) < STRIKE_EXPIRY_SECS).count() as u32
    }

    /// Record a strike at `now` for the routing order, dropping expired
    /// ones and keeping at most RANK_STRIKES_KEPT.
    pub fn add_rank_strike(&self, now: u64) {
        let mut times = self.strike_times.lock().unwrap_or_else(|e| e.into_inner());
        times.retain(|&at| now.saturating_sub(at) < STRIKE_EXPIRY_SECS);
        times.push(now);
        let excess = times.len().saturating_sub(RANK_STRIKES_KEPT);
        times.drain(..excess);
    }

    fn clear_rank_strikes(&self) {
        self.strike_times.lock().unwrap_or_else(|e| e.into_inner()).clear();
    }

    fn free(&self) -> bool {
        self.busy() < self.slots as usize
    }

    /// Effective free-slot count honouring the cache-affinity cooldown:
    /// a worker used within `cooldown_minutes` counts as holding a slot,
    /// so routing prefers workers already warm for the same conversation
    /// instead of scattering requests and losing prompt-cache state.
    fn cooldown_free(&self, cooldown_minutes: u64) -> usize {
        let held = if cooldown_minutes > 0 {
            let last = self.last_request.load(Ordering::Relaxed);
            if last > 0 && (epoch() as u64).saturating_sub(last) < cooldown_minutes * 60 {
                1
            } else {
                0
            }
        } else {
            0
        };
        (self.slots as usize)
            .saturating_sub(self.busy())
            .saturating_sub(held)
    }

    /// Seconds of cooldown remaining (0 if never used or expired). Dashboard only.
    fn cooldown_remaining(&self, cooldown_minutes: u64) -> u64 {
        let last = self.last_request.load(Ordering::Relaxed);
        if last == 0 || cooldown_minutes == 0 {
            return 0;
        }
        let elapsed = (epoch() as u64).saturating_sub(last);
        (cooldown_minutes * 60).saturating_sub(elapsed)
    }

    fn speed_view(&self) -> (Option<f64>, f64, usize) {
        let guard = self.speed.lock().unwrap_or_else(|e| e.into_inner());
        let average = if guard.samples.is_empty() {
            None
        } else {
            Some(guard.samples.iter().sum::<f64>() / guard.samples.len() as f64)
        };
        (guard.benchmark, average.unwrap_or(0.0), guard.samples.len())
    }

    /// Copy of the raw chat-speed samples (oldest first) for display-time
    /// effective-speed math.
    fn raw_samples(&self) -> Vec<f64> {
        self.speed.lock().unwrap_or_else(|e| e.into_inner())
            .samples.iter().copied().collect()
    }

    /// Verified effective throughput for availability scoring (contribution
    /// system). Uses the clamped effective average when chat-speed samples
    /// exist, else 0.0 (no measured chat sample yet; the one-shot benchmark
    /// probe is not used). This is the throughput the availability score
    /// accrues on; it is NOT re-benchmarked retroactively — the availability
    /// ticker snapshots the value applicable to each interval.
    pub fn effective_tps(&self, bar: Option<f64>) -> f64 {
        let raw = self.raw_samples();
        if !raw.is_empty() {
            return effective_average(&raw, bar);
        }
        0.0
    }

    /// Measured throughput from real chat jobs — the dashboard's Raw tok/s:
    /// true decode speed (generation tokens ÷ generation time) when timing
    /// samples exist, else the mean of recorded end-to-end chat samples, else
    /// None (no measured chat job yet). The one-shot 32-token benchmark probe
    /// is deliberately NOT used.
    pub fn measured_tok_s(&self) -> Option<f64> {
        let t = self.timing_view();
        if t.generation_tokens > 0 && t.generation_secs > 0.0 {
            return Some(t.generation_tokens as f64 / t.generation_secs);
        }
        let (_, average, samples) = self.speed_view();
        if samples > 0 { Some(average) } else { None }
    }

    /// Benchmark probe throughput (tok/s), serialized as `workers[].benchmark`
    /// for display only. Nothing in the capacity or availability math uses it.
    pub fn benchmark_tok_s(&self) -> f64 {
        let (bench, _, _) = self.speed_view();
        bench.unwrap_or(0.0)
    }

    fn prefill_average(&self) -> Option<f64> {
        let guard = self.speed.lock().unwrap_or_else(|e| e.into_inner());
        if guard.prefill.is_empty() {
            None
        } else {
            Some(guard.prefill.iter().sum::<f64>() / guard.prefill.len() as f64)
        }
    }


    fn record(&self, kind: JobKind, value: f64) {
        let mut guard = self.speed.lock().unwrap_or_else(|e| e.into_inner());
        guard.record(kind, value);
    }

    fn record_prefill(&self, value: f64) {
        let mut guard = self.speed.lock().unwrap_or_else(|e| e.into_inner());
        guard.record_prefill(value);
    }

    /// Accumulate one measured job's time split (see Timing). `generation_secs`
    /// is seconds − ttft; both are sanity-checked inside `Timing::record`.
    fn record_timing(&self, ttft: f64, generation_secs: f64, prompt: Option<u64>,
                     completion: u64) {
        let mut guard = self.timing.lock().unwrap_or_else(|e| e.into_inner());
        guard.record(ttft, generation_secs, prompt, completion);
    }

    /// Reconcile one completed job's full relay-side request time against
    /// its backend job time (see Timing::record_lifecycle). Observability
    /// only; both clocks are measured, and insane samples are dropped.
    fn record_lifecycle(&self, relay_secs: f64, backend_secs: f64) {
        let mut guard = self.timing.lock().unwrap_or_else(|e| e.into_inner());
        guard.record_lifecycle(relay_secs, backend_secs);
    }

    /// Copy of this worker's time-allocation totals (see Timing).
    fn timing_view(&self) -> Timing {
        *self.timing.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Display-time effective speed: the speed credits are actually paid on.
/// Each raw sample is clamped exactly like the ledger credits it
/// ([MIN_CREDIT_TPS, bar * SPEED_CAP_MULT]) and the clamped values averaged.
/// Without a bar yet (fresh network, nothing in the ledger window) the
/// effective average is just the raw one.
fn effective_average(samples: &[f64], bar: Option<f64>) -> f64 {
    if samples.is_empty() {
        return 0.0;
    }
    let Some(bar) = bar else {
        return samples.iter().sum::<f64>() / samples.len() as f64;
    };
    let cap = (bar * SPEED_CAP_MULT).max(MIN_CREDIT_TPS);
    let total: f64 = samples.iter().map(|&s| s.clamp(MIN_CREDIT_TPS, cap)).sum();
    total / samples.len() as f64
}

/// Conservative credit estimate used to reserve before a credit-based request
/// starts (contribution system, spec §10). Uses the caller's max_tokens when
/// present (capped so a request cannot reserve an absurd hold), else a default
/// estimate. Valuation is ~1 credit per completion token at the bar (see
/// LedgerStore::credit_value); the reservation is reconciled against actual
/// usage when the completion Stats frame arrives.
fn estimate_request_credits(session: &Session) -> f64 {
    match session.body.get("max_tokens").and_then(serde_json::Value::as_u64) {
        Some(tokens) => tokens.clamp(1, CREDIT_ESTIMATE_MAX_TOKENS) as f64,
        None => CREDIT_ESTIMATE_DEFAULT,
    }
}

/// Per-worker prompt-cache statistics, fed by the usage the backend reports
/// (cached vs prompt tokens) and by the prefix-match router's hit tracking.
/// Powers the dashboard's "Prompt cache" table so Doug can see the caching
/// actually working: hit rate, consecutive warm calls, and tokens saved.
#[derive(Debug, Clone, Copy, Default)]
pub struct CacheStats {
    /// Chat jobs routed to this worker since connect.
    pub jobs: u64,
    /// Jobs where the router's prefix-match score was >= 1 (warm routing).
    pub routed_warm: u64,
    /// Jobs where the backend itself reported cached prefill tokens > 0.
    pub backend_hits: u64,
    /// Consecutive jobs where the backend reported cached tokens > 0.
    pub consecutive_hits: u64,
    /// Longest run of consecutive backend hits ever seen on this worker.
    pub best_streak: u64,
    /// Sum of prompt tokens across jobs that reported usage.
    pub prompt_tokens: u64,
    /// Sum of cached (prefix-reused) prefill tokens reported by the backend.
    pub cached_tokens: u64,
    /// Sum of completion tokens generated.
    pub completion_tokens: u64,
    /// How many jobs reported no usage info at all (backend silent).
    pub jobs_no_usage: u64,
}

impl CacheStats {
    fn note(&mut self, prompt: Option<u64>, cached: Option<u64>, completion: u64) {
        self.jobs += 1;
        match (prompt, cached) {
            (Some(prompt), Some(cached)) => {
                self.prompt_tokens += prompt;
                self.cached_tokens += cached;
                self.completion_tokens += completion;
                if cached > 0 {
                    self.backend_hits += 1;
                    self.consecutive_hits += 1;
                    self.best_streak = self.best_streak.max(self.consecutive_hits);
                } else {
                    self.consecutive_hits = 0;
                }
            }
            (Some(prompt), None) => {
                self.prompt_tokens += prompt;
                self.completion_tokens += completion;
                // Backend reported prompt usage but not the cached breakdown:
                // count it as a cold job (conservative, breaks the streak).
                self.consecutive_hits = 0;
            }
            _ => {
                self.jobs_no_usage += 1;
                self.consecutive_hits = 0;
            }
        }
    }
}

/// Per-worker time allocation: how much measured job time went into prefill
/// (time-to-first-token) vs generation (seconds − ttft), fed by the Stats
/// frames newer workers send. Only jobs with a usable ttft contribute
/// (streaming jobs whose first content token arrived before completion);
/// non-streaming jobs cannot be split and are left out rather than guessed.
///
/// Cache-read time is NOT measured separately here: the local backend
/// protocol (OpenAI-style usage) reports cached-token COUNTS but no cache
/// timing, so cached prefill stays part of TTFT. The cache is surfaced via
/// `CacheStats` hit rate instead of a fabricated "cache time" slice.
///
/// The `relay_*` / `backend_secs` / `overhead_secs` fields add a second,
/// relay-side view (Dec 19 2026): the full request time the relay measures
/// end-to-end is reconciled against the backend job time the worker
/// reports, so the dashboard can show how much of a request's time was
/// actual model work versus allocation/connection/queue overhead. Both
/// clocks are measured; see `record_lifecycle`.
#[derive(Debug, Clone, Copy, Default)]
pub struct Timing {
    /// Chat jobs with a usable ttft measurement.
    pub jobs: u64,
    /// Total seconds spent in prefill (sum of ttft_secs).
    pub prefill_secs: f64,
    /// Total seconds spent generating (sum of seconds − ttft_secs).
    pub generation_secs: f64,
    /// Completion tokens produced by the measured jobs (generation-throughput
    /// numerator, so owner-level speeds are ratio-of-sums, not mean-of-ratios).
    pub generation_tokens: u64,
    /// Prompt tokens processed by the measured jobs (prefill-throughput
    /// numerator; includes cached tokens, which are prefilled inside TTFT).
    pub prefill_tokens: u64,
    // --- Relay-side lifecycle reconciliation (observability, Dec 19 2026) ---
    // The backend clocks above measure the worker's own job time (B). These
    // fields measure the FULL relay-side request time (A): from the relay
    // beginning to route the request until the response has been fully
    // relayed back. Reconciled per completed job, A − B is the non-GPU
    // overhead: queueing, server allocation, connection setup, transfer.
    /// Chat jobs where BOTH clocks were measured and reconciled: the relay
    /// observed the full request lifecycle AND the worker reported backend
    /// job seconds via a Stats frame. Only cleanly completed jobs count;
    /// failures, reaps, preempts, and jobs without Stats are left out.
    pub relay_jobs: u64,
    /// Total full relay-side request time across reconciled jobs (sum of A).
    pub relay_secs: f64,
    /// Total backend job time across the SAME reconciled jobs (sum of B =
    /// prefill + generation as measured by the worker).
    pub backend_secs: f64,
    /// Total non-GPU overhead across the same jobs: per job, A − B, summed.
    /// The time requests spend outside the backend: allocation, connection,
    /// queueing, and response transfer.
    pub overhead_secs: f64,
}

impl Timing {
    fn record(&mut self, ttft: f64, generation_secs: f64, prompt: Option<u64>, completion: u64) {
        if !ttft.is_finite() || ttft <= 0.0 || !generation_secs.is_finite() || generation_secs < 0.0 {
            return;
        }
        self.jobs += 1;
        self.prefill_secs += ttft;
        self.generation_secs += generation_secs;
        self.generation_tokens += completion;
        self.prefill_tokens += prompt.unwrap_or(0);
    }

    /// Reconcile one completed job (observability only): A = the relay-side
    /// full request time, B = the worker-reported backend job time. The
    /// difference is non-GPU overhead (queue + allocation + connection +
    /// transfer). Both clocks are actually measured — nothing is estimated.
    /// Samples are dropped when either clock is unusable or when B outlasts
    /// A: the backend job is contained by the request that carried it, so a
    /// negative overhead would mean a broken measurement, not free work.
    fn record_lifecycle(&mut self, relay_secs: f64, backend_secs: f64) {
        if !relay_secs.is_finite() || relay_secs <= 0.0
            || !backend_secs.is_finite() || backend_secs < 0.0 {
            return;
        }
        let overhead = relay_secs - backend_secs;
        if overhead < 0.0 {
            return;
        }
        self.relay_jobs += 1;
        self.relay_secs += relay_secs;
        self.backend_secs += backend_secs;
        self.overhead_secs += overhead;
    }
}

/// JSON view of one worker's time allocation. Percentages and speeds are
/// null until there is measured job time (no usable ttft samples yet) —
/// never NaN, never a guess. The lifecycle block (relay vs backend vs
/// overhead) is likewise null until jobs are reconciled.
fn timing_json(timing: &Timing) -> serde_json::Value {
    let total = timing.prefill_secs + timing.generation_secs;
    let fraction_of = |whole: f64, part: f64| if whole > 0.0 && part.is_finite() {
        serde_json::json!(part / whole)
    } else {
        serde_json::Value::Null
    };
    let fraction = |part: f64| fraction_of(total, part);
    let throughput = |tokens: u64, secs: f64| if tokens > 0 && secs > 0.0 && secs.is_finite() {
        serde_json::json!(tokens as f64 / secs)
    } else {
        serde_json::Value::Null
    };
    let average = |sum: f64, count: u64| if count > 0 && sum.is_finite() {
        serde_json::json!(sum / count as f64)
    } else {
        serde_json::Value::Null
    };
    serde_json::json!({
        "jobs": timing.jobs,
        "prefill_secs": timing.prefill_secs,
        "generation_secs": timing.generation_secs,
        "prefill_tokens": timing.prefill_tokens,
        "generation_tokens": timing.generation_tokens,
        "prefill_pct": fraction(timing.prefill_secs),
        "generation_pct": fraction(timing.generation_secs),
        "prefill_tok_s": throughput(timing.prefill_tokens, timing.prefill_secs),
        "generation_tok_s": throughput(timing.generation_tokens, timing.generation_secs),
        // Lifecycle reconciliation (Dec 19 2026): the full relay-side request
        // time (A) vs the worker-reported backend time (B) over the same
        // completed jobs. work = B (prefill + generation on the backend),
        // overhead = A − B (queue + allocation + connection + transfer).
        // Nulls until jobs are reconciled — never a guess.
        "relay_jobs": timing.relay_jobs,
        "relay_secs": timing.relay_secs,
        "backend_secs": timing.backend_secs,
        "overhead_secs": timing.overhead_secs,
        "work_pct": fraction_of(timing.relay_secs, timing.backend_secs),
        "overhead_pct": fraction_of(timing.relay_secs, timing.overhead_secs),
        "avg_relay_secs": average(timing.relay_secs, timing.relay_jobs),
        "avg_backend_secs": average(timing.backend_secs, timing.relay_jobs),
        "avg_overhead_secs": average(timing.overhead_secs, timing.relay_jobs),
    })
}

#[derive(Clone, Debug)]
pub struct Activity {
    pub timestamp: f64,
    pub model: String,
    pub preference: String,
    pub caller: Option<String>,
    /// Dashboard client number (1-based, stable while the key lives) or None.
    pub client: Option<u32>,
    /// Underlying sticky key (explicit header or derived hash) for the tooltip.
    pub cache_key: Option<String>,
    pub status: u16,
    /// Id of the worker that served (or failed) the request; empty when the
    /// request never reached one.
    pub worker: String,
    /// That worker's name as it registered, kept on the entry so the
    /// dashboard can still name a worker that has since disconnected.
    pub worker_name: String,
    pub ms: u64,
    /// Monotonic activity-entry id (Feature B): assigned when the entry is
    /// recorded, stored on the lease, and used to find/enrich this entry in
    /// place when the job's Stats frame arrives. 0 = not assigned.
    pub id: u64,
    /// Completion tokens incl. reasoning from the Stats frame (null until
    /// Stats arrives; entries without Stats keep null).
    pub tokens: Option<u64>,
    /// Total backend job seconds from the Stats frame.
    pub secs: Option<f64>,
    /// Time-to-first-token seconds from the Stats frame.
    pub ttft: Option<f64>,
    /// Selection timing carried from the lease (Feature D), ms.
    pub queue_ms: Option<f64>,
    pub select_ms: Option<f64>,
    pub cache_ms: Option<f64>,
}

#[derive(Default)]
pub struct Counters {
    pub requests: u64,
    pub succeeded: u64,
    pub failed: u64,
    pub preempts: u64,
    pub reissued: u64,
    pub benchmarks: u64,
}

/// Dashboard client numbers by cache key, bounded to `MAX_CLIENT_KEYS`.
/// Each key remembers when it was last seen, and the least recently seen
/// key is dropped once the map is full, so a long-running hub does not keep
/// one entry per conversation forever.
#[derive(Default)]
struct ClientNumbers {
    /// cache key -> (client number, tick it was last seen)
    by_key: HashMap<String, (u32, u64)>,
    /// tick last seen -> cache key, oldest first
    by_seen: std::collections::BTreeMap<u64, String>,
    next_number: u32,
    tick: u64,
}

impl ClientNumbers {
    /// The number for `key`, assigning the next one on first sight.
    fn number(&mut self, key: &str) -> u32 {
        self.tick += 1;
        let tick = self.tick;
        if let Some((number, seen)) = self.by_key.get_mut(key) {
            self.by_seen.remove(seen);
            *seen = tick;
            self.by_seen.insert(tick, key.to_string());
            return *number;
        }
        while self.by_key.len() >= MAX_CLIENT_KEYS {
            let Some((_, oldest)) = self.by_seen.pop_first() else { break };
            self.by_key.remove(&oldest);
        }
        self.next_number = self.next_number.saturating_add(1).max(1);
        self.by_key.insert(key.to_string(), (self.next_number, tick));
        self.by_seen.insert(tick, key.to_string());
        self.next_number
    }

    /// The number already given to `key`, without marking it as seen.
    fn get(&self, key: &str) -> Option<u32> {
        self.by_key.get(key).map(|(number, _)| *number)
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.by_key.len()
    }

    /// `(number, key)` for each of `numbers` that is still remembered.
    fn keys_for(&self, numbers: &std::collections::HashSet<u32>) -> Vec<(u32, &str)> {
        self.by_key.iter()
            .filter(|(_, (number, _))| numbers.contains(number))
            .map(|(key, (number, _))| (*number, key.as_str()))
            .collect()
    }
}

#[derive(Default)]
struct Core {
    workers: HashMap<String, Arc<WorkerState>>,
    jobs: HashMap<String, Arc<Lease>>,
    /// cache key -> stable dashboard client number. Keys never leave the
    /// server; the UI shows only the number and reveals the key on hover.
    clients: ClientNumbers,
    /// probe lease id -> (worker_id, model) so responses map back
    probing: HashMap<String, (String, String)>,
    /// worker_id -> models currently being probed (dedupe)
    probing_models: HashMap<String, std::collections::HashSet<String>>,
    turn: u64,
    counters: Counters,
    activity: VecDeque<Activity>,
    /// Monotonic activity-entry id sequence (Feature B correlation).
    activity_seq: u64,
    /// Per-caller live allocation bookkeeping (contribution system). Aggregates
    /// ALL of a member's connections: opening more connections never raises
    /// entitlement (spec). Entries are removed when a caller's load returns to
    /// zero.
    caller_load: HashMap<String, CallerLoad>,
    /// worker_id -> (owner, name, counting) for the availability ticker:
    /// tracks which workers currently hold an open availability segment so
    /// transitions (connect/pause/suspend/disconnect) can be applied exactly
    /// once, including workers that vanish between ticks.
    avail_counting: HashMap<String, (String, String, bool)>,
    /// Query-signature failure tracker (comms capture, Dec 22 2026): the
    /// same logical query failing on multiple workers/attempts becomes a
    /// critical failure for admin payloads (critical_payload). Cheap map
    /// work — safe under the core lock.
    failures: Mutex<comms::FailureTracker>,
}

fn epoch() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or_default()
}

pub fn human_context(value: u64) -> String {
    if value >= 1024 * 1024 && value.is_multiple_of(1024 * 1024) {
        format!("{}M", value / (1024 * 1024))
    } else if value >= 1024 && value.is_multiple_of(1024) {
        format!("{}K", value / 1024)
    } else {
        value.to_string()
    }
}

pub struct RelayCore {
    inner: Mutex<Core>,
    pub waiting: AtomicUsize,
    /// Cache-affinity cooldown: a worker used within this window keeps its
    /// slots "held" so follow-up requests stay on the same machine (KV cache).
    pub cooldown_minutes: AtomicU64,
    usage: Arc<UsageStore>,
    ledger: Arc<LedgerStore>,
    /// Permanent earned-credit exchange ledger (contribution system):
    /// matched provider/requester entries for every actual exchange, with
    /// credit reservations. Balances never expire. Kept SEPARATE from the
    /// legacy permanent-credit ledger.
    pub exchange: Arc<ExchangeStore>,
    /// Rolling-window availability scores: verified throughput x eligible
    /// time. This IS the Capacity Allowance measure: permission to use
    /// compute capacity, proportional to contribution potential. Never
    /// converted to spendable credits.
    pub availability: Arc<AvailabilityStore>,
    /// Abuse-pattern monitoring (reciprocal traffic, disposable accounts,
    /// replays, self-service). Visibility only — not enforcement.
    pub abuse: Arc<AbuseMonitor>,
    /// Pause, strikes and suspension per (owner, worker name), kept across
    /// reconnects and relayd restarts (see `crate::worker_state`).
    pub worker_state: Arc<WorkerStateStore>,
    /// Earned-credit bump cooldown per worker in milliseconds (initialised
    /// from PREEMPT_COOLDOWN_SECS). Guards §5.2 #4.
    preempt_cooldown_ms: AtomicU64,
    /// Owner-affinity window in milliseconds (initialised from
    /// RELAY_OWNER_AFFINITY_SECS, see OWNER_AFFINITY_SECS).
    owner_affinity_ms: AtomicU64,
    /// Preemption slot-hold in milliseconds (initialised from
    /// RELAY_PREEMPT_HOLD_SECS, see PREEMPT_HOLD_SECS).
    preempt_hold_ms: AtomicU64,
    /// Sender for comms capture entries (Dec 22 2026): exactly one
    /// comms::CommsEntry per chat lease attempt, emitted in drop_lease.
    /// The consumer (relayd's drain task) holds the receiver; send errors
    /// are ignored — when nobody listens, capture is off.
    comms_tx: mpsc::UnboundedSender<comms::CommsEntry>,
    /// How many failovers one chat request may burn (RELAY_FAILOVER_ATTEMPTS,
    /// default 2) before the original error is delivered to the caller.
    failover_attempts: u32,
    /// Suspension rounds without recovery before a worker is auto-paused
    /// (RELAY_AUTO_PAUSE_SUSPENSIONS, default 3, 0 disables).
    auto_pause_suspensions: u32,
    changed: Notify,
}

impl RelayCore {
    /// `comms_tx` feeds the comms capture log (chat lease attempts); a
    /// dropped receiver disables capture silently. `failover_attempts` is
    /// the per-request failover budget (RELAY_FAILOVER_ATTEMPTS, default 2).
    #[allow(clippy::too_many_arguments)] // one argument per store
    pub fn new(usage: Arc<UsageStore>, ledger: Arc<LedgerStore>,
               exchange: Arc<ExchangeStore>, availability: Arc<AvailabilityStore>,
               abuse: Arc<AbuseMonitor>, worker_state: Arc<WorkerStateStore>,
               comms_tx: mpsc::UnboundedSender<comms::CommsEntry>,
               failover_attempts: u32) -> Arc<Self> {
        let core = Arc::new(Self {
            inner: Mutex::new(Core::default()),
            waiting: AtomicUsize::new(0),
            cooldown_minutes: AtomicU64::new(crate::protocol::DEFAULT_COOLDOWN_MINUTES),
            usage,
            ledger,
            exchange,
            availability,
            abuse,
            worker_state,
            preempt_cooldown_ms: AtomicU64::new(preempt_cooldown_ms()),
            owner_affinity_ms: AtomicU64::new(owner_affinity_ms()),
            preempt_hold_ms: AtomicU64::new(preempt_hold_ms()),
            comms_tx,
            failover_attempts,
            auto_pause_suspensions: auto_pause_suspensions(),
            changed: Notify::new(),
        });
        tokio::spawn(core.clone().reap_task());
        tokio::spawn(core.clone().availability_task());
        tokio::spawn(core.clone().vision_task());
        core
    }

    /// Change the owner-affinity window. Lets a test use a short window
    /// without setting RELAY_OWNER_AFFINITY_SECS for the whole process.
    pub fn set_owner_affinity_ms(&self, ms: u64) {
        self.owner_affinity_ms.store(ms, Ordering::Relaxed);
    }

    /// Change the preemption slot-hold (0 turns it off). Lets a test change
    /// it without setting RELAY_PREEMPT_HOLD_SECS for the whole process.
    pub fn set_preempt_hold_ms(&self, ms: u64) {
        self.preempt_hold_ms.store(ms, Ordering::Relaxed);
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Core> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Record a backend failure for this worker: one strike. At BAD_STRIKES
    /// consecutive strikes the worker is suspended (taken out of routing).
    /// Repeated suspensions back off exponentially — 300s, then 900s, 2700s,
    /// capped at SUSPEND_MAX_SECS — so a deterministically broken backend
    /// stops consuming client requests every five minutes. The ladder resets
    /// on a healthy job or an explicit dashboard un-pause. Failures reset to
    /// zero on the first success.
    pub fn note_failure(&self, worker: &Arc<WorkerState>, reason: &str) {
        let strikes = worker.failures.fetch_add(1, Ordering::Relaxed) + 1;
        worker.add_rank_strike(epoch() as u64);
        if strikes >= BAD_STRIKES {
            // Ladder: first suspension SUSPEND_SECS, each subsequent one
            // multiplies by SUSPEND_FACTOR up to SUSPEND_MAX_SECS. The count
            // is bumped only when the previous suspension has already ended
            // (a re-suspend while still suspended extends, not escalates).
            let now = epoch() as u64;
            let still_suspended = worker.suspended_until.load(Ordering::Relaxed) > now;
            let rung = if still_suspended {
                worker.suspensions.load(Ordering::Relaxed)
            } else {
                worker.suspensions.fetch_add(1, Ordering::Relaxed) + 1
            };
            let span = SUSPEND_SECS
                .saturating_mul(SUSPEND_FACTOR.saturating_pow(rung.saturating_sub(1)))
                .min(SUSPEND_MAX_SECS);
            let until = worker.suspended_until.swap(now + span, Ordering::Relaxed);
            if until <= now {
                worker.generation.fetch_add(1, Ordering::Relaxed);
            }
            // A busy worker can fail several jobs that were already
            // running when it hit the limit. Each one extends the same
            // suspension; only the first is worth a warning.
            if still_suspended {
                tracing::debug!(
                    "worker {} ({}) failed again while suspended ({reason}, {strikes} strikes); \
                     suspension extended to {span}s from now", worker.name, worker.id);
            } else {
                tracing::warn!(
                    "worker {} ({}) suspended as bad after {strikes} consecutive failures ({reason}); \
                     out of routing for {span}s (suspension #{rung}, backoff ladder resets on recovery)",
                    worker.name, worker.id);
            }
            // Auto-quarantine (Dec 22 2026, Doug): a worker that has cycled
            // through `auto_pause_suspensions` suspension ROUNDS without a
            // single success is deterministically broken (dead backend,
            // wedged engine). The backoff ladder alone re-admits it forever
            // at the 1h cap — aaron-pc burned jobs all day that way. Pause
            // it exactly like a manual dashboard pause: out of routing until
            // a human un-pauses (toggle also clears strikes/ladder).
            let auto_pause = self.auto_pause_suspensions;
            if !still_suspended && auto_pause > 0 && rung >= auto_pause {
                worker.paused.store(true, Ordering::Relaxed);
                self.remember_worker(worker);
                tracing::warn!(
                    "worker {} ({}) AUTO-PAUSED after {rung} suspension rounds without recovery; \
                     out of routing until un-paused on the dashboard",
                    worker.name, worker.id);
            }
        }
        self.changed.notify_waiters();
    }

    /// A worker Error frame with reason "timeout": its backend sent nothing
    /// for 300s. One is tolerated as a long prefill. TIMEOUT_STRIKES in a
    /// row is a wedged backend (hung CUDA, deadlocked engine): that
    /// timeout strikes for the whole run so far, and every later one in the
    /// run strikes too, so BAD_STRIKES timeouts in a row suspend it.
    fn note_timeout(&self, worker: &Arc<WorkerState>) {
        let run = worker.timeouts.fetch_add(1, Ordering::Relaxed) + 1;
        let strikes = match run {
            n if n < TIMEOUT_STRIKES => 0,
            n if n == TIMEOUT_STRIKES => TIMEOUT_STRIKES,
            _ => 1,
        };
        if strikes == 0 {
            tracing::info!(
                worker = %worker.name,
                "job exceeded the overall time budget (maybe a long query); not counted as a failure yet"
            );
        }
        for _ in 0..strikes {
            self.note_failure(worker, "repeated_timeout");
        }
    }

    /// Clear failure strikes AND any suspension on evidence the worker is
    /// serving again: one healthy completed job fully recovers it. Without
    /// clearing suspended_until here, a suspended worker could never earn
    /// its way back (nothing routes to it, so no success can arrive except
    /// a pinned probe, and the decay timer alone would leave strikes intact
    /// for the next failure to re-suspend instantly).
    pub fn note_success(&self, worker: &Arc<WorkerState>) {
        worker.timeouts.store(0, Ordering::Relaxed);
        let strikes = worker.failures.swap(0, Ordering::Relaxed);
        let was_suspended = worker.suspended_until.swap(0, Ordering::Relaxed) > epoch() as u64;
        let ladder = worker.suspensions.swap(0, Ordering::Relaxed);
        if strikes > 0 || was_suspended || ladder > 0 {
            tracing::info!(
                "worker {} ({}) recovered after a healthy response (cleared {} strikes{}, \
                 backoff ladder reset from {})",
                worker.name, worker.id, strikes,
                if was_suspended { " and its suspension" } else { "" }, ladder);
        }
    }

    /// Every 15 seconds, reap the leases whose worker has gone silent for
    /// LEASE_REAP (or that are older than LEASE_MAX).
    async fn reap_task(self: Arc<Self>) {
        let mut tick = tokio::time::interval(Duration::from_secs(15));
        loop {
            tick.tick().await;
            self.reap(LEASE_REAP, LEASE_MAX).await;
            self.remember_live_workers();
        }
    }

    /// Drop leases whose worker has not reported anything for `idle_limit`,
    /// or that have run longer than `age_limit`, freeing the slot and
    /// failing the still-waiting client, so a wedged job cannot pin a
    /// worker's slot forever. Dec 22 2026: a reaped CHAT lease that is
    /// still failover-eligible (nothing delivered, budget left) is
    /// seamlessly reissued on another worker instead.
    async fn reap(self: &Arc<Self>, idle_limit: Duration, age_limit: Duration) {
        let doomed: Vec<Arc<Lease>> = {
            let core = self.lock();
            core.jobs.values()
                .filter(|lease| lease.idle() > idle_limit || lease.started.elapsed() > age_limit)
                .cloned()
                .collect()
        };
        for lease in doomed {
            if self.failover_eligible(&lease) {
                // The worker went silent and nothing has reached the
                // client yet; the reaper still strikes the worker (a wedged machine must not
                // keep serving) but the caller gets a fresh attempt.
                let worker = {
                    let core = self.lock();
                    core.workers.get(&lease.worker).cloned()
                };
                if let Some(worker) = &worker {
                    self.note_hang_failure(&lease, worker, "timeout");
                    self.note_failure(worker, "relay_reaped");
                }
                self.set_outcome(&lease, "reaped");
                self.failover(&lease, "timeout", "The worker did not respond in time.").await;
            } else {
                self.abandon(&lease);
                self.fail_session(&lease.session, RelayError::new(
                    504, "timeout", "The worker did not respond in time."));
            }
        }
    }

    /// Fold worker eligibility + verified throughput into the rolling
    /// availability score on a fixed tick (contribution system, spec §3).
    ///
    /// A worker accrues score only while it is ELIGIBLE: connected, not paused
    /// (private use), and not suspended (repeatedly refusing/failing requests).
    /// Offline, paused, and suspended time earns nothing. Each interval is
    /// scored with the throughput applicable at that time — a new benchmark
    /// never rewrites older segments (no retroactive re-benchmarking). New
    /// members begin earning immediately after verification; there is no
    /// minimum history. Availability earns the basic share during competition
    /// and is NEVER converted into spendable credits.
    async fn availability_task(self: Arc<Self>) {
        let mut tick = tokio::time::interval(AVAIL_TICK);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            // Compute the begin/end/rebase transitions under the core lock, then
            // apply them to the availability store outside it (the store has its
            // own mutex; we never hold both at once).
            let actions: Vec<(String, String, f64, AvailTick)> = {
                let mut core = self.lock();
                let bar = self.ledger.bar();
                let now_epoch = epoch() as u64;
                let mut actions = Vec::new();
                // Workers that vanished since the last tick: close their open
                // segments so offline time stops counting immediately.
                let gone: Vec<(String, String)> = core.avail_counting.iter()
                    .filter(|(id, _)| !core.workers.contains_key(*id))
                    .map(|(_, (owner, name, _))| (owner.clone(), name.clone()))
                    .collect();
                for (owner, name) in gone {
                    actions.push((owner, name, 0.0, AvailTick::End));
                }
                let live_ids: std::collections::HashSet<String> =
                    core.workers.keys().cloned().collect();
                core.avail_counting.retain(|id, _| live_ids.contains(id));
                // Snapshot worker identity/eligibility first: iterating
                // core.workers while mutating core.avail_counting conflicts
                // through the MutexGuard deref.
                let snapshot: Vec<(String, Arc<WorkerState>)> = core.workers.iter()
                    .map(|(id, w)| (id.clone(), w.clone()))
                    .collect();
                for (id, w) in snapshot {
                    let eligible = !w.closing.load(Ordering::Relaxed)
                        && !w.paused.load(Ordering::Relaxed)
                        && w.suspended_until.load(Ordering::Relaxed) <= now_epoch;
                    let entry = core.avail_counting
                        .entry(id.clone())
                        .or_insert_with(|| (w.owner.clone(), w.name.clone(), false));
                    entry.0 = w.owner.clone();
                    entry.1 = w.name.clone();
                    let counting = entry.2;
                    let tps = w.effective_tps(bar);
                    if eligible && !counting {
                        entry.2 = true;
                        actions.push((w.owner.clone(), w.name.clone(), tps, AvailTick::Begin));
                    } else if !eligible && counting {
                        entry.2 = false;
                        actions.push((w.owner.clone(), w.name.clone(), 0.0, AvailTick::End));
                    } else if eligible && counting {
                        actions.push((w.owner.clone(), w.name.clone(), tps, AvailTick::Rebase));
                    }
                }
                actions
            };
            // begin/end/tick scan and prune every stored segment (up to the
            // cap), so apply the actions on a blocking thread instead of
            // stalling the runtime.
            let availability = self.availability.clone();
            let applied = tokio::task::spawn_blocking(move || {
                let now = epoch();
                for (owner, name, tps, action) in actions {
                    match action {
                        AvailTick::Begin => availability.begin(&owner, &name, tps, now),
                        AvailTick::End => availability.end(&owner, &name, now),
                        AvailTick::Rebase => availability.tick(&owner, &name, tps, now),
                    }
                }
            });
            let _ = applied.await;
        }
    }

    /// True when `owner` has at least one connected (non-closing) worker. Used
    /// by the contribution gate: an owner with their own capacity online is
    /// always exempt from contribution-based access controls.
    pub fn has_connected_worker(&self, owner: &str) -> bool {
        let core = self.lock();
        core.workers.values()
            .any(|w| w.owner == owner && !w.closing.load(Ordering::Relaxed))
    }

    /// Single canonical "Earned Credits" number for `owner` (design D5):
    /// exchange balance + contribution-ledger spendable. Both stores remain
    /// the source of truth underneath — no migration; their SUM is the one
    /// user-facing number that the access gate, scheduler classification,
    /// dashboard JSON, and spend checks all key off.
    pub fn earned_credits(&self, owner: &str) -> f64 {
        self.exchange.balance(owner)
            + self.ledger.owner(owner).map(|o| o.spendable()).unwrap_or(0.0)
    }

    /// Live network-capacity snapshot for the dashboard (spec: "the number of
    /// tokens available and the number of workers available at the current
    /// time, based on the current network usage"). Throughput uses each
    /// unpaused worker's measured chat speed × free slots; workers with no
    /// measured chat job contribute 0 (the benchmark probe is not used).
    /// Paused and closing workers are excluded from availability but still
    /// counted as online.
    pub fn capacity(&self) -> CapacityInfo {
        let core = self.lock();
        let mut info = CapacityInfo::default();
        let mut slot_tok_s_total = 0.0;
        for w in core.workers.values() {
            if w.closing.load(Ordering::Relaxed) {
                continue;
            }
            info.workers_online += 1;
            // A suspended worker takes no jobs, so its slots are not free
            // capacity (the card said "18/18 free" with 8 of them suspended).
            if w.paused.load(Ordering::Relaxed) || Self::suspended_now(w) {
                continue;
            }
            let slots = w.slots as usize;
            let busy = w.job_count.load(Ordering::Relaxed).min(slots);
            info.total_slots += slots;
            info.busy_slots += busy;
            let free = slots - busy;
            if free > 0 {
                info.workers_available += 1;
            }
            info.available_slots += free;
            let tps = w.measured_tok_s().unwrap_or(0.0);
            info.available_tok_s += tps * free as f64;
            slot_tok_s_total += tps * slots as f64;
        }
        // Same weighting as available_tok_s. Adding plain tps here put a
        // per-worker total next to a per-slot "free" figure, and the card
        // showed "169.1 / 47.3 tok/s free".
        info.total_tok_s = slot_tok_s_total;
        // Idle shares (dashboard "network available right now"): throughput
        // weighted by slots so a 2-slot worker counts its full capacity.
        info.idle_tok_s_pct = if slot_tok_s_total > 0.0 {
            (info.available_tok_s / slot_tok_s_total * 100.0).clamp(0.0, 100.0)
        } else {
            0.0
        };
        info.idle_slots_pct = if info.total_slots > 0 {
            (info.available_slots as f64 / info.total_slots as f64 * 100.0).clamp(0.0, 100.0)
        } else {
            0.0
        };
        info
    }

    /// Members currently holding at least one active lease — the set of
    /// requesters the scheduler's contention math competes against. Empty
    /// when nobody is requesting right now (the dashboard's Open Network
    /// Capacity "right now" estimate keys off this: a sole requester can
    /// use all idle capacity).
    pub fn active_requesters(&self) -> Vec<String> {
        let core = self.lock();
        core.caller_load.iter()
            .filter(|(_, load)| load.active > 0)
            .map(|(member, _)| member.clone())
            .collect()
    }

    /// Contribution overview for the dashboard (admin view): per-owner
    /// availability score (the Capacity Allowance measure), online status,
    /// PERMANENT earned-credit balance, and the abuse-monitor summary.
    /// Matches the frontend contract exactly.
    pub fn contribution_overview(&self) -> serde_json::Value {
        use serde_json::json;
        // Union of owners known to any contribution system.
        let mut owners: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        {
            let core = self.lock();
            for owner in core.caller_load.keys() {
                owners.insert(owner.clone());
            }
        }
        for owner in self.availability.scores().keys() {
            owners.insert(owner.clone());
        }
        for owner in self.exchange.participants() {
            owners.insert(owner.clone());
        }
        for owner in self.ledger.owner_names() {
            owners.insert(owner.clone());
        }
        let now = epoch();
        let mut owner_rows = Vec::new();
        for owner in &owners {
            let exchange_balance = self.exchange.balance_at(owner, now);
            let contribution_spendable = self.ledger.owner(owner)
                .map(|o| o.spendable()).unwrap_or(0.0);
            let reserved = self.exchange.outstanding_reserved(owner);
            owner_rows.push(json!({
                "owner": owner,
                "availability_score": self.availability.score_at(owner, now),
                "uptime_pct": self.availability.uptime_at(owner, now).pct,
                "online": self.availability.is_online_at(owner, now),
                // Single canonical Earned Credits number (design D5) with an
                // audit breakdown; replaces the separate exchange-balance and
                // legacy-spendable columns (design §6.1).
                "earned_credits": self.earned_credits(owner),
                "earned_breakdown": {
                    "exchange": exchange_balance,
                    "contribution": contribution_spendable,
                },
                "supplied_total": self.exchange.supplied_total(owner),
                "consumed_total": self.exchange.consumed_total(owner),
                "reserved": reserved,
            }));
        }
        let abuse = self.abuse.summary_json();
        json!({
            "window_secs": self.availability.window_secs() as u64,
            "owners": owner_rows,
            "abuse": abuse,
        })
    }

    /// Save `worker`'s pause and health state under its (owner, name).
    fn remember_worker(&self, worker: &WorkerState) {
        self.worker_state.remember(&worker.owner, &worker.name, worker.retained(), epoch() as u64);
    }

    /// Save the state of every connected worker. Run each reap tick so a
    /// relayd restart loses at most a few seconds of it.
    fn remember_live_workers(&self) {
        // While a reconnect overlaps its old socket, both are registered.
        // The reconnect inherited the old one's generation plus one, so the
        // highest generation is the connection whose state is current.
        let mut newest: HashMap<(&str, &str), &Arc<WorkerState>> = HashMap::new();
        let core = self.lock();
        for worker in core.workers.values().filter(|w| !w.closing.load(Ordering::Relaxed)) {
            let slot = newest.entry((&worker.owner, &worker.name)).or_insert(worker);
            if worker.generation.load(Ordering::Relaxed) > slot.generation.load(Ordering::Relaxed) {
                *slot = worker;
            }
        }
        let live: Vec<Arc<WorkerState>> = newest.into_values().cloned().collect();
        drop(core);
        for worker in live {
            self.remember_worker(&worker);
        }
    }

    pub fn attach(&self, mut worker: WorkerState) -> Result<Arc<WorkerState>, RelayError> {
        // Read before taking the core lock: the two locks never nest.
        let recalled = self.worker_state.recall(&worker.owner, &worker.name, epoch() as u64);
        let mut core = self.lock();
        if core.workers.len() >= MAX_WORKERS {
            return Err(RelayError::new(503, "relay_full", "The relay already has the maximum number of workers."));
        }
        worker.id = uuid::Uuid::new_v4().to_string();
        // Bad workers stay bad across reconnects: if a worker with the same
        // name + owner was suspended, the replacement inherits its failures
        // and suspension so flapping reconnects cannot launder bad state.
        // With no live twin, the state saved when it disconnected (or before
        // relayd restarted) is used instead.
        let mut has_twin = false;
        for existing in core.workers.values() {
            if existing.name == worker.name && existing.owner == worker.owner {
                has_twin = true;
                worker.failures.store(existing.failures.load(Ordering::Relaxed), Ordering::Relaxed);
                *worker.strike_times.lock().unwrap_or_else(|e| e.into_inner()) =
                    existing.strike_times.lock().unwrap_or_else(|e| e.into_inner()).clone();
                worker.timeouts.store(existing.timeouts.load(Ordering::Relaxed), Ordering::Relaxed);
                worker.suspended_until.store(existing.suspended_until.load(Ordering::Relaxed), Ordering::Relaxed);
                worker.suspensions.store(existing.suspensions.load(Ordering::Relaxed), Ordering::Relaxed);
                // Inherit the connection/pause/last-request identity too:
                // a flapping worker must not appear "brand new" (blank last
                // request, forced-online) on every reconnect — the dashboard
                // should show one continuous machine.
                worker.connected_at = existing.connected_at;
                worker.last_request.store(existing.last_request.load(Ordering::Relaxed), Ordering::Relaxed);
                // The owner-affinity window survives reconnects too: a
                // flapping worker must not immediately hand its warm cache
                // to borrowed traffic.
                worker.owner_last_used_ms.store(
                    existing.owner_last_used_ms.load(Ordering::Relaxed), Ordering::Relaxed);
                worker.paused.store(existing.paused.load(Ordering::Relaxed), Ordering::Relaxed);
                worker.last_client.store(existing.last_client.load(Ordering::Relaxed), Ordering::Relaxed);
                worker.generation.store(existing.generation.load(Ordering::Relaxed) + 1, Ordering::Relaxed);
                // Cumulative hang failures are a lifetime total: a flapping
                // reconnect must not launder them either.
                worker.hang_failures.store(existing.hang_failures.load(Ordering::Relaxed), Ordering::Relaxed);
                tracing::warn!(
                    "reconnecting worker {} (owner {}) inherits {} failure strikes / suspension until {} (pause + last-request state kept)",
                    worker.name, worker.owner,
                    existing.failures.load(Ordering::Relaxed), existing.suspended_until.load(Ordering::Relaxed));
                // The older connection may be a ghost left by the drop that
                // caused this reconnect. Make it prove it is alive now
                // rather than at the next ping stall.
                existing.liveness_check.notify_one();
            }
        }
        if let (false, Some(state)) = (has_twin, recalled) {
            worker.restore(&state);
            // Only a worker that comes back paused, struck or suspended is
            // worth a warning; a clean saved state is routine.
            if state.paused || state.failures > 0 || state.suspended_until > epoch() as u64 {
                tracing::warn!(
                    "worker {} (owner {}) reconnected with its saved state: paused={}, {} failure strikes, \
                     suspended until {}", worker.name, worker.owner, state.paused, state.failures,
                    state.suspended_until);
            } else {
                tracing::info!("worker {} (owner {}) reconnected with a clean saved state",
                               worker.name, worker.owner);
            }
        }
        let worker = Arc::new(worker);
        core.workers.insert(worker.id.clone(), worker.clone());
        self.changed.notify_waiters();
        Ok(worker)
    }

    /// True when a worker with this id is connected. A cheap check for the
    /// request path: it does not build the dashboard status.
    pub fn has_worker(&self, id: &str) -> bool {
        self.lock().workers.contains_key(id)
    }

    /// True when `owner` has a connected worker that is not paused.
    pub fn has_unpaused_worker_for(&self, owner: &str) -> bool {
        self.lock().workers.values()
            .any(|w| w.owner == owner && !w.paused.load(Ordering::Relaxed))
    }

    /// Stable 1-based client number for a cache key, assigning a new one on
    /// first sight. Takes the core lock.
    pub fn client_number(&self, key: &str) -> u32 {
        self.lock().clients.number(key)
    }

    fn lease_locked(&self, session: Arc<Session>, worker: &Arc<WorkerState>,
                    allocation: Allocation, reservation: Option<String>,
                    core: &mut Core,
                    selection: Option<SelectionTiming>) -> Arc<Lease> {
        core.turn += 1;
        worker.last_assigned.store(core.turn, Ordering::Relaxed);
        // "Last request" and the cache cooldown follow user requests only.
        // The hub's own vision probe and benchmark are not conversations,
        // so they must not make a fresh worker look warm.
        if session.kind == JobKind::Chat {
            worker.last_request.store(epoch() as u64, Ordering::Relaxed);
        }
        // Owner-affinity window (Feature 1): the owner's own dispatch
        // anchors the window at dispatch time; a healthy completion
        // refreshes it so long jobs anchor at completion instead.
        if session.caller.as_deref() == Some(worker.owner.as_str()) {
            worker.owner_last_used_ms.store((epoch() * 1000.0) as u64, Ordering::Relaxed);
        }
        // Preemption slot-hold (Feature 2): a hold placed for this session
        // (owner-recall preemption) is consumed by the lease.
        {
            let mut hold = worker.hold.lock().unwrap_or_else(|e| e.into_inner());
            if hold.as_ref().is_some_and(|(sid, _)| sid == &session.id) {
                *hold = None;
            }
        }
        // Set allocation/reservation BEFORE wrapping in Arc (immutable there).
        session.tried.lock().unwrap_or_else(|e| e.into_inner()).insert(worker.id.clone());
        let mut lease = Lease::new(session.clone(), worker.id.clone());
        lease.allocation = allocation;
        lease.selection = selection;
        if let Some(sel) = selection {
            *worker.last_selection.lock().unwrap_or_else(|e| e.into_inner()) = Some(sel);
        }
        // Comms capture: this lease's attempt ordinal (1 = first attempt)
        // and the worker's display name, both read in drop_lease when the
        // entry is emitted (the worker may be gone by then).
        lease.attempt = session.attempts.load(Ordering::Relaxed).saturating_add(1);
        lease.worker_name = worker.name.clone();
        if reservation.is_some() {
            *lease.reservation.get_mut().unwrap_or_else(|e| e.into_inner()) = reservation;
        }
        let lease = Arc::new(lease);
        core.jobs.insert(lease.id.clone(), lease.clone());
        worker.job_count.fetch_add(1, Ordering::Relaxed);
        // Caller bookkeeping (contribution system): aggregate by caller so
        // additional connections never raise entitlement.
        if let Some(caller) = lease.session.caller.clone() {
            let load = core.caller_load.entry(caller).or_default();
            load.active += 1;
            match allocation {
                Allocation::Avail => load.avail += 1,
                Allocation::Credit => load.credit += 1,
                _ => {}
            }
        }
        if let Some(key) = lease.session.cache_key.clone() {
            let number = core.clients.number(&key);
            worker.last_client.store(number, Ordering::Relaxed);
        }
        self.changed.notify_waiters();
        lease
    }

    fn drop_lease(&self, lease: &Arc<Lease>, core: &mut Core) {
        if core.jobs.remove(&lease.id).is_some() {
            if let Some(worker) = core.workers.get(&lease.worker) {
                worker.job_count.fetch_sub(1, Ordering::Relaxed);
            }
            // Caller bookkeeping + reservation release (contribution system).
            if let Some(caller) = lease.session.caller.clone()
                && let Some(load) = core.caller_load.get_mut(&caller)
            {
                load.active = load.active.saturating_sub(1);
                match lease.allocation {
                    Allocation::Avail => load.avail = load.avail.saturating_sub(1),
                    Allocation::Credit => load.credit = load.credit.saturating_sub(1),
                    _ => {}
                }
                if load.active == 0 && load.avail == 0 && load.credit == 0 {
                    core.caller_load.remove(&caller);
                }
            }
            // A credit reservation that never reached completion stats is
            // released here, so a hold can never leak (spec: reconcile).
            if lease.allocation == Allocation::Credit {
                let rid = lease.reservation.lock().unwrap_or_else(|e| e.into_inner()).take();
                if let Some(rid) = rid {
                    self.exchange.release(&rid);
                }
            }
            // Comms capture (Dec 22 2026): exactly one entry per CHAT lease
            // attempt, emitted where the lease actually dies. The request
            // excerpt was precomputed in Session::new (bounded walk, done
            // before any lock); only the reply excerpt is assembled here —
            // capped at 8 KiB of already-accumulated bytes, a lossy-UTF-8
            // walk under the core lock that stays bounded by construction.
            if lease.session.kind == JobKind::Chat {
                let client = lease.session.cache_key.as_deref()
                    .map(|key| core.clients.number(key));
                let reply = if lease.accumulated_too_big.load(Ordering::Relaxed) {
                    "…[reply too large]".to_string()
                } else {
                    let bytes = lease.accumulated.lock().unwrap_or_else(|e| e.into_inner());
                    let capped: Vec<u8> = bytes.iter().copied().take(8192).collect();
                    String::from_utf8_lossy(&capped).into_owned()
                };
                let outcome = lease.outcome.lock().unwrap_or_else(|e| e.into_inner())
                    .clone().unwrap_or_else(|| "abandoned".to_string());
                let ms = lease.started.elapsed().as_millis() as u64;
                // One line per attempt in the hub log, so a worker that keeps
                // failing can be found even with the comms log turned off.
                // status=0 means the worker never sent headers.
                tracing::info!(
                    worker = %lease.worker_name, worker_id = %lease.worker,
                    status = lease.status.load(Ordering::Relaxed), ms,
                    attempt = lease.attempt, outcome = %outcome,
                    model = %lease.session.model, "chat lease finished");
                let _ = self.comms_tx.send(comms::CommsEntry {
                    ts: epoch(),
                    lease: lease.id.clone(),
                    worker: lease.worker_name.clone(),
                    worker_id: lease.worker.clone(),
                    client,
                    caller: lease.session.caller.clone(),
                    model: lease.session.model.clone(),
                    attempt: lease.attempt,
                    request: lease.session.request_text.clone(),
                    outcome,
                    reply,
                    ms,
                });
            }
            self.changed.notify_waiters();
        }
    }

    /// Remove the worker and resolve every in-flight lease on it. Dec 22
    /// 2026: chat leases that are still failover-eligible (nothing delivered
    /// Close a live worker connection by id: removes it from routing and
    /// terminates its WebSocket (the per-connection loop watches `closing`).
    /// Returns true when the id was connected. This is the same path the
    /// failover/reaper machinery uses to drop a wedged worker.
    pub fn close_worker_by_id(self: &Arc<Self>, worker_id: &str) -> bool {
        let worker = {
            let core = self.lock();
            core.workers.get(worker_id).cloned()
        };
        match worker {
            Some(worker) => {
                self.close_worker(&worker);
                true
            }
            None => false,
        }
    }

    /// Removes a worker: every in-flight lease eligible for failover
    /// (not yet started to the client, budget left, not already being failed
    /// over) is seamlessly reissued on another worker; everything else keeps
    /// the current 502 worker_disconnected.
    pub fn close_worker(self: &Arc<Self>, worker: &Arc<WorkerState>) {
        for lease in self.close_worker_sync(worker) {
            // The lease is already dropped, so its wait_release returns
            // immediately and the reissue proceeds on a fresh worker.
            self.spawn_failover(lease, "worker_disconnected", "The worker disconnected.", None);
        }
        self.changed.notify_waiters();
    }

    /// The synchronous part of [`RelayCore::close_worker`]: removes the
    /// worker, does hang bookkeeping, drops every lease on it, and fails
    /// every session that is NOT being failed over. Returns the
    /// failover-eligible leases (already dropped, outcome set) whose
    /// sessions the caller should reissue ([`RelayCore::close_worker`]
    /// spawns their failovers).
    fn close_worker_sync(&self, worker: &Arc<WorkerState>) -> Vec<Arc<Lease>> {
        worker.closing.store(true, Ordering::Relaxed);
        let (doomed, has_twin): (Vec<Arc<Lease>>, bool) = {
            let mut core = self.lock();
            core.workers.remove(&worker.id);
            let has_twin = core.workers.values()
                .any(|w| w.owner == worker.owner && w.name == worker.name);
            core.probing_models.remove(&worker.id);
            core.probing.retain(|_, (wid, _)| wid != &worker.id);
            let doomed = core.jobs.values()
                .filter(|lease| lease.worker == worker.id)
                .cloned()
                .collect();
            (doomed, has_twin)
        };
        // A live twin (the reconnect that replaced this socket) already
        // carries the state and may have changed it since; only the last
        // connection of a machine saves it.
        if !has_twin {
            self.remember_worker(worker);
        }
        let mut reissue: Vec<Arc<Lease>> = Vec::new();
        for lease in doomed {
            let already_failing_over = lease.failovering.load(Ordering::Relaxed);
            if !already_failing_over && lease.session.kind == JobKind::Chat {
                // Hang-failure bookkeeping for the dead attempt. The worker
                // is already off the registry, so its Arc comes from the
                // parameter — do NOT hold the core lock here.
                self.note_hang_failure(&lease, worker, "worker_disconnected");
            }
            let eligible = !already_failing_over && self.failover_eligible(&lease);
            {
                let mut core = self.lock();
                // Mid-stream too: the hub log and comms log used to call a
                // job cut off by a dropped worker "abandoned".
                if !already_failing_over {
                    self.set_outcome(&lease, "worker_disconnected");
                }
                self.drop_lease(&lease, &mut core);
            }
            if eligible {
                reissue.push(lease);
            } else if !already_failing_over {
                lease.abandoned.store(true, Ordering::Relaxed);
                self.fail_session(&lease.session, RelayError::new(
                    502, "worker_disconnected", "The worker disconnected."));
            }
            // already_failing_over && !eligible: an in-flight failover owns
            // this session — it continues its own reissue after the worker
            // teardown; nothing else may fail it here.
        }
        reissue
    }

    pub fn record_stats(&self, lease: &Arc<Lease>, tokens: u64, seconds: f64,
                        prompt: Option<u64>, cached: Option<u64>, ttft: Option<f64>) {
        // Stash the backend job time for relay-side lifecycle reconciliation
        // (recorded when the lease completes cleanly — see record_lifecycle).
        // Stored unconditionally; sanity is enforced at reconciliation time.
        *lease.backend_secs.lock().unwrap_or_else(|e| e.into_inner()) = Some(seconds);
        // Feature B: enrich the correlated activity-ring entry.
        self.correlate_activity(lease, tokens, seconds, ttft);
        // Core level: the canonical effective speed for this call, computed
        // ONCE from the per-call core elements (tokens / FULL backend work
        // time = prefill + cache + inference). Every consumer downstream —
        // the worker-table samples, the credit ledger, the exchange
        // valuation — draws from this single measurement, so the network bar
        // and each job's s_eff are built from the same elements and are
        // apples-to-apples by construction (Doug, Dec 19). The SAME `seconds`
        // value is what record_lifecycle reconciles against relay-side time,
        // so pricing speed and timing observability share one core
        // measurement by construction.
        let core_speed = effective_speed(tokens, seconds);
        if tokens > 0 && seconds.is_finite() && seconds > 0.0 && seconds <= JOB.as_secs_f64() {
            let worker = {
                let core = self.lock();
                core.workers.get(&lease.worker).cloned()
            };
            if let Some(worker) = worker {
                worker.record(lease.kind, core_speed);
                if lease.kind == JobKind::Benchmark && core_speed.is_finite() && core_speed > 0.0 && core_speed <= MAX_SPEED {
                    let mut core = self.lock();
                    core.counters.benchmarks += 1;
                }
            }
        }
        // Prefill-speed sample (chat jobs only): prompt tokens processed per
        // second of time-to-first-token. Only newer workers report ttft;
        // old workers simply never fill this deque.
        if lease.kind == JobKind::Chat
            && let (Some(prompt), Some(ttft)) = (prompt, ttft)
            && prompt > 0
            && ttft.is_finite()
            && ttft > 0.0
            && ttft < seconds
            && let Some(worker) = {
                let core = self.lock();
                core.workers.get(&lease.worker).cloned()
            }
        {
            worker.record_prefill(prompt as f64 / ttft);
            // Time-allocation totals (owner dashboard, Dec 19
            // 2026): the same ttft splits this job's wall clock
            // into prefill (ttft) and generation (seconds − ttft).
            // Guarded by the job budget like the speed samples so
            // a wedged worker cannot poison the split.
            if seconds.is_finite() && seconds <= JOB.as_secs_f64() {
                worker.record_timing(ttft, seconds - ttft, Some(prompt), tokens);
            }
        }
        if (tokens > 0 || prompt.is_some())
            && let Some(key_id) = lease.session.key_id.as_deref()
        {
            self.usage.record(key_id, prompt, tokens, cached);
        }
        // Per-worker prompt-cache stats for the dashboard. Only chat jobs
        // count (probes/benchmarks are synthetic traffic).
        if lease.kind == JobKind::Chat
            && let Some(worker) = {
                let core = self.lock();
                core.workers.get(&lease.worker).cloned()
            }
        {
            let warm = lease.warm_score.load(Ordering::Relaxed) >= 1;
            let mut stats = worker.cache_stats.lock().unwrap_or_else(|e| e.into_inner());
            stats.note(prompt, cached, tokens);
            if warm {
                stats.routed_warm += 1;
            }
        }
        // Multi-model normalization (Dec 20 2026): all accounting is
        // denominated in baseline-model-equivalent units. The ratio for this
        // job's requested model is computed ONCE, BEFORE this job's own model
        // stats land, so a job never normalizes against itself (same "score
        // against the bar before it lands" rule as credits). Both pricing
        // paths below — the contribution ledger and the exchange valuation —
        // use this same ratio, so they price work identically. Worker speed/
        // timing samples above stay on RAW measured speeds: normalization is
        // an accounting concept only.
        let chat_accounting = lease.kind == JobKind::Chat && tokens > 0
            && seconds.is_finite() && seconds > 0.0;
        let norm_ratio = if chat_accounting {
            self.ledger.normalization_ratio(&lease.session.model)
        } else {
            1.0
        };
        // Contribution ledger: chat jobs earn speed-weighted credits for the
        // worker's owner (Doug's exchange-system design, Dec 15 2026).
        if chat_accounting {
            let s_adj = core_speed * norm_ratio;
            if let Some(owner) = {
                let core = self.lock();
                core.workers.get(&lease.worker).map(|w| w.owner.clone())
            } {
                self.ledger.record_job(&owner, tokens, seconds, s_adj, ttft);
            }
            // Per-model RAW stats (tokens/seconds/jobs) land AFTER the ratio
            // was computed: this job's own speed must not move the average it
            // is normalized against.
            self.ledger.record_model_stats(&lease.session.model, tokens, seconds);
        }
        // Consumption tracking (Doug, Dec 16): record what the CALLER used,
        // split by whether the job ran on the caller's OWN worker or on
        // someone else's. The other-server bucket feeds the surplus
        // dual-bound demand cap; the own-server bucket is display-only and
        // is never restricted — your own machines are always yours to use.
        if lease.kind == JobKind::Chat
            && tokens > 0
            && let Some(caller) = lease.session.caller.as_deref()
        {
            let serving_owner = {
                let core = self.lock();
                core.workers.get(&lease.worker).map(|w| w.owner.clone())
            };
            if let Some(serving_owner) = serving_owner {
                if serving_owner == caller {
                    self.ledger.record_own_consumption(caller, tokens);
                } else {
                    self.ledger.record_consumption(caller, tokens);
                }
            }
        }
        // Exchange ledger (contribution system, spec §4-§6): settle any credit
        // reservation held for this request, then record the actual exchange as
        // a matched provider/requester pair. Valuation reuses the same
        // bar-based pricing as the legacy ledger (credit_value), so exchange
        // credits and legacy credits price work identically. Self-service
        // (provider == requester) earns no net reward and is surfaced to the
        // abuse monitor instead. Dedupe by lease id makes a re-delivered Stats
        // frame (or replay) harmless — restart safety (spec test #14).
        if chat_accounting {
            if lease.allocation == Allocation::Credit {
                let rid = lease.reservation.lock().unwrap_or_else(|e| e.into_inner()).take();
                if let Some(rid) = rid {
                    // Settlement releases the hold; the exchange entry below is
                    // the actual deduction (no double-charge, spec §10).
                    self.exchange.settle(&rid);
                }
            }
            if let Some(caller) = lease.session.caller.as_deref() {
                let serving_owner = {
                    let core = self.lock();
                    core.workers.get(&lease.worker).map(|w| w.owner.clone())
                };
                if let Some(serving_owner) = serving_owner {
                    // Same canonical measurement AND the same normalization
                    // ratio as the contribution ledger above: exchange credits
                    // price work identically to ledger credits (spec §4).
                    let credits = self.ledger.credit_value(tokens, core_speed * norm_ratio);
                    let ts = epoch();
                    let outcome = self.exchange.record_exchange(
                        &serving_owner, caller, credits, &lease.id);
                    match outcome {
                        crate::exchange::RecordOutcome::Recorded => {
                            self.abuse.note_exchange(&serving_owner, caller, credits, ts);
                        }
                        crate::exchange::RecordOutcome::Duplicate => {
                            self.abuse.note_duplicate(&lease.id, ts);
                        }
                        crate::exchange::RecordOutcome::SelfService => {
                            self.abuse.note_self_service(caller, credits, ts);
                        }
                    }
                }
            }
        }
    }

    /// Relay-side lifecycle reconciliation (observability only, Doug Dec 19
    /// 2026): on a cleanly completed chat job, compare the FULL relay-side
    /// request time — from the relay beginning to route the request until
    /// the response has been fully relayed back — against the backend job
    /// time the worker reported. The difference is non-GPU overhead:
    /// queueing, server allocation, connection setup, and response transfer.
    /// Both clocks are measured, never estimated; jobs whose worker never
    /// sent a Stats frame (no backend time to reconcile against) are left
    /// out rather than guessed.
    ///
    /// Measurement notes (what A actually spans): A starts when the relay
    /// finished reading/parsing the request and began routing it (session
    /// creation — client-to-relay upload time is before that and not
    /// included) and ends when the relay has forwarded the final response
    /// frame. For streaming responses the client may still be consuming
    /// after that point; that tail is client-side, not relay overhead.
    /// Known edge: a preempted-then-reissued request carries its original
    /// receipt time into the replacement lease, so the preemption wait
    /// counts as overhead on the worker that ultimately finished it.
    pub fn record_lifecycle(&self, lease: &Arc<Lease>) {
        let backend = *lease.backend_secs.lock().unwrap_or_else(|e| e.into_inner());
        let Some(backend_secs) = backend else { return };
        let relay_secs = lease.session.request_started.elapsed().as_secs_f64();
        let worker = {
            let core = self.lock();
            core.workers.get(&lease.worker).cloned()
        };
        if let Some(worker) = worker {
            worker.record_lifecycle(relay_secs, backend_secs);
        }
    }

    /// Give up on a lease because the worker let it down: cancel the job on
    /// the worker, and strike the worker if it never produced a response.
    pub fn abandon(self: &Arc<Self>, lease: &Arc<Lease>) {
        self.cancel_job(lease, true);
    }

    /// The client of `session` is gone (disconnected, timed out, or stopped
    /// reading): cancel whichever of its leases is still live, so the worker
    /// stops generating for nobody and frees its slot. Scanning the jobs
    /// table instead of holding one lease means a failover replacement is
    /// cancelled too. A client leaving is not the worker's fault: no strike.
    pub fn client_gone(self: &Arc<Self>, session: &Arc<Session>) {
        let live: Vec<Arc<Lease>> = {
            let core = self.lock();
            core.jobs.values()
                .filter(|lease| Arc::ptr_eq(&lease.session, session))
                .cloned()
                .collect()
        };
        for lease in live {
            self.cancel_job(&lease, false);
        }
    }

    /// Mark `lease` abandoned and send its worker a Cancel, once. A worker
    /// that does not release the slot within 5 seconds is closed. With
    /// `strike_if_silent`, a worker that never produced a response takes a
    /// strike (suspended at BAD_STRIKES).
    fn cancel_job(self: &Arc<Self>, lease: &Arc<Lease>, strike_if_silent: bool) {
        if lease.abandoned.swap(true, Ordering::Relaxed) {
            return;
        }
        let worker = {
            let core = self.lock();
            if !core.jobs.contains_key(&lease.id) {
                return;
            }
            core.workers.get(&lease.worker).cloned()
        };
        let Some(worker) = worker else { return };
        let started_response = lease.session.response_started.load(Ordering::Relaxed)
            || lease.has_headers.load(Ordering::Relaxed);
        if strike_if_silent && !started_response {
            self.note_failure(&worker, "relay_abandoned_no_headers");
        }
        let _ = worker.cmd.send(ServerFrame::Cancel { id: lease.id.clone() });
        let core = self.clone();
        let lease = lease.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                {
                    let inner = core.lock();
                    if !inner.jobs.contains_key(&lease.id) {
                        return;
                    }
                }
                if tokio::time::Instant::now() >= deadline {
                    core.close_worker(&worker);
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        });
    }

    /// A place in the wait queue for a request about to wait, or a
    /// `queue_full` error when MAX_WAITING requests already wait.
    fn queue_place(&self) -> Result<QueuePlace<'_>, RelayError> {
        QueuePlace::take(&self.waiting)
            .ok_or_else(|| RelayError::new(503, "queue_full", "The relay request queue is full."))
    }

    pub async fn reserve(self: &Arc<Self>, session: Arc<Session>, allow_preempt: bool, wait: Duration,
                         exclude: Option<String>) -> Result<Arc<Lease>, RelayError> {
        let deadline = tokio::time::Instant::now() + wait;
        // Feature D selection timing: find_start is request acceptance into
        // the scheduler; queue_ms accumulates only the waiting-for-a-slot
        // portion; cache_ms accumulates prefix/cache matching time (None
        // until ranking actually runs).
        let find_start = Instant::now();
        let mut queue_ms: f64 = 0.0;
        let mut cache_ms: Option<f64> = None;
        // Bump guard §5.2 #5: at most one preemption per arriving request —
        // once this request has bumped a job it queues rather than bumping
        // again (no chain preemptions).
        let mut bumped = false;
        loop {
            let fut = self.changed.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            // The earliest moment (epoch ms) a worker skipped below for a
            // reason that runs out by itself (a suspension, an owner-affinity
            // window, a preemption hold) becomes eligible again. Nothing
            // notifies when those expire, so a waiter rescans then.
            let mut next_expiry_ms: Option<u64> = None;
            let mut note_expiry = |at: u64| {
                next_expiry_ms = Some(next_expiry_ms.map_or(at, |t| t.min(at)));
            };
            let now_ms = (epoch() * 1000.0) as u64;
            let (choice, place) = 'pick: {
                let mut core = self.lock();
                let now = now_ms / 1000;
                let tried = session.tried.lock().unwrap_or_else(|e| e.into_inner()).clone();
                // Workers that could serve this request, suspended or not,
                // leaving out every worker it already ran on (a reissue
                // tries each machine at most once).
                let matching: Vec<&Arc<WorkerState>> = core.workers.values()
                    .filter(|w| !w.closing.load(Ordering::Relaxed)
                        && !w.paused.load(Ordering::Relaxed)
                        && w.models.iter().any(|m| m == &session.model)
                        && (!session.vision || {
                            let known = w.vision.lock().unwrap_or_else(|e| e.into_inner());
                            known.get(&session.model).copied().unwrap_or(false)
                        })
                        && (session.min_context == 0
                            || w.contexts.get(&session.model).copied().unwrap_or(0)
                                >= session.min_context)
                        && exclude.as_deref().map(|e| e != w.id.as_str()).unwrap_or(true)
                        && !tried.contains(&w.id))
                    .collect();
                // Bad workers are out of circulation while suspended. Once
                // the suspension decays they stay eligible, but rank last
                // while they hold strikes, and the next failure re-suspends
                // instantly (failures>0).
                let eligible: Vec<Arc<WorkerState>> = matching.iter()
                    .filter(|w| {
                        let until = w.suspended_until.load(Ordering::Relaxed);
                        if until > now {
                            note_expiry(until * 1000);
                        }
                        until <= now
                    })
                    .map(|w| Arc::clone(w))
                    .collect();
                // Seconds until the first suspended match is back, if every
                // match is suspended.
                let all_suspended_for = if eligible.is_empty() {
                    matching.iter()
                        .map(|w| w.suspended_until.load(Ordering::Relaxed).saturating_sub(now))
                        .min()
                } else {
                    None
                };
                // Pinned sessions (dashboard chat popup, benchmarks) bypass
                // ranking entirely: only the pinned worker is eligible. If it
                // is gone, paused, or does not serve the model, fail fast
                // with a clear error. If it is busy, wait for it: a pinned
                // request never takes, preempts or bumps another worker.
                if let Some(pin) = session.pinned.as_deref() {
                    let Some(worker) = eligible.iter().find(|w| w.id == pin) else {
                        return Err(RelayError::new(503, "worker_unavailable",
                            "The pinned worker is offline, paused, or does not serve this model."));
                    };
                    if worker.free() {
                        return Ok(self.lease_locked(session.clone(), worker,
                                                    Allocation::None, None, &mut core,
                                                    Some(selection_timing(find_start, queue_ms, cache_ms))));
                    }
                    break 'pick (Choice::Wait, Some(self.queue_place()?));
                }
                if let Some(secs) = all_suspended_for {
                    return Err(RelayError::new(503, "workers_unhealthy",
                        format!("Every worker that serves {} is suspended after repeated \
                                 failures. The first is back in {}s.", session.model, secs))
                        .with_retry_after(secs.max(1)));
                }
                if eligible.is_empty() {
                    return Err(if session.vision {
                        RelayError::new(503, "no_vision_worker",
                            format!("No connected worker serves {} with vision support.",
                                session.model))
                    } else if session.min_context > 0 {
                        RelayError::new(503, "no_worker_sized",
                            format!("No connected worker serves {} with at least {} context.",
                                session.model, human_context(session.min_context)))
                    } else {
                        RelayError::new(503, "no_worker",
                            format!("No connected worker serves the model {}.", session.model))
                    });
                }
                // Owner-affinity window (Feature 1, Dec 23 2026): a worker the
                // machine owner used within OWNER_AFFINITY_SECS is
                // INELIGIBLE for any session whose caller is not that
                // owner — guests included — so borrowed jobs cannot destroy
                // the owner's warm KV prefix cache between queries. The
                // owner's own requests remain eligible. Applied after the
                // emptiness check above so a scoped-out worker still reads
                // as "busy" (retryable) rather than "no worker".
                let affinity_ms = self.owner_affinity_ms.load(Ordering::Relaxed);
                let eligible: Vec<Arc<WorkerState>> = eligible.into_iter()
                    .filter(|w| {
                        let last = w.owner_last_used_ms.load(Ordering::Relaxed);
                        let scoped_out = last > 0
                            && now_ms.saturating_sub(last) < affinity_ms
                            && session.caller.as_deref() != Some(w.owner.as_str());
                        if scoped_out {
                            note_expiry(last + affinity_ms);
                        }
                        !scoped_out
                    })
                    .collect();
                // Preemption slot-hold (Feature 2, Dec 23 2026): a worker
                // whose slot was freed by an owner-recall preemption is
                // held for the preempting session for PREEMPT_HOLD_SECS.
                // The queued waiters woken by notify_waiters cannot steal
                // the freed slot before the preemptor re-acquires the core
                // lock; a held worker is only eligible to the holding
                // session. Expired holds (until <= now) are absent.
                let eligible: Vec<Arc<WorkerState>> = eligible.into_iter()
                    .filter(|w| {
                        let hold = w.hold.lock().unwrap_or_else(|e| e.into_inner());
                        match hold.as_ref() {
                            Some((sid, until))
                                if *until > now_ms && sid.as_str() != session.id.as_str() => {
                                note_expiry(*until);
                                false
                            }
                            _ => true,
                        }
                    })
                    .collect();
                // Prefix-match routing: score each eligible worker by the
                // longest conversation prefix its last successful request
                // shares with this one (from index zero, scope-checked).
                // Workers with fewer strikes come first, so one that just
                // failed (its record is cleared, so it would otherwise look
                // never-used) is a last resort, not the next pick. Then the
                // highest score wins; ties (including all-zero) break by
                // least recently dispatched, never-used workers first.
                // Owner-first still applies as the primary partition.
                let incoming: Option<&Vec<serde_json::Value>> =
                    session.body.get("messages").and_then(serde_json::Value::as_array);
                // Each worker's rank key is computed once: the prefix match
                // walks the whole stored conversation and runs under the
                // core lock, so the comparator must not redo it.
                let rank_key = |w: &WorkerState| -> (u32, std::cmp::Reverse<usize>, f64) {
                    let record = w.record.lock().unwrap_or_else(|e| e.into_inner());
                    let record = record.as_ref();
                    let dispatched = record.map(|r| r.dispatched).unwrap_or(0.0);
                    let score = if same_scope(record, session.caller.as_deref(), &session.model) {
                        let fresh = record.filter(|r| epoch() - r.dispatched <= RECORD_TTL);
                        incoming.map(|messages| matching_prefix(fresh, messages)).unwrap_or(0)
                    } else {
                        0
                    };
                    (w.ranking_strikes(epoch() as u64), std::cmp::Reverse(score), dispatched)
                };
                let ranked = |workers: Vec<Arc<WorkerState>>| -> Vec<Arc<WorkerState>> {
                    let mut keyed: Vec<_> = workers.into_iter().map(|w| (rank_key(&w), w)).collect();
                    keyed.sort_by(|(ka, a), (kb, b)| {
                        ka.0.cmp(&kb.0).then(ka.1.cmp(&kb.1))
                            .then(ka.2.total_cmp(&kb.2)).then_with(|| a.name.cmp(&b.name))
                    });
                    keyed.into_iter().map(|(_, w)| w).collect()
                };
                let (own, rest): (Vec<Arc<WorkerState>>, Vec<Arc<WorkerState>>) = eligible.into_iter()
                    .partition(|worker| session.caller.as_deref() == Some(worker.owner.as_str()));
                let cache_started = Instant::now();
                let own = ranked(own);
                let rest = ranked(rest);
                // Prefix/cache-match timing only when there were incoming
                // messages to match against (null otherwise, e.g. a body
                // without messages).
                if incoming.is_some() {
                    let elapsed_ms = cache_started.elapsed().as_secs_f64() * 1000.0;
                    cache_ms = Some(cache_ms.unwrap_or(0.0) + elapsed_ms);
                }
                if let Some(worker) = own.iter().find(|w| w.free()) {
                    return Ok(self.lease_locked(session.clone(), worker,
                                                Allocation::None, None, &mut core,
                                                Some(selection_timing(find_start, queue_ms, cache_ms))));
                }
                // Owner-priority preemption (Doug, Dec 18): when an owner's
                // request arrives and their own nodes are busy, check whether
                // other network nodes are available FIRST. Only preempt on
                // the owner's own node if no other slot is free — this avoids
                // displacing users unnecessarily when capacity exists elsewhere.
                // Preempt-loop deadline (Feature 3, Dec 23 2026): the wait
                // budget bounds preemption too. Once this request's wait
                // deadline has passed it stops preempting/bumping and falls
                // into Choice::Wait, where timeout_at returns the existing
                // 503 workers_busy — every request is bounded by its wait.
                let rest_free = rest.iter().find(|w| w.free());
                let victim: Option<Arc<Lease>> = if allow_preempt && rest_free.is_none()
                    && tokio::time::Instant::now() < deadline {
                    let mut found = None;
                    for worker in own.iter() {
                        let borrowed: Vec<Arc<Lease>> = core.jobs.values()
                            .filter(|job| job.worker == worker.id
                                && job.kind == JobKind::Chat
                                && !job.preempted.load(Ordering::Relaxed)
                                // Guard §5.2 #3: a job preempted once is
                                // never preempted again — the per-request
                                // flag survives reissue on the same session.
                                && !job.session.preempted.load(Ordering::Relaxed)
                                && !job.abandoned.load(Ordering::Relaxed)
                                && job.session.caller.as_deref() != Some(worker.owner.as_str()))
                            .cloned()
                            .collect();
                        if let Some(job) = borrowed.into_iter()
                            .min_by_key(|job| (job.session.caller.is_some(), std::cmp::Reverse(job.started)))
                            .filter(|job| job.claim_preempt())
                        {
                            found = Some(job);
                            break;
                        }
                    }
                    found
                } else {
                    None
                };
                // Earned-credit bumping (§5.2, design D1): LAST RESORT. When
                // a credit holder's request would otherwise queue — no free
                // slot on any eligible worker and no owner-recall victim —
                // and a candidate network worker has an in-flight general
                // job, cancel that worker's most recently started general
                // job (LIFO) and grant the freed slot to the credit holder.
                // The bumped caller gets a retryable 503 "preempted".
                let bump: Option<Arc<Lease>> = if victim.is_none()
                    && rest_free.is_none()
                    && !bumped
                    && !session.preempted.load(Ordering::Relaxed)
                    && session.pinned.is_none()
                    && session.kind == JobKind::Chat
                    && tokio::time::Instant::now() < deadline
                {
                    match session.caller.as_deref() {
                        Some(caller) if self.earned_credits(caller) > 0.0
                            && self.credit_can_admit(caller, &session) =>
                            self.bump_candidate(caller, &rest, &core)
                                .filter(|job| job.claim_preempt()),
                        _ => None,
                    }
                } else {
                    None
                };
                let choice = if let Some(job) = victim {
                    Choice::Preempt(job)
                } else if let Some(job) = bump {
                    bumped = true;
                    Choice::Bump(job)
                } else if let Some(worker) = rest_free {
                    // Admission control (contribution system, spec §8-§13;
                    // priority classes §5.1): a member drawing on NETWORK
                    // capacity is admitted through the credit-class claim
                    // (holders of earned credits, proportional to balance)
                    // or the general class's availability share; a guest is
                    // uncapped (no member identity). A capped member queues
                    // instead of taking a slot. Owners never reach here
                    // (their own machines routed above; preemption is unchanged).
                    match session.caller.as_deref() {
                        None => Choice::Lease(self.lease_locked(session.clone(), worker,
                                                                Allocation::Avail, None, &mut core,
                                                                Some(selection_timing(find_start, queue_ms, cache_ms)))),
                        Some(caller) => {
                            // A bump just freed a slot for this credit holder:
                            // force the contended credit-class admission path
                            // even though the queue has drained. Otherwise use
                            // the standard admission decision.
                            let decision = if bumped {
                                self.admit_inner(caller, &session, &core, true)
                            } else {
                                self.admit(caller, &session, &core)
                            };
                            match decision {
                                Admit::Avail => Choice::Lease(self.lease_locked(session.clone(), worker,
                                                                                Allocation::Avail, None, &mut core,
                                                                                Some(selection_timing(find_start, queue_ms, cache_ms)))),
                                Admit::Credit(rid) => Choice::Lease(self.lease_locked(session.clone(), worker,
                                                                                      Allocation::Credit, Some(rid), &mut core,
                                                                                      Some(selection_timing(find_start, queue_ms, cache_ms)))),
                                Admit::Wait => Choice::Wait,
                            }
                        }
                    }
                } else {
                    Choice::Wait
                };
                // Preemption slot-hold (Feature 2): the slot an owner-recall
                // preemption frees belongs to the preempting session for
                // PREEMPT_HOLD_SECS. Set here, under the core lock, before
                // kill() runs: the waiters woken when the victim drops will
                // re-scan and skip the held worker, while the preemptor
                // itself (session.id matches) stays eligible and consumes
                // the hold in lease_locked.
                if let Choice::Preempt(job) = &choice
                    && let Some(worker) = core.workers.get(&job.worker)
                {
                    *worker.hold.lock().unwrap_or_else(|e| e.into_inner()) =
                        Some((session.id.clone(),
                              now_ms + self.preempt_hold_ms.load(Ordering::Relaxed)));
                }
                // Queue accounting: a Wait choice (no free slot, or capped by
                // allocation control) takes a place in the queue, bounded by
                // MAX_WAITING. The place is given back when it is dropped:
                // after the wait, on timeout, or when the client goes away
                // and this future is dropped mid-wait.
                let place = if matches!(choice, Choice::Wait) {
                    Some(self.queue_place()?)
                } else {
                    None
                };
                (choice, place)
            };
            match choice {
                Choice::Lease(job) => return Ok(job),
                Choice::Preempt(job) => {
                    // Claimed above, under the lock. Returns once the slot
                    // is free; the victim's reissue carries on without us,
                    // so re-scan now, inside the hold.
                    let _reissue = self.recall_claimed(&job).await;
                }
                Choice::Bump(job) => {
                    self.bump(&job).await;
                }
                Choice::Wait => {
                    // Sleep until something changes, the deadline, or the
                    // first skipped worker's window runs out, whichever is
                    // first. Waking for an expiry is not a timeout: rescan.
                    let wake = next_expiry_ms
                        .map(|at| tokio::time::Instant::now()
                            + Duration::from_millis(at.saturating_sub(now_ms)))
                        .map_or(deadline, |at| at.min(deadline));
                    let wait_started = Instant::now();
                    let outcome = tokio::time::timeout_at(wake, fut).await;
                    queue_ms += wait_started.elapsed().as_secs_f64() * 1000.0;
                    drop(place);
                    if outcome.is_err() && wake >= deadline {
                        return Err(RelayError::new(503, "workers_busy", "All matching worker slots are busy."));
                    }
                }
            }
        }
    }

    fn fail_session(&self, session: &Arc<Session>, error: RelayError) {
        send_last(session, Downstream::Failed(error));
    }

    /// Fail the caller with `error`, unless a worker's own error response
    /// is held: then the caller gets that response, status and body intact.
    fn fail_or_deliver(&self, session: &Arc<Session>, error: RelayError,
                       held: Option<HeldResponse>) {
        let Some(held) = held else {
            self.fail_session(session, error);
            return;
        };
        session.response_started.store(true, Ordering::Relaxed);
        let _ = session.tx.try_send(Downstream::Headers {
            status: held.status, content_type: held.content_type });
        if !held.body.is_empty() {
            let _ = session.tx.try_send(Downstream::Chunk(held.body));
        }
        let _ = session.tx.try_send(Downstream::End);
    }

    /// Set the comms outcome for a lease attempt. First writer wins: the
    /// earliest terminal path (failover trigger, preemption, route_terminal)
    /// decides how the attempt is logged.
    fn set_outcome(&self, lease: &Arc<Lease>, outcome: &str) {
        let mut guard = lease.outcome.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_none() {
            *guard = Some(outcome.to_string());
        }
    }

    /// True when this lease's session may be seamlessly reissued on another
    /// worker: a chat request, not pinned to a specific machine, with no
    /// content byte delivered yet (headers-hold: stashed headers do NOT
    /// count as started), an untriggered failover on this lease, and
    /// failover budget left. Probe/benchmark traffic and already-preempted
    /// or mid-stream jobs are never eligible.
    fn failover_eligible(&self, lease: &Arc<Lease>) -> bool {
        lease.session.kind == JobKind::Chat
            && lease.session.pinned.is_none()
            && !lease.session.response_started.load(Ordering::Relaxed)
            && !lease.abandoned.load(Ordering::Relaxed)
            && !lease.failovering.load(Ordering::Relaxed)
            && lease.session.attempts.load(Ordering::Relaxed) < self.failover_attempts
    }

    /// Hang-failure bookkeeping for one failed CHAT attempt (worker Error
    /// frame, reap, disconnect, bad chunk — whether or not a failover
    /// follows): bumps the worker's cumulative hang counter (never reset by
    /// a success — distinct from the consecutive `failures` strikes) and
    /// records the attempt on the query-signature failure tracker, so the
    /// same query failing on multiple workers surfaces as a critical
    /// failure. Cheap map work under a short core lock — never call this
    /// while holding the core lock.
    fn note_hang_failure(&self, lease: &Arc<Lease>, worker: &Arc<WorkerState>, reason: &str) {
        if lease.session.kind != JobKind::Chat {
            return;
        }
        worker.hang_failures.fetch_add(1, Ordering::Relaxed);
        let session = &lease.session;
        let excerpt: String = session.request_text.chars().take(120).collect();
        let ms = lease.started.elapsed().as_millis() as u64;
        let core = self.lock();
        let client = session.cache_key.as_deref()
            .and_then(|key| core.clients.get(key));
        core.failures.lock().unwrap_or_else(|e| e.into_inner())
            .note_failure(&session.sig, client, &session.model, &excerpt,
                          &worker.name, reason, ms);
    }

    /// Seamless failover for a chat request whose worker died before any
    /// content byte reached the client. Cancels the failed attempt's slot
    /// and reissues the SAME session on another worker, excluding the one
    /// that just failed and every worker this session already tried. The still-waiting caller only gets
    /// `Downstream::Moved` with the replacement lease: the api layer keeps
    /// waiting transparently and attributes the response to that worker.
    ///
    /// When no replacement slot can be reserved (or the request is
    /// ineligible / out of budget), the caller receives the ORIGINAL error:
    /// `code`/`message` (504 "timeout" / 502 "worker_disconnected" /
    /// 502 "backend_error"; the status is derived from the code).
    ///
    /// Like kill(), the core lock is never held across an await: guards are
    /// dropped before reserve()/wait_release() run.
    pub async fn failover(self: &Arc<Self>, lease: &Arc<Lease>, code: &'static str, message: &str) {
        self.failover_with(lease, code, message, None).await
    }

    /// Run a failover on its own task. A worker's frame loop must never
    /// await one: the reissue can wait REISSUE_WAIT for a slot, and the
    /// loop has to keep reading that worker's other frames meanwhile (its
    /// Cancel acks above all, or their wait_release gives up and closes a
    /// healthy worker). A plain fn, so the spawned future does not sit
    /// inside its caller's future type.
    fn spawn_failover(self: &Arc<Self>, lease: Arc<Lease>, code: &'static str,
                      message: &'static str, held: Option<HeldResponse>) {
        let core = self.clone();
        tokio::spawn(async move {
            core.failover_with(&lease, code, message, held).await;
        });
    }

    /// [`RelayCore::failover`] for an attempt that ended in a worker's own
    /// HTTP error response (error-hold): when no replacement can serve the
    /// request, `held` is delivered instead of the generic error.
    async fn failover_with(self: &Arc<Self>, lease: &Arc<Lease>, code: &'static str, message: &str,
                           held: Option<HeldResponse>) {
        let session = lease.session.clone();
        // Exactly one failover attempt per lease, even when two terminal
        // paths (reaper + worker frame) race on it.
        if lease.failovering.swap(true, Ordering::Relaxed) {
            return;
        }
        let status = if code == "timeout" { 504 } else { 502 };
        // Re-check eligibility (callers check too, but attempts can move):
        // out of budget or ineligible => the original error stands.
        if session.kind != JobKind::Chat
            || session.pinned.is_some()
            || session.response_started.load(Ordering::Relaxed)
            || session.attempts.load(Ordering::Relaxed) >= self.failover_attempts
        {
            self.fail_or_deliver(&session, RelayError::new(status, code, message), held);
            return;
        }
        session.attempts.fetch_add(1, Ordering::Relaxed);
        // Release the failed attempt: mark the lease abandoned (any further
        // frames for it are ignored), ask the worker to cancel, and wait for
        // the lease to leave the jobs table. NOTE: unlike cancel_for_preempt
        // this deliberately does NOT set the session's `preempted` flag —
        // that flag carries preemption semantics (never-preempt-again,
        // 503 "preempted" reporting) that a failover must not trigger.
        lease.abandoned.store(true, Ordering::Relaxed);
        let worker = {
            let core = self.lock();
            core.workers.get(&lease.worker).cloned()
        };
        if let Some(worker) = &worker {
            let _ = worker.cmd.send(ServerFrame::Cancel { id: lease.id.clone() });
        }
        if !self.wait_release(lease).await {
            // The worker would not even acknowledge the cancel: tear it down
            // with close_worker, which fails over its other leases detached
            // (this lease is already guarded by failovering and will not be
            // failed there), and continue: the reissue below only needs a
            // slot elsewhere.
            if let Some(worker) = worker {
                self.close_worker(&worker);
            }
        }
        // Cancellation mid-flight: the worker's KV cache may hold a partial
        // conversation — clear its record before any reuse.
        self.clear_record(&lease.worker);
        match Box::pin(self.reserve(session.clone(), false, REISSUE_WAIT,
                                    Some(lease.worker.clone()))).await {
            Ok(job) => self.hand_over(&session, job),
            Err(_) => self.fail_or_deliver(&session, RelayError::new(status, code, message), held),
        }
    }

    /// Start a reissued attempt (failover or owner recall) on `job`, the
    /// replacement lease: tell the caller first, then send the job. A
    /// client that left while the replacement was being found gets nothing:
    /// the lease is dropped unsent, so no worker generates for nobody.
    fn hand_over(&self, session: &Arc<Session>, job: Arc<Lease>) {
        // Before the job is sent, so it reaches the caller ahead of anything
        // the replacement worker produces.
        let moved = session.tx.try_send(Downstream::Moved(job.clone()));
        let mut core = self.lock();
        if matches!(moved, Err(mpsc::error::TrySendError::Closed(_))) {
            self.set_outcome(&job, "client_gone");
            self.drop_lease(&job, &mut core);
            drop(core);
            self.changed.notify_waiters();
            return;
        }
        core.counters.reissued += 1;
        drop(core);
        // The same path as a first attempt, so the replacement gets its warm
        // score and its worker's least-recently-dispatched stamp.
        if self.dispatch(&job).is_err() {
            self.fail_session(session, RelayError::new(502, "worker_disconnected",
                "The replacement worker disconnected."));
        }
    }

    /// Admin-only critical-failure payload (Dec 22 2026): queries whose
    /// signature has failed on 2+ attempts (typically 2+ different
    /// workers), pruned to the tracking window. NOT part of status() —
    /// dashboard.rs calls this separately for admin payloads only.
    pub fn critical_payload(&self) -> serde_json::Value {
        let now = epoch();
        let core = self.lock();
        let mut tracker = core.failures.lock().unwrap_or_else(|e| e.into_inner());
        tracker.prune(now);
        let criticals = tracker.criticals();
        drop(tracker);
        drop(core);
        serde_json::to_value(&criticals).unwrap_or(serde_json::Value::Null)
    }

    /// Allocation control with earned-credit priority classes (design §5.1).
    ///
    /// Spare capacity (no queue / not fully consumed) and sole requesters
    /// get everything regardless of contribution or balance. Under
    /// contention, every active requester is classified at admission time:
    ///
    /// - **Credit holder** = `earned_credits(owner) > 0` (exchange balance +
    ///   contribution spendable). The credit class claims capacity FIRST:
    ///   its claim is its concurrent demand (active leases + this arrival),
    ///   capped at total capacity. Entitlement within the class is
    ///   proportional to earned-credit balance (equal balances => equal
    ///   shares), with unused credit shares redistributing among active
    ///   credit holders. A credit holder within entitlement is admitted via
    ///   the credit path (reservation held, settled on stats). Credit-vs-
    ///   credit never preempts — proportional admission only.
    /// - **General class** = everyone else. Gets `total capacity − credit
    ///   claim` (the capacity left over), split by the EXISTING
    ///   availability-score entitlement math with unused shares
    ///   redistributed — general-vs-general sharing is unchanged.
    ///
    /// Entitlements are not hard limits: unused shares redistribute among
    /// active requesters, and earlier use of surplus capacity never reduces
    /// future entitlement (the computation is fresh at every lease
    /// boundary). Members not requesting hold no capacity: drop_lease
    /// removes their caller_load entry when their load returns to zero, and
    /// the active>0 filter below keeps idle members out of the weight
    /// denominator.
    fn admit(&self, caller: &str, session: &Session, core: &Core) -> Admit {
        self.admit_inner(caller, session, core, false)
    }

    /// [`RelayCore::admit`] with an explicit contention override: `forced`
    /// treats the request as contended even when the queue has just drained
    /// (used right after a bump freed a slot for a credit holder, so the
    /// arrival is still admitted through the credit-class path).
    fn admit_inner(&self, caller: &str, session: &Session, core: &Core, forced: bool) -> Admit {
        // Active requesters = callers with live leases, plus this caller
        // (they are becoming active right now). A sole requester gets
        // everything.
        let mut requesters: Vec<&str> = core.caller_load.iter()
            .filter(|(_, load)| load.active > 0)
            .map(|(member, _)| member.as_str())
            .collect();
        if !requesters.contains(&caller) {
            requesters.push(caller);
        }
        if requesters.len() <= 1 {
            return Admit::Avail;
        }
        // Contention: queued demand, or capacity fully consumed.
        let total_capacity: usize = core.workers.values()
            .filter(|w| !w.closing.load(Ordering::Relaxed) && !w.paused.load(Ordering::Relaxed))
            .map(|w| w.slots as usize)
            .sum();
        let contended = forced
            || self.waiting.load(Ordering::Relaxed) > 0
            || core.jobs.len() >= total_capacity;
        if !contended {
            return Admit::Avail;
        }
        // Priority classes (§5.1): credit holder = earned_credits > 0.
        let balance_of = |member: &str| self.earned_credits(member);
        let credit_holders: Vec<&str> = requesters.iter().copied()
            .filter(|member| balance_of(member) > 0.0)
            .collect();
        let caller_is_credit = balance_of(caller) > 0.0;
        // Credit-class claim = min(concurrent credit-holder demand, total
        // capacity). Demand = active leases held by credit holders plus this
        // arriving request when its caller is a credit holder.
        let credit_demand: usize = credit_holders.iter()
            .map(|member| core.caller_load.get(*member).map(|load| load.active).unwrap_or(0))
            .sum::<usize>()
            + usize::from(caller_is_credit);
        let credit_claim = credit_demand.min(total_capacity);
        if caller_is_credit {
            // Balance-weighted entitlement over the credit-class claim, with
            // unused credit shares redistributed among active credit holders.
            let total_balance: f64 = credit_holders.iter().map(|member| balance_of(member)).sum();
            let entitlement = |member: &str| -> f64 {
                if total_balance > 0.0 {
                    balance_of(member) / total_balance * credit_claim as f64
                } else {
                    credit_claim as f64 / credit_holders.len().max(1) as f64
                }
            };
            let mut effective = entitlement(caller);
            for member in credit_holders.iter().filter(|member| **member != caller) {
                let load = core.caller_load.get(*member).copied().unwrap_or_default();
                effective += (entitlement(member) - load.credit as f64).max(0.0);
            }
            let load = core.caller_load.get(caller).copied().unwrap_or_default();
            if below_share(load.credit, effective) {
                let est = estimate_request_credits(session);
                // Spend check keys off the single canonical earned-credits
                // number (design §5.3), with the contribution-ledger
                // spendable part folded in as a credit line on the
                // reservation hold (fold: one credit path for all holders).
                if self.earned_credits(caller) >= est {
                    let ledger_spendable = self.ledger.owner(caller)
                        .map(|o| o.spendable()).unwrap_or(0.0);
                    if let Ok(res) = self.exchange.reserve_with_credit(caller, est, ledger_spendable) {
                        return Admit::Credit(res.id);
                    }
                }
            }
            return Admit::Wait;
        }
        // General class: the capacity left after the credit-class claim,
        // split by the EXISTING availability-score entitlement math (unused
        // shares redistributed among general requesters). General-vs-general
        // sharing is unchanged from before earned-credit priority.
        let general: Vec<&str> = requesters.iter().copied()
            .filter(|member| balance_of(member) <= 0.0)
            .collect();
        let capacity = total_capacity.saturating_sub(credit_claim) as f64;
        let scores = self.availability.scores();
        let total_score: f64 = general.iter()
            .map(|member| scores.get(*member).copied().unwrap_or(0.0))
            .sum();
        let weight = |member: &str| -> f64 {
            if total_score > 0.0 {
                scores.get(member).copied().unwrap_or(0.0) / total_score
            } else {
                1.0 / general.len().max(1) as f64
            }
        };
        let entitlement = |member: &str| weight(member) * capacity;
        let mut effective = entitlement(caller);
        for member in general.iter().filter(|member| **member != caller) {
            let load = core.caller_load.get(*member).copied().unwrap_or_default();
            effective += (entitlement(member) - load.avail as f64).max(0.0);
        }
        let load = core.caller_load.get(caller).copied().unwrap_or_default();
        if below_share(load.avail, effective) {
            return Admit::Avail;
        }
        Admit::Wait
    }

    /// True when a credit holder can actually take a lease if one is free:
    /// the unified earned-credits spend check (exchange balance + ledger
    /// spendable − outstanding holds). Prevents a bump that could not be
    /// followed by an admission.
    fn credit_can_admit(&self, caller: &str, session: &Session) -> bool {
        let est = estimate_request_credits(session);
        let ledger_spendable = self.ledger.owner(caller).map(|o| o.spendable()).unwrap_or(0.0);
        self.earned_credits(caller) >= est
            && self.exchange.spendable(caller) + ledger_spendable >= est
    }

    /// Pick the bump victim for an earned-credit arrival (§5.2): the most
    /// recently started preemptible general-class chat job on a candidate
    /// network worker (`rest`, i.e. workers owned by someone else).
    ///
    /// Mandatory guards (all enforced here):
    /// 1. Never preempt a credit-class job (Allocation::Credit, or any job
    ///    whose caller holds earned credits).
    /// 2. Never preempt a machine owner's own work (caller == worker.owner).
    /// 3. Never preempt a job already preempted once (session preempt flag).
    /// 4. Per-worker cooldown: skip workers preempted within the window.
    /// 5. At most one preemption per arriving request is enforced by the
    ///    caller's `bumped` flag (selection happens under the core lock).
    fn bump_candidate(&self, caller: &str, rest: &[Arc<WorkerState>], core: &Core)
        -> Option<Arc<Lease>> {
        let now_ms = (epoch() * 1000.0) as u64;
        let cooldown_ms = self.preempt_cooldown_ms.load(Ordering::Relaxed);
        let mut best: Option<Arc<Lease>> = None;
        for worker in rest {
            if worker.owner == caller {
                continue; // never this owner's own machine (guard 2)
            }
            let last = worker.last_preempt_ms.load(Ordering::Relaxed);
            if last > 0 && now_ms.saturating_sub(last) < cooldown_ms {
                continue; // guard 4: per-worker cooldown
            }
            let victim = core.jobs.values()
                .filter(|job| job.worker == worker.id
                    && job.kind == JobKind::Chat
                    && !job.abandoned.load(Ordering::Relaxed)
                    && !job.preempted.load(Ordering::Relaxed)
                    // guard 3: a job preempted once is never preempted again
                    && !job.session.preempted.load(Ordering::Relaxed)
                    // guard 1: never a credit-class job
                    && job.allocation != Allocation::Credit
                    && job.session.caller.as_deref()
                        .map(|member| self.earned_credits(member) <= 0.0)
                        .unwrap_or(true)
                    // guard 2: never the machine owner's own work
                    && job.session.caller.as_deref() != Some(worker.owner.as_str()))
                .max_by(|a, b| a.started.cmp(&b.started)
                    .then_with(|| a.id.cmp(&b.id)));
            if let Some(job) = victim {
                // LIFO across candidate workers: the most recently started
                // general job overall is the least wasted partial work.
                if best.as_ref().map(|prev| job.started > prev.started).unwrap_or(true) {
                    best = Some(job.clone());
                }
            }
        }
        if let Some(job) = &best {
            // Start the cooldown at selection time; selection and the
            // follow-up kill decision happen under the same core lock.
            if let Some(worker) = core.workers.get(&job.worker) {
                worker.last_preempt_ms.store(now_ms, Ordering::Relaxed);
            }
        }
        best
    }

    async fn wait_release(&self, lease: &Arc<Lease>) -> bool {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            {
                let core = self.lock();
                if !core.jobs.contains_key(&lease.id) {
                    return true;
                }
            }
            if tokio::time::Instant::now() >= deadline {
                return false;
            }
            let fut = self.changed.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            let _ = tokio::time::timeout(Duration::from_millis(250), fut).await;
        }
    }

    /// Cancel an in-flight lease on its worker and wait for the slot to be
    /// released. The caller has claimed the lease ([`Lease::claim_preempt`]),
    /// so only one preemptor ever gets here per victim. Returns false when
    /// the worker failed to acknowledge the cancel in time and had to be
    /// closed (its leases are failed by close_worker).
    async fn cancel_for_preempt(self: &Arc<Self>, lease: &Arc<Lease>) -> bool {
        lease.abandoned.store(true, Ordering::Relaxed);
        // Comms outcome: this attempt died because it was preempted.
        self.set_outcome(lease, "preempted");
        let worker = {
            let core = self.lock();
            core.workers.get(&lease.worker).cloned()
        };
        if let Some(worker) = &worker {
            let _ = worker.cmd.send(ServerFrame::Cancel { id: lease.id.clone() });
        }
        if !self.wait_release(lease).await {
            if let Some(worker) = worker {
                // The other leases' failovers run detached, so the
                // preemptor is not held up by their reissues.
                self.close_worker(&worker);
            }
            return false;
        }
        // Cancellation mid-flight: the worker's KV cache may hold a partial
        // conversation — clear its record before any reuse.
        self.clear_record(&lease.worker);
        {
            let mut core = self.lock();
            core.counters.preempts += 1;
        }
        true
    }

    /// Owner-recall preemption: cancel the victim, then reissue its request
    /// elsewhere, failing it with 503 preempted when the response had
    /// already begun or no other slot became free within REISSUE_WAIT.
    ///
    /// Returns once the victim's slot is released. The reissue runs on its
    /// own task (returned, for tests that want to wait on it), so the
    /// preemptor takes the freed slot straight away instead of waiting up
    /// to REISSUE_WAIT, past its slot-hold, for the victim to find a home.
    /// A lease another preemption already claimed is left alone (None).
    pub async fn kill(self: &Arc<Self>, lease: &Arc<Lease>) -> Option<tokio::task::JoinHandle<()>> {
        if !lease.claim_preempt() {
            return None;
        }
        self.recall_claimed(lease).await
    }

    /// [`RelayCore::kill`] for a victim the caller has already claimed.
    async fn recall_claimed(self: &Arc<Self>, lease: &Arc<Lease>)
        -> Option<tokio::task::JoinHandle<()>> {
        let session = lease.session.clone();
        let clean = !session.response_started.load(Ordering::Relaxed);
        if !self.cancel_for_preempt(lease).await {
            return None;
        }
        if !clean {
            self.fail_session(&session, RelayError::new(503, "preempted",
                "The machine owner recalled this machine and its response had already begun."));
            return None;
        }
        Some(self.reissue_recalled(session, lease.worker.clone()))
    }

    /// The detached half of [`RelayCore::kill`]: find the recalled session
    /// a slot off `recalled` and hand it over. A plain fn, not async, so
    /// the spawned future does not sit inside reserve's own future type.
    fn reissue_recalled(self: &Arc<Self>, session: Arc<Session>, recalled: String)
        -> tokio::task::JoinHandle<()> {
        let core = self.clone();
        tokio::spawn(async move {
            match core.reserve(session.clone(), false, REISSUE_WAIT, Some(recalled)).await {
                Ok(job) => core.hand_over(&session, job),
                Err(_) => core.fail_session(&session, RelayError::new(503, "preempted",
                    "Preempted by the machine's owner and no other worker slot became free.")),
            }
        })
    }

    /// Earned-credit bump preemption (§5.2): cancel one in-flight general job
    /// to make room for a credit holder. No reissue — no free slot exists
    /// anywhere (that is the bump trigger), so the bumped caller receives a
    /// retryable 503 "preempted" (same error shape as owner recall) and the
    /// freed slot is granted to the arriving credit request on the next pass.
    /// The caller has claimed the victim under the core lock.
    async fn bump(self: &Arc<Self>, lease: &Arc<Lease>) {
        let session = lease.session.clone();
        if !self.cancel_for_preempt(lease).await {
            return;
        }
        self.fail_session(&session, RelayError::new(503, "preempted",
            "A member with earned credits needed this slot; your request was preempted. Please retry."));
    }

    fn lookup(&self, worker_id: &str, lease_id: &str) -> Option<Arc<Lease>> {
        let core = self.lock();
        core.jobs.get(lease_id)
            .filter(|lease| lease.worker == worker_id && !lease.abandoned.load(Ordering::Relaxed))
            .cloned()
    }

    /// Send one item to the client without waiting: this runs on the
    /// worker's frame loop, which must keep reading that worker's other
    /// frames. A client that is gone (its receiver dropped) or so far behind
    /// that its channel is full gets its job cancelled on the worker, and
    /// its answer ends as failed once it catches up. A terminal item needs
    /// no cancel, since the lease ends right after; it goes as the session's
    /// last item (send_last).
    fn forward(self: &Arc<Self>, lease: &Arc<Lease>, item: Downstream) {
        let content = matches!(item, Downstream::Headers { .. } | Downstream::Chunk(_));
        if !content {
            send_last(&lease.session, item);
            return;
        }
        lease.session.response_started.store(true, Ordering::Relaxed);
        let session = &lease.session;
        let mut backlog = session.backlog.lock().unwrap_or_else(|e| e.into_inner());
        if backlog.draining {
            let size = match &item { Downstream::Chunk(bytes) => bytes.len(), _ => 0 };
            if backlog.bytes + size <= CLIENT_BACKLOG_CAP {
                backlog.bytes += size;
                backlog.items.push_back(item);
                return;
            }
            // Too far behind: drop the waiting answer bytes, so the
            // failure queued next reaches the client as soon as it reads.
            backlog.items.retain(|item| !matches!(item, Downstream::Headers { .. } | Downstream::Chunk(_)));
            backlog.bytes = 0;
            drop(backlog);
            self.client_too_slow(lease);
            return;
        }
        match session.tx.try_send(item) {
            Ok(()) => {}
            // A full channel: the client is behind. Main waited up to
            // CLIENT_GRACE for room on the worker's frame loop. The wait
            // now runs on its own task, with later items queued behind it
            // in order, so a short pause in reading loses nothing.
            Err(mpsc::error::TrySendError::Full(item)) => {
                let size = match &item { Downstream::Chunk(bytes) => bytes.len(), _ => 0 };
                backlog.bytes += size;
                backlog.items.push_back(item);
                backlog.draining = true;
                drop(backlog);
                let core = self.clone();
                let lease = lease.clone();
                tokio::spawn(async move { core.drain_backlog(&lease).await });
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                drop(backlog);
                self.client_too_slow(lease);
            }
        }
    }

    /// Deliver a session's backlog in order. Content waits at most
    /// CLIENT_GRACE per item; the item that ends the answer waits as long
    /// as the client takes (see send_last).
    async fn drain_backlog(self: &Arc<Self>, lease: &Arc<Lease>) {
        let session = &lease.session;
        loop {
            let item = {
                let mut backlog = session.backlog.lock().unwrap_or_else(|e| e.into_inner());
                match backlog.items.pop_front() {
                    Some(item) => {
                        if let Downstream::Chunk(bytes) = &item {
                            backlog.bytes = backlog.bytes.saturating_sub(bytes.len());
                        }
                        item
                    }
                    None => {
                        backlog.draining = false;
                        return;
                    }
                }
            };
            let content = matches!(item, Downstream::Headers { .. } | Downstream::Chunk(_));
            if !content {
                let _ = session.tx.send(item).await;
                continue;
            }
            match tokio::time::timeout(CLIENT_GRACE, session.tx.send(item)).await {
                Ok(Ok(())) => {}
                _ => {
                    // The client is too slow (or gone). Drop the waiting
                    // answer bytes. If the answer's ending was already
                    // queued (a failure, say), it still goes out;
                    // otherwise the job stops and the answer ends as
                    // client_too_slow.
                    let ending = {
                        let mut backlog = session.backlog.lock().unwrap_or_else(|e| e.into_inner());
                        let ending = backlog.items.drain(..).find(|item|
                            !matches!(item, Downstream::Headers { .. } | Downstream::Chunk(_)));
                        backlog.bytes = 0;
                        backlog.draining = false;
                        ending
                    };
                    match ending {
                        Some(item) => {
                            if !lease.abandoned.load(Ordering::Relaxed) {
                                self.client_gone(session);
                            }
                            send_last(session, item);
                        }
                        None if lease.abandoned.load(Ordering::Relaxed) =>
                            self.fail_session(session, RelayError::new(502, "client_too_slow",
                                "The answer was stopped because the client fell too far behind reading it.")),
                        None => self.client_too_slow(lease),
                    }
                    return;
                }
            }
        }
    }

    /// The client fell too far behind (or left): stop the job and end the
    /// answer with client_too_slow.
    fn client_too_slow(self: &Arc<Self>, lease: &Arc<Lease>) {
        // An abandoned lease was already given up (release_held can forward
        // a second item after the first found no room): end it only once.
        if lease.abandoned.load(Ordering::Relaxed) {
            return;
        }
        self.client_gone(&lease.session);
        // The cancelled lease forwards nothing more, and the stream
        // keeps the sender alive, so without this the client would read
        // what is buffered and then wait forever.
        self.fail_session(&lease.session, RelayError::new(502, "client_too_slow",
            "The answer was stopped because the client fell too far behind reading it."));
    }

    /// Error-hold: while this lease's response is an HTTP error, keep its
    /// body back so the terminal frame can judge it before anything reaches
    /// the client. Returns true when `bytes` was held. A body that would
    /// outgrow ERROR_HOLD_CAP is not held: the caller releases what is held
    /// (release_held) and forwards `bytes` as usual.
    fn hold_error_chunk(&self, lease: &Arc<Lease>, bytes: &[u8]) -> bool {
        {
            let mut held = lease.held_error.lock().unwrap_or_else(|e| e.into_inner());
            match held.as_mut() {
                Some(body) if body.len() + bytes.len() <= ERROR_HOLD_CAP =>
                    body.extend_from_slice(bytes),
                _ => return false,
            }
        }
        // Keep the comms reply excerpt (the error text) like any other body.
        self.accumulate(lease, bytes);
        true
    }

    /// Deliver what the lease is holding back, in order: the stashed
    /// Headers, then any held error body. A no-op once released.
    fn release_held(self: &Arc<Self>, lease: &Arc<Lease>) {
        let stashed = lease.stashed_headers.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some((status, content_type)) = stashed {
            self.forward(lease, Downstream::Headers { status, content_type });
        }
        let held = lease.held_error.lock().unwrap_or_else(|e| e.into_inner()).take();
        if let Some(body) = held.filter(|body| !body.is_empty()) {
            self.forward(lease, Downstream::Chunk(body));
        }
    }

    /// Take a held error response (stashed Headers plus held body) off the
    /// lease, to hand to failover as the answer of last resort.
    fn take_held_response(&self, lease: &Arc<Lease>) -> Option<HeldResponse> {
        let (status, content_type) =
            lease.stashed_headers.lock().unwrap_or_else(|e| e.into_inner()).take()?;
        let body = lease.held_error.lock().unwrap_or_else(|e| e.into_inner())
            .take().unwrap_or_default();
        Some(HeldResponse { status, content_type, body })
    }

    pub fn backend_failed(&self) -> RelayError {
        RelayError::new(502, "backend_error",
            "The worker could not complete the local model request.")
    }

    pub fn dispatch(&self, lease: &Arc<Lease>) -> Result<(), RelayError> {
        // Only the worker lookup needs the core lock. The prefix match and
        // the body copy below can be large, so they run after it is let go.
        let worker = self.lock().workers.get(&lease.worker).cloned();
        let Some(worker) = worker else {
            return Err(RelayError::new(502, "worker_disconnected", "The worker disconnected."));
        };
        // Cache stats: the record is still the PREVIOUS request's, so scoring
        // now measures how warm this request arrived for this backend,
        // exactly what the router's prefix-match picked. Then mark the record
        // as dispatched now: tie-breaking uses least-recently-dispatched, and
        // the record itself is only replaced on success (failures clear it).
        {
            let mut record = worker.record.lock().unwrap_or_else(|e| e.into_inner());
            if lease.kind == JobKind::Chat {
                let incoming = lease.session.body.get("messages")
                    .and_then(serde_json::Value::as_array);
                let score = match incoming {
                    Some(messages) if same_scope(record.as_ref(), lease.session.caller.as_deref(),
                                                 &lease.session.model) =>
                        matching_prefix(record.as_ref(), messages),
                    _ => 0,
                };
                lease.warm_score.store(score, Ordering::Relaxed);
            }
            if let Some(record) = record.as_mut() {
                record.dispatched = epoch();
            }
        }
        worker.cmd
            .send(ServerFrame::Job { id: lease.id.clone(), body: lease.session.body.clone() })
            .map_err(|_| RelayError::new(502, "worker_disconnected", "The worker disconnected."))
    }

    /// Accumulate response bytes for reply assembly (capped; over-cap marks
    /// the lease so its record gets cleared instead of stored).
    fn accumulate(&self, lease: &Arc<Lease>, bytes: &[u8]) {
        if lease.session.kind != JobKind::Chat {
            return;
        }
        let mut buffer = lease.accumulated.lock().unwrap_or_else(|e| e.into_inner());
        if buffer.len() + bytes.len() > REPLY_CAP {
            drop(buffer);
            lease.accumulated_too_big.store(true, Ordering::Relaxed);
            let mut cleared = lease.accumulated.lock().unwrap_or_else(|e| e.into_inner());
            cleared.clear();
            return;
        }
        buffer.extend_from_slice(bytes);
    }

    /// On a clean success: replace the worker's record with this request's
    /// messages plus the assistant reply assembled from the response.
    /// Non-streaming: parse the JSON body. Streaming: reassemble content and
    /// tool calls by index from the SSE deltas. Anything incomplete,
    /// ambiguous, oversized, or multi-choice clears the record instead.
    fn update_record(&self, lease: &Arc<Lease>) {
        if lease.session.kind != JobKind::Chat || lease.accumulated_too_big.load(Ordering::Relaxed) {
            self.clear_record(&lease.worker);
            return;
        }
        let bytes = lease.accumulated.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let text = String::from_utf8_lossy(&bytes);
        // Go by the content type the worker reported, not the body text: a
        // JSON answer can mention "data:" (as in "metadata:").
        let reply = if lease.streaming.load(Ordering::Relaxed) {
            assemble_stream_reply(&text)
        } else {
            assemble_plain_reply(&text)
        };
        let Some(reply) = reply else {
            self.clear_record(&lease.worker);
            return;
        };
        let Some(messages) = lease.session.body.get("messages").and_then(serde_json::Value::as_array)
        else {
            self.clear_record(&lease.worker);
            return;
        };
        let record = WorkerRecord::new(
            (lease.session.caller.clone(), lease.session.model.clone()),
            messages.clone(), Some(reply), epoch());
        if let Some(worker) = self.lock().workers.get(&lease.worker) {
            *worker.record.lock().unwrap_or_else(|e| e.into_inner()) = Some(record);
        }
    }

    /// Uncertain failure, cancellation, preemption, or disconnect: the
    /// worker's cached state can no longer be trusted — clear it.
    fn clear_record(&self, worker_id: &str) {
        if let Some(worker) = self.lock().workers.get(worker_id) {
            *worker.record.lock().unwrap_or_else(|e| e.into_inner()) = None;
        }
    }

    fn route_terminal(self: &Arc<Self>, worker_id: &str, id: &str, kind: TerminalKind) {
        let (lease, has_headers, abandoned) = {
            let core = self.lock();
            match core.jobs.get(id).filter(|lease| lease.worker == worker_id) {
                Some(lease) => (lease.clone(), lease.has_headers.load(Ordering::Relaxed),
                               lease.abandoned.load(Ordering::Relaxed)),
                None => return,
            }
        };
        if lease.session.kind == JobKind::Probe {
            // Only a held 4xx gets here still running (route() finishes a
            // probe on any other Headers). A clean client error means the
            // model takes no images; a resource failure, an Error frame or
            // an End with no Headers records no answer.
            let status = lease.status.load(Ordering::Relaxed);
            let no_images = kind == TerminalKind::End && refuses_images(status) && {
                let held = lease.held_error.lock().unwrap_or_else(|e| e.into_inner()).take();
                !is_worker_fault(status, held.as_deref().unwrap_or_default())
            };
            self.finish_probe(&lease.id, no_images.then_some(false));
            return;
        }
        // Error-hold verdict (Dec 24 2026): a job that ended cleanly (End)
        // with an HTTP error status is either the caller's fault (a bad
        // request: delivered as is, the worker is healthy) or the worker's
        // (out of GPU memory, engine not ready). A worker fault is treated
        // exactly like a worker Error frame: strike, hang failure,
        // failover. relay-worker passes backend statuses through verbatim
        // and ends with End, so the hub is where this must be judged.
        let status = lease.status.load(Ordering::Relaxed);
        let http_error = kind == TerminalKind::End && has_headers && status >= 400;
        let fault = if http_error {
            let held = lease.held_error.lock().unwrap_or_else(|e| e.into_inner());
            judge_error(status, held.as_deref().unwrap_or_default())
        } else {
            Fault::Caller
        };
        let worker_fault = http_error && fault == Fault::Worker;
        // The backend answered for itself: a real response reached the
        // relay and was not the worker's fault (a genuine client error
        // counts, the backend handled it correctly). Only this clears
        // strikes. A Cancelled frame is just the worker acknowledging the
        // relay's own Cancel (sent after abandon() or the reaper already
        // struck it), and an End with no Headers carried no response, so
        // neither is evidence of health. A benchmark is the hub's own
        // request, so only a 2xx answer to it counts: a model refusing it
        // with a 4xx measured nothing.
        let healthy = !abandoned && kind == TerminalKind::End && has_headers && !worker_fault
            && (lease.session.kind == JobKind::Chat || !http_error);
        let succeeded = healthy && !http_error;
        // Why the attempt failed on the worker's side (an Error frame or a
        // worker-fault HTTP error); None when the worker is not to blame.
        // Feeds the hang tracker and the comms outcome verbatim.
        let failure_reason: Option<String> = match &kind {
            TerminalKind::Error { budget: true, .. } => Some("timeout".to_string()),
            TerminalKind::Error { reason, .. } =>
                Some(reason.clone().unwrap_or_else(|| "backend_error".to_string())),
            _ if worker_fault => Some(format!("http_{status}")),
            _ => None,
        };
        // Any terminal frame is proof of worker liveness at the relay
        // protocol level; the worker process is responsive. An explicit
        // worker Error frame (backend failed / stream broke) or a
        // worker-fault HTTP error is a backend failure: count a strike
        // toward suspension. A healthy response (see `healthy` above)
        // clears the strike counter; anything else leaves it alone.
        // EXCEPTION: a "timeout" reason means the backend sent nothing for
        // 300s. Once that is a long prefill, not a broken machine, so the
        // first one is free; a run of them is a wedged backend and strikes
        // (see note_timeout).
        let worker: Option<Arc<WorkerState>> = {
            let core = self.lock();
            let worker = core.workers.get(worker_id).cloned();
            drop(core);
            if let Some(worker) = &worker {
                match &kind {
                    TerminalKind::Error { budget: true, .. } => self.note_timeout(worker),
                    TerminalKind::Error { budget: false, .. } =>
                        self.note_failure(worker, "worker_error"),
                    TerminalKind::End if worker_fault =>
                        self.note_failure(worker, failure_reason.as_deref().unwrap_or("http_error")),
                    TerminalKind::End if healthy => {
                        self.note_success(worker);
                        // A clean registration benchmark clears routing
                        // strikes, as it cleared every strike on main. A
                        // chat success does not (see STRIKE_EXPIRY_SECS).
                        if succeeded && lease.session.kind == JobKind::Benchmark {
                            worker.clear_rank_strikes();
                        }
                        // Owner-affinity window (Feature 1): a healthy
                        // completion by the machine owner refreshes the
                        // window to completion time — long jobs anchor the
                        // window at the END, not at dispatch.
                        if succeeded
                            && lease.session.caller.as_deref() == Some(worker.owner.as_str())
                        {
                            worker.owner_last_used_ms.store(
                                (epoch() * 1000.0) as u64, Ordering::Relaxed);
                        }
                    }
                    // A Cancelled ack, an End without Headers, or an End
                    // on an abandoned lease: no evidence either way.
                    TerminalKind::End | TerminalKind::Cancelled => {}
                }
            }
            worker
        };
        // Hang-failure bookkeeping (Dec 22 2026): EVERY failed chat attempt
        // counts — the worker's cumulative hang counter (never reset by a
        // success) and the query-signature failure tracker (same query
        // failing repeatedly => critical failure for admin payloads).
        if let (Some(reason), Some(worker)) = (&failure_reason, &worker) {
            self.note_hang_failure(&lease, worker, reason);
        }
        // Failover (Dec 22 2026): a failed attempt of ANY reason, while
        // nothing has reached the client yet (headers-hold keeps the whole
        // prefill window eligible, error-hold keeps an error body back),
        // reissues the SAME session on another worker instead of failing
        // the caller. A worker-fault HTTP error hands its own response to
        // failover, so the caller gets it if no other worker can serve.
        // The lease must be dropped BEFORE the failover starts: its
        // wait_release polls for the lease leaving the jobs table. The
        // failover runs detached, so this worker's frame loop goes on.
        if !abandoned && failure_reason.is_some() && self.failover_eligible(&lease) {
            let (code, message) = match &kind {
                TerminalKind::Error { budget: true, .. } =>
                    ("timeout", "The worker did not respond in time."),
                _ => ("backend_error", "The worker could not complete the local model request."),
            };
            self.set_outcome(&lease, failure_reason.as_deref().unwrap_or("backend_error"));
            // Failure: never trust the worker's cached conversation state.
            self.clear_record(&lease.worker);
            let held = match &kind {
                _ if worker_fault => self.take_held_response(&lease),
                TerminalKind::Error { reply, .. } => reply.clone(),
                _ => None,
            };
            {
                let mut core = self.lock();
                self.drop_lease(&lease, &mut core);
            }
            self.spawn_failover(lease, code, message, held);
            return;
        }
        if !abandoned {
            // Error frames now fail the caller immediately (504 for a
            // worker time budget, 502 otherwise) instead of leaving
            // the session to the 300s job timeout — and failover-eligible
            // errors never reach here at all.
            let item = match &kind {
                TerminalKind::End if has_headers => Downstream::End,
                TerminalKind::End | TerminalKind::Cancelled =>
                    Downstream::Failed(self.backend_failed()),
                TerminalKind::Error { budget: true, .. } => Downstream::Failed(RelayError::new(
                    504, "timeout", "The worker did not respond in time.")),
                // The worker sent the backend's own error reply and nothing
                // has reached the caller: hand it over as the answer (a job
                // pinned to this worker, or out of failover budget), so the
                // caller sees the real status and message.
                TerminalKind::Error { budget: false, reply: Some(reply), .. }
                    if !lease.session.response_started.load(Ordering::Relaxed) => {
                    self.forward(&lease, Downstream::Headers {
                        status: reply.status, content_type: reply.content_type.clone() });
                    if !reply.body.is_empty() {
                        self.forward(&lease, Downstream::Chunk(reply.body.clone()));
                    }
                    Downstream::End
                }
                TerminalKind::Error { budget: false, .. } =>
                    Downstream::Failed(self.backend_failed()),
            };
            // Headers-hold / error-hold: deliver the stashed Headers (and
            // any held error body) right before the terminal item, so a
            // lease that ended without a forwarded chunk still reaches the
            // client as a real response: a 200, a client error, or a
            // worker error that could not fail over (pinned, out of
            // budget).
            self.release_held(&lease);
            self.forward(&lease, item);
        }
        if lease.session.kind == JobKind::Chat {
            if succeeded {
                self.update_record(&lease);
                // Lifecycle reconciliation (observability only): compare the
                // full relay-side request time against the backend job time
                // the worker reported (see record_lifecycle). Runs after the
                // response has been fully relayed back, so A spans the whole
                // request as the client experienced it.
                self.record_lifecycle(&lease);
                // The query recovered: clear its failure-tracker history and
                // prune stale entries while we are at it.
                {
                    let core = self.lock();
                    let mut tracker = core.failures.lock().unwrap_or_else(|e| e.into_inner());
                    tracker.note_success(&lease.session.sig);
                    tracker.prune(epoch());
                }
            } else {
                // Failure, cancellation, error status, or disconnect: never
                // trust the worker's cached conversation state again.
                self.clear_record(&lease.worker);
            }
        }
        let outcome = failure_reason.unwrap_or_else(|| match kind {
            TerminalKind::End if succeeded => "ok".to_string(),
            TerminalKind::End if http_error => format!("http_{status}"),
            TerminalKind::Cancelled => "preempted".to_string(),
            _ => "backend_error".to_string(),
        });
        self.set_outcome(&lease, &outcome);
        let mut core = self.lock();
        self.drop_lease(&lease, &mut core);
    }

    pub async fn route(self: &Arc<Self>, worker_id: &str, frame: WorkerFrame) {
        match frame {
            WorkerFrame::Register { .. } => {}
            WorkerFrame::Stats { id, tokens, seconds, prompt_tokens, cached_tokens, ttft_secs } => {
                if let Some(lease) = self.lookup(worker_id, &id) {
                    lease.touch();
                    let selection = lease.selection;
                    let snapshot = RelayStatsSnapshot {
                        tokens,
                        prompt_tokens,
                        cached_tokens,
                        seconds,
                        ttft_secs,
                        queue_ms: selection.map(|s| s.queue_ms),
                        select_ms: selection.map(|s| s.select_ms),
                        cache_ms: selection.and_then(|s| s.cache_ms),
                    };
                    *lease.stats_snapshot.lock().unwrap_or_else(|e| e.into_inner()) = Some(snapshot);
                    self.record_stats(&lease, tokens, seconds, prompt_tokens, cached_tokens, ttft_secs);
                    // Feature A: opt-in relay_stats SSE event. The worker sends
                    // Stats before End, so this lands after every content chunk
                    // (including the backend's data: [DONE]) and before the
                    // stream closes. Only requests with `x-relay-stats: 1` on a
                    // streaming response emit it; all other responses are
                    // byte-for-byte unchanged.
                    if lease.session.stats_optin && lease.streaming.load(Ordering::Relaxed) {
                        let event = serde_json::json!({
                            "relay_stats": {
                                "tokens": snapshot.tokens,
                                "prompt_tokens": snapshot.prompt_tokens,
                                "cached_tokens": snapshot.cached_tokens,
                                "seconds": snapshot.seconds,
                                "ttft_secs": snapshot.ttft_secs,
                                "queue_ms": snapshot.queue_ms,
                                "select_ms": snapshot.select_ms,
                                "cache_ms": snapshot.cache_ms,
                            }
                        });
                        let line = format!("data: {event}\n\n").into_bytes();
                        // Never wait on the client here (this is the worker's
                        // frame loop), and ignore a send error: the client
                        // may already be gone.
                        // Behind any answer bytes still waiting for room.
                        let mut backlog = lease.session.backlog.lock()
                            .unwrap_or_else(|e| e.into_inner());
                        if backlog.draining {
                            backlog.items.push_back(Downstream::Chunk(line));
                        } else {
                            let _ = lease.session.tx.try_send(Downstream::Chunk(line));
                        }
                    }
                }
            }
            WorkerFrame::Headers { id, status, content_type } => {
                let Some(lease) = self.lookup(worker_id, &id) else { return };
                lease.touch();
                if lease.session.kind == JobKind::Probe {
                    if refuses_images(status) {
                        // Either "this model takes no images" or a resource
                        // failure dressed as a 4xx (llama.cpp's CUDA OOM is
                        // a 400). Hold the body; the End frame decides.
                        lease.status.store(status, Ordering::Relaxed);
                        *lease.held_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(Vec::new());
                        return;
                    }
                    // A 2xx means vision. Anything else (5xx, 408, 429, a
                    // 401 or 403 that refuses text too) says nothing about
                    // the model: record no answer.
                    self.finish_probe(&id, (200..300).contains(&status).then_some(true));
                    return;
                }
                lease.has_headers.store(true, Ordering::Relaxed);
                let media = content_type.split(';').next().unwrap_or("")
                    .trim().to_ascii_lowercase();
                lease.streaming.store(media == "text/event-stream", Ordering::Relaxed);
                let status = status.clamp(100, 599);
                // Headers-hold (Dec 22 2026): stash the worker's Headers
                // frame on the lease instead of forwarding it. It is
                // forwarded right before the first valid Chunk (or before
                // the terminal item on an empty body), so the client's
                // first-byte timing is unchanged while the ENTIRE prefill
                // window stays failover-eligible: response_started flips
                // only when content actually flows. Probe leases never get
                // here (handled above).
                *lease.stashed_headers.lock().unwrap_or_else(|e| e.into_inner()) =
                    Some((status, media));
                lease.status.store(status, Ordering::Relaxed);
                if status >= 400 {
                    *lease.held_error.lock().unwrap_or_else(|e| e.into_inner()) = Some(Vec::new());
                }
            }
            WorkerFrame::Chunk { id, data } => {
                let Some(lease) = self.lookup(worker_id, &id) else { return };
                lease.touch();
                // Workers split replies at CHUNK_SIZE, but relay-worker
                // 0.8.7 and older send a whole non-streaming reply as one
                // chunk, so accept anything up to MAX_FRAME. Those workers
                // also send an empty reply as one empty chunk: it carries
                // nothing, so it is skipped, and End delivers the Headers.
                match STANDARD.decode(data.as_bytes()) {
                    Ok(bytes) if bytes.is_empty() => {}
                    Ok(bytes) if bytes.len() <= MAX_FRAME => {
                        if self.hold_error_chunk(&lease, &bytes) {
                            return;
                        }
                        // Headers-hold: this is the first content byte the
                        // client will see — release the stashed Headers
                        // (and any held error body) right before it, in
                        // order.
                        self.release_held(&lease);
                        self.accumulate(&lease, &bytes);
                        self.forward(&lease, Downstream::Chunk(bytes));
                    }
                    _ => {
                        // A garbage chunk is a failed attempt on this worker:
                        // hang bookkeeping, then a seamless reissue when the
                        // client has seen nothing yet, else the old 502.
                        let worker = {
                            let core = self.lock();
                            core.workers.get(&lease.worker).cloned()
                        };
                        if let Some(worker) = &worker {
                            self.note_hang_failure(&lease, worker, "bad_chunk");
                        }
                        self.set_outcome(&lease, "bad_chunk");
                        if self.failover_eligible(&lease) {
                            {
                                let mut core = self.lock();
                                self.drop_lease(&lease, &mut core);
                            }
                            self.spawn_failover(lease, "bad_chunk",
                                "The worker sent an invalid chunk.", None);
                        } else {
                            self.fail_session(&lease.session,
                                RelayError::new(502, "bad_chunk", "The worker sent an invalid chunk."));
                            self.abandon(&lease);
                        }
                    }
                }
            }
            WorkerFrame::End { id } => self.route_terminal(worker_id, &id, TerminalKind::End),
            WorkerFrame::Error { id, reason, reply } => {
                // Only "timeout" is a healthy-but-long-query signal; anything
                // else (or absent — old workers) is a plain backend failure.
                let budget = reason.as_deref() == Some("timeout");
                let reply = reply.filter(|reply| (400..=599).contains(&reply.status))
                    .map(|reply| HeldResponse {
                        status: reply.status,
                        content_type: if reply.content_type.is_empty() {
                            "application/json".to_string()
                        } else {
                            reply.content_type
                        },
                        body: reply.body.into_bytes(),
                    });
                self.route_terminal(worker_id, &id, TerminalKind::Error { budget, reason, reply })
            }
            WorkerFrame::Cancelled { id } =>
                self.route_terminal(worker_id, &id, TerminalKind::Cancelled),
        }
    }

    /// Measure a worker that just registered, on its first model. A model
    /// that refuses the chat request (a 4xx, as an embedding model gives)
    /// says nothing about the machine's speed, so the next model is tried,
    /// up to BENCHMARK_MODELS of them. The first job is sent before this
    /// returns; the rest run in the background.
    pub async fn start_benchmark(self: &Arc<Self>, worker: &Arc<WorkerState>) {
        let models: Vec<String> = worker.models.iter().take(BENCHMARK_MODELS).cloned().collect();
        let mut models = models.into_iter();
        let Some(model) = models.next() else { return };
        let Some(mut attempt) = self.send_benchmark(worker, model).await else { return };
        let core = self.clone();
        let worker = worker.clone();
        tokio::spawn(async move {
            while core.benchmark_refused(attempt).await {
                let Some(model) = models.next() else { break };
                match core.send_benchmark(&worker, model).await {
                    Some(next) => attempt = next,
                    None => break,
                }
            }
        });
    }

    /// Send one benchmark job for `model`, pinned to `worker`. None when the
    /// worker is suspended, gone, or stays busy for the short wait.
    async fn send_benchmark(self: &Arc<Self>, worker: &Arc<WorkerState>, model: String)
        -> Option<BenchmarkJob> {
        if Self::suspended_now(worker) {
            return None; // suspended: no synthetic benchmark traffic either
        }
        let body = serde_json::json!({
            "model": model,
            "messages": [{"role": "user", "content": "Reply with exactly one word: ok."}],
            "max_tokens": BENCHMARK_TOKENS,
            "stream": true,
            "temperature": 0,
        });
        // Pinned: the benchmark measures this worker, never whichever peer
        // serving the same model happens to rank first. If it stays busy
        // for the short wait, the benchmark is skipped.
        let (session, rx) = Session::with_pin(
            Some(worker.id.clone()), None, None, 0, SPEED_FASTEST.to_string(), None, false,
            model, body, JobKind::Benchmark, false);
        let lease = self.reserve(session, false, Duration::from_secs(2), None).await.ok()?;
        let command = {
            let core = self.lock();
            core.workers.get(&lease.worker).map(|worker| worker.cmd.clone())
        };
        let Some(command) = command else {
            self.abandon(&lease);
            return None;
        };
        let body = lease.session.body.clone();
        let _ = command.send(ServerFrame::Job { id: lease.id.clone(), body });
        Some((lease, rx))
    }

    /// Wait for a benchmark job to end, then free its lease. True when the
    /// model refused the request with a 4xx, so another model may be tried;
    /// a worker fault, a timeout or a success ends the benchmark.
    async fn benchmark_refused(self: &Arc<Self>, (lease, mut rx): BenchmarkJob) -> bool {
        let deadline = tokio::time::Instant::now() + BENCHMARK;
        let mut status = 0;
        let refused = loop {
            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Some(Downstream::Headers { status: answered, .. })) => status = answered,
                Ok(Some(Downstream::End)) => break (400..500).contains(&status),
                Ok(Some(Downstream::Failed(_))) | Err(_) | Ok(None) => break false,
                Ok(Some(_)) => {}
            }
        };
        self.abandon(&lease);
        refused
    }

    /// True while a worker is suspended (bad): synthetic traffic (vision
    /// probes, benchmarks) must not touch it either — a wedged backend would
    /// just burn another strike cycle.
    fn suspended_now(worker: &WorkerState) -> bool {
        worker.suspended_until.load(Ordering::Relaxed) > epoch() as u64
    }

    /// Send a 1x1-image chat completion to a worker's backend through the
    /// standard job channel. The worker forwards it verbatim to its OpenAI-
    /// compatible backend. A 2xx means vision, a clean 400, 404, 415 or 422
    /// means none, and anything else (out of memory, still loading, no
    /// answer) records nothing so the vision retry asks again. The probe job never reaches
    /// a client, so its session channel is drained here. Returns once the
    /// probe is answered or has timed out.
    async fn send_probe(self: &Arc<Self>, worker: &Arc<WorkerState>, model: &str) {
        // Smallest valid PNG (1x1 transparent pixel), base64.
        const TINY_PNG: &str =
            "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mP8z8BQDwAEhQGAhKmMIQAAAABJRU5ErkJggg==";
        let body = serde_json::json!({
            "model": model,
            "messages": [{
                "role": "user",
                "content": [
                    {"type": "text", "text": "Reply with exactly: ok"},
                    {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{TINY_PNG}")}}
                ]
            }],
            "max_tokens": 8,
            "stream": false,
        });
        let (session, mut rx) = Session::new(
            None, None, 0, SPEED_FASTEST.to_string(), None, true, model.to_string(),
            body, JobKind::Probe);
        // Reserve WITHOUT competing with real traffic: probes may use a worker
        // even when busy, but never displace anything.
        let (lease_id, job, command) = {
            let mut core = self.lock();
            let target = match core.workers.get(&worker.id) {
                // Suspended: do not probe a worker that may be wedged.
                Some(w) if !w.closing.load(Ordering::Relaxed) && !Self::suspended_now(w) => w.clone(),
                _ => {
                    Self::clear_probing_model(&mut core, &worker.id, model);
                    return;
                }
            };
            let lease = self.lease_locked(session, &target, Allocation::None, None, &mut core, None);
            core.probing.insert(lease.id.clone(), (worker.id.clone(), model.to_string()));
            let job = ServerFrame::Job { id: lease.id.clone(), body: lease.session.body.clone() };
            (lease.id.clone(), job, target.cmd.clone())
        };
        if command.send(job).is_err() {
            self.finish_probe(&lease_id, None);
            return;
        }
        // route() finishes the probe when it answers, which drops the
        // session's sender and closes this channel. Hold only the id,
        // never the lease, or the channel could not close.
        let deadline = tokio::time::Instant::now() + PROBE;
        while let Ok(Some(_)) = tokio::time::timeout_at(deadline, rx.recv()).await {}
        // A no-op when route() already finished it; otherwise the probe
        // timed out or was dropped without an answer.
        self.finish_probe(&lease_id, None);
    }

    /// End a probe exactly once: free its slot and its probing bookkeeping,
    /// and record `answer` when there is one. None (the backend could not
    /// answer) leaves the model unknown, so the vision retry asks again.
    fn finish_probe(&self, lease_id: &str, answer: Option<bool>) {
        {
            let mut core = self.lock();
            let Some((worker_id, model)) = core.probing.remove(lease_id) else { return };
            Self::clear_probing_model(&mut core, &worker_id, &model);
            if let Some(lease) = core.jobs.get(lease_id).cloned() {
                Self::release_probe(&lease, &mut core);
            }
            if let (Some(vision), Some(worker)) = (answer, core.workers.get(&worker_id)) {
                worker.vision.lock().unwrap_or_else(|e| e.into_inner())
                    .insert(model, vision);
            }
        }
        self.changed.notify_waiters();
    }

    /// Mark `model` on `worker_id` as no longer being probed.
    fn clear_probing_model(core: &mut Core, worker_id: &str, model: &str) {
        if let Some(set) = core.probing_models.get_mut(worker_id) {
            set.remove(model);
            if set.is_empty() {
                core.probing_models.remove(worker_id);
            }
        }
    }

    /// Remove a probe lease and free its slot.
    fn release_probe(lease: &Arc<Lease>, core: &mut Core) {
        if core.jobs.remove(&lease.id).is_some()
            && let Some(worker) = core.workers.get(&lease.worker)
        {
            worker.job_count.fetch_sub(1, Ordering::Relaxed);
        }
    }

    /// Kick off vision discovery for one worker's models. Unknown models are
    /// probed in the background; already-known ones are skipped unless `force`.
    /// Never blocks the caller — returns immediately.
    pub fn discover_vision(self: &Arc<Self>, worker: &Arc<WorkerState>, force: bool) {
        self.probe_models(worker, force, false);
    }

    /// discover_vision, or with `retry` the background vision retry: that
    /// skips a worker with jobs running (a probe can make the backend load
    /// another model) and backs off per model (see VISION_RETRY_MAX_SECS).
    fn probe_models(self: &Arc<Self>, worker: &Arc<WorkerState>, force: bool, retry: bool) {
        if Self::suspended_now(worker) || (retry && worker.busy() > 0) {
            return;
        }
        // Pick and mark the models under one lock, so the vision retry and
        // a registration running together never probe a model twice.
        let candidates: Vec<String> = {
            let mut core = self.lock();
            let known = worker.vision.lock().unwrap_or_else(|e| e.into_inner());
            let busy = core.probing_models.entry(worker.id.clone()).or_default();
            let now = tokio::time::Instant::now();
            let retrying = retry && !force;
            let mut backoff = worker.vision_retry.lock().unwrap_or_else(|e| e.into_inner());
            let candidates: Vec<String> = worker.models.iter()
                .filter(|model| force || !known.contains_key(model.as_str()))
                .filter(|model| !busy.contains(model.as_str()))
                .filter(|model| !retrying || backoff.get(model.as_str()).is_none_or(|&(_, at)| at <= now))
                .cloned()
                .collect();
            for model in &candidates {
                if force {
                    backoff.remove(model);
                    continue;
                }
                if !retrying {
                    continue;
                }
                let sent = backoff.get(model).map_or(0, |&(sent, _)| sent);
                let wait = VISION_RETRY.as_secs()
                    .saturating_mul(1u64 << sent.min(16)).min(VISION_RETRY_MAX_SECS);
                // A little under the full wait, so the retry tick that
                // lands on it is not skipped by a few milliseconds.
                let wait = Duration::from_secs(wait).saturating_sub(Duration::from_secs(1));
                backoff.insert(model.clone(), (sent + 1, now + wait));
            }
            drop(backoff);
            busy.extend(candidates.iter().cloned());
            if busy.is_empty() {
                core.probing_models.remove(&worker.id);
            }
            candidates
        };
        if candidates.is_empty() {
            return;
        }
        // A few at a time: each probe is an image chat that can make the
        // backend load another model, and real requests wait meanwhile.
        let core = self.clone();
        let worker = worker.clone();
        tokio::spawn(async move {
            use futures::StreamExt as _;
            futures::stream::iter(candidates)
                .for_each_concurrent(VISION_PROBES_AT_ONCE, |model| {
                    let core = &core;
                    let worker = &worker;
                    async move { core.send_probe(worker, &model).await }
                })
                .await;
        });
    }

    /// Re-probe one model on one worker (badge click), forcing a fresh answer.
    pub fn reprobe_vision(self: &Arc<Self>, worker_id: &str, model: &str) -> bool {
        let worker = {
            let core = self.lock();
            core.workers.get(worker_id).cloned()
        };
        let Some(worker) = worker else { return false };
        if !worker.models.iter().any(|m| m == model) {
            return false;
        }
        // Force: clear any cached answer so discover_vision re-probes.
        {
            let mut known = worker.vision.lock().unwrap_or_else(|e| e.into_inner());
            known.remove(model);
        }
        self.discover_vision(&worker, true);
        true
    }

    /// Rediscover vision for every connected worker (dashboard button).
    pub fn rediscover_all_vision(self: &Arc<Self>) {
        self.discover_all_vision(true);
    }

    /// Run discover_vision for every connected worker.
    fn discover_all_vision(self: &Arc<Self>, force: bool) {
        self.probe_all_models(force, false);
    }

    fn probe_all_models(self: &Arc<Self>, force: bool, retry: bool) {
        let workers: Vec<Arc<WorkerState>> = {
            let core = self.lock();
            core.workers.values().cloned().collect()
        };
        for worker in workers {
            self.probe_models(&worker, force, retry);
        }
    }

    /// Every VISION_RETRY, probe the models whose vision is still unknown.
    /// A probe the backend could not answer (out of memory, still loading,
    /// timed out) records nothing; this is where it is asked again, so a
    /// machine that recovers gets its image traffic back.
    async fn vision_task(self: Arc<Self>) {
        let mut tick = tokio::time::interval(VISION_RETRY);
        tick.tick().await; // fires at once; registration already probes
        loop {
            tick.tick().await;
            self.probe_all_models(false, true);
        }
    }

    pub fn record_completion(&self, mut entry: Activity, status: u16) -> u64 {
        let mut core = self.lock();
        core.counters.requests += 1;
        if (200..300).contains(&status) {
            core.counters.succeeded += 1;
        } else {
            core.counters.failed += 1;
        }
        core.activity_seq += 1;
        let id = core.activity_seq;
        entry.id = id;
        core.activity.push_front(entry);
        while core.activity.len() > 24 {
            core.activity.pop_back();
        }
        id
    }

    /// Feature B: enrich the activity-ring entry correlated with `lease`
    /// (the monotonic id stored on the lease when the entry was recorded)
    /// with the job's Stats values and the lease's selection timing.
    /// Last-write-wins is fine for failover edge cases; entries recorded
    /// without a Stats frame keep their nulls.
    fn correlate_activity(&self, lease: &Arc<Lease>, tokens: u64, seconds: f64,
                          ttft: Option<f64>) {
        // The id is read under the core lock, the same lock link_activity
        // writes it under: one of the two always sees the other's data.
        let mut core = self.lock();
        let id = lease.activity_id.load(Ordering::Relaxed);
        enrich_activity(&mut core, id, tokens, seconds, ttft, lease.selection);
    }

    /// Feature B: tie activity entry `id` to the lease that served it. The
    /// worker's Stats frame can arrive before the api task records the
    /// entry; its values are already in the lease's stats snapshot then, so
    /// they are applied here instead of being lost.
    pub fn link_activity(&self, lease: &Arc<Lease>, id: u64) {
        let mut core = self.lock();
        lease.activity_id.store(id, Ordering::Relaxed);
        let snapshot = *lease.stats_snapshot.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(stats) = snapshot {
            enrich_activity(&mut core, id, stats.tokens, stats.seconds, stats.ttft_secs,
                            lease.selection);
        }
    }

    /// (model, best context, any-worker-vision) filtered by min_context.
    pub fn models_with_context(&self, min_context: u64) -> Vec<(String, u64, bool)> {
        let core = self.lock();
        let mut contexts: HashMap<String, u64> = HashMap::new();
        let mut vision: HashMap<String, bool> = HashMap::new();
        for worker in core.workers.values() {
            for model in &worker.models {
                let known = worker.contexts.get(model).copied().unwrap_or(0);
                let entry = contexts.entry(model.clone()).or_insert(0);
                *entry = (*entry).max(known);
                let known = worker.vision.lock().unwrap_or_else(|e| e.into_inner());
                let capable = known.get(model).copied().unwrap_or(false);
                let entry = vision.entry(model.clone()).or_insert(false);
                *entry = *entry || capable;
            }
        }
        let mut pairs: Vec<(String, u64, bool)> = contexts.into_iter()
            .map(|(model, best)| (model.clone(), best, vision.get(&model).copied().unwrap_or(false)))
            .filter(|(_, best, _)| min_context == 0 || *best >= min_context)
            .collect();
        pairs.sort();
        pairs
    }


    /// Admin-only per-worker stats reset (Feature C): clears the accumulated
    /// / displayed statistics for ONE worker — speed samples + benchmark,
    /// prefill samples, cache_stats totals (jobs, hits, token sums), timing
    /// aggregates, the lifetime hang-failure counter, and the last-selection
    /// timing. Deliberately does NOT touch in-flight job_count, connection
    /// state, paused/suspended state (or strikes/backoff ladder), worker
    /// identity/registration, or the prefix-cache record. A mid-job reset is
    /// fine: new samples simply start fresh. Returns false for an unknown id.
    pub fn reset_worker_stats(&self, worker_id: &str) -> bool {
        let core = self.lock();
        let Some(worker) = core.workers.get(worker_id) else { return false };
        *worker.speed.lock().unwrap_or_else(|e| e.into_inner()) = Speed::default();
        *worker.cache_stats.lock().unwrap_or_else(|e| e.into_inner()) = CacheStats::default();
        *worker.timing.lock().unwrap_or_else(|e| e.into_inner()) = Timing::default();
        worker.hang_failures.store(0, Ordering::Relaxed);
        *worker.last_selection.lock().unwrap_or_else(|e| e.into_inner()) = None;
        true
    }

    /// The owner name a worker id is registered under (None for an unknown
    /// id). Used by the dashboard to scope pause/unpause: a non-admin owner
    /// session may only toggle its OWN machines.
    pub fn worker_owner(&self, worker_id: &str) -> Option<String> {
        let core = self.lock();
        core.workers.get(worker_id).map(|worker| worker.owner.clone())
    }

    pub fn toggle_pause(&self, worker_id: &str) -> Option<bool> {
        let core = self.lock();
        let worker = core.workers.get(worker_id)?;
        let new_state = !worker.paused.load(Ordering::Relaxed);
        worker.paused.store(new_state, Ordering::Relaxed);
        if !new_state {
            // Explicitly bringing a worker back online is a human decision:
            // clear its strikes, suspension, and the backoff ladder so it
            // starts from a clean 300s base, exactly like a fresh recovery.
            worker.failures.store(0, Ordering::Relaxed);
            worker.clear_rank_strikes();
            worker.timeouts.store(0, Ordering::Relaxed);
            worker.suspended_until.store(0, Ordering::Relaxed);
            worker.suspensions.store(0, Ordering::Relaxed);
            worker.generation.fetch_add(1, Ordering::Relaxed);
            tracing::info!(
                "worker {} ({}) un-paused by the dashboard: strikes, suspension, and \
                 backoff ladder reset", worker.name, worker.id);
        }
        let worker = worker.clone();
        drop(core);
        self.remember_worker(&worker);
        self.changed.notify_waiters();
        Some(new_state)
    }

    /// Pool utilization snapshot for the surplus gate: fraction of connected
    /// (non-paused, non-closing) worker slots currently busy, plus the queue
    /// depth. "Surplus exists" must be measurable, not vibes (spec v1).
    pub fn utilization(&self) -> (f64, usize) {
        let mut slots = 0u32;
        let mut busy = 0u32;
        {
            let core = self.lock();
            for w in core.workers.values() {
                if w.closing.load(Ordering::Relaxed) || w.paused.load(Ordering::Relaxed) {
                    continue;
                }
                slots += w.slots;
                busy += w.busy() as u32;
            }
        }
        let fraction = if slots == 0 { 1.0 } else { busy as f64 / slots as f64 };
        (fraction, self.waiting.load(Ordering::Relaxed))
    }

    pub fn status(&self) -> serde_json::Value {
        // Ledger bar read before the core lock: display-only use (the effective
        // tok/s column clamps raw samples the way credits are paid). The
        // ledger is a leaf store and never calls back into the core.
        let bar = self.ledger.bar();
        let core = self.lock();
        let mut workers: Vec<&Arc<WorkerState>> = core.workers.values().collect();
        workers.sort_by(|a, b| a.name.cmp(&b.name));
        let worker_json: Vec<serde_json::Value> = workers.iter().map(|worker| {
            let (benchmark, average, samples) = worker.speed_view();
            let raw_samples = worker.raw_samples();
            let prefill_avg = worker.prefill_average();
            // Raw tok/s shows the machine's TRUE decode speed: completion
            // tokens ÷ generation time (total − time-to-first-token), which
            // excludes prompt-processing time. Falls back to end-to-end
            // throughput for workers that don't report ttft. Display only —
            // credits are still paid on the full-cost speed via record_job.
            let raw_avg = worker.measured_tok_s();
            let effective_avg = if raw_samples.is_empty() {
                None
            } else {
                Some(effective_average(&raw_samples, bar))
            };
            let cooldown_minutes = self.cooldown_minutes.load(Ordering::Relaxed);
            let last_request = worker.last_request.load(Ordering::Relaxed);
            let owner_last_used_ms = worker.owner_last_used_ms.load(Ordering::Relaxed);
            let known = worker.vision.lock().unwrap_or_else(|e| e.into_inner());
            let vision: Vec<serde_json::Value> = worker.models.iter().map(|model| {
                serde_json::json!({
                    "model": model,
                    // true | false | null (null = unknown, not yet probed)
                    "vision": known.get(model).copied(),
                })
            }).collect();
            drop(known);
            let now_epoch = epoch() as u64;
            let failures = worker.failures.load(Ordering::Relaxed);
            let last_selection = *worker.last_selection.lock().unwrap_or_else(|e| e.into_inner());
            let suspended_until = worker.suspended_until.load(Ordering::Relaxed);
            let suspended_remaining_secs = suspended_until.saturating_sub(now_epoch);
            let cache = {
                let stats = worker.cache_stats.lock().unwrap_or_else(|e| e.into_inner());
                serde_json::json!({
                    "jobs": stats.jobs,
                    "routed_warm": stats.routed_warm,
                    "backend_hits": stats.backend_hits,
                    "consecutive_hits": stats.consecutive_hits,
                    "best_streak": stats.best_streak,
                    "prompt_tokens": stats.prompt_tokens,
                    "cached_tokens": stats.cached_tokens,
                    "completion_tokens": stats.completion_tokens,
                    "jobs_no_usage": stats.jobs_no_usage,
                    // Token-weighted hit rate: cached prefill / total prefill.
                    // This is the number that shows real compute saved.
                    "hit_rate": if stats.prompt_tokens > 0 {
                        serde_json::json!(stats.cached_tokens as f64 / stats.prompt_tokens as f64)
                    } else {
                        serde_json::Value::Null
                    },
                    // Job-weighted hit rate: fraction of jobs that hit.
                    "job_hit_rate": if stats.jobs > stats.jobs_no_usage {
                        serde_json::json!(stats.backend_hits as f64
                            / (stats.jobs - stats.jobs_no_usage) as f64)
                    } else {
                        serde_json::Value::Null
                    },
                })
            };
            serde_json::json!({
                "id": worker.id, "name": worker.name, "owner": worker.owner,
                "version": worker.version,
                "models": worker.models,
                "vision": vision,
                "cache": cache,
                "slots": worker.slots, "busy": worker.busy(),
                "effective_busy": worker.slots.saturating_sub(worker.cooldown_free(cooldown_minutes) as u32),
                "since": worker.connected_at, "paused": worker.paused.load(Ordering::Relaxed), "benchmark": benchmark,
                "average": average, "samples": samples,
                // Three speeds per worker (dashboard, Dec 18 2026): prefill =
                // prompt tokens / TTFT; raw = the measured completion speed;
                // effective = raw clamped to [MIN_CREDIT_TPS, bar*3] — the
                // speed credits are actually paid on. Nulls = no samples yet.
                "prefill_avg": prefill_avg, "raw_avg": raw_avg,
                "effective_avg": effective_avg, "bar": bar,
                // Time allocation (owner dashboard, Dec 19 2026): measured
                // prefill vs generation seconds + percentages + speeds for
                // this worker, plus the lifecycle reconciliation (full
                // relay-side request time vs backend job time => work vs
                // overhead). Cache-read time is not measured separately;
                // see the cache.hit_rate above.
                "timing": timing_json(&worker.timing_view()),
                // Most recent assignment's selection timing (Feature D):
                // select_ms is TOTAL find time incl. queue wait; queue_ms is
                // its waiting portion; select_cache_ms is prefix/cache-match
                // time (null when no matching ran). Null before first assign.
                "last_select_ms": last_selection.map(|s| s.select_ms),
                "last_queue_ms": last_selection.map(|s| s.queue_ms),
                "last_select_cache_ms": last_selection.and_then(|s| s.cache_ms),
                "last_request": if last_request == 0 { serde_json::Value::Null } else { serde_json::json!(last_request) },
                // Owner-affinity window anchor (Feature 1): when the machine
                // owner last used this worker themselves (epoch SECONDS,
                // null = never). Guests are kept off the worker for
                // OWNER_AFFINITY_SECS after this timestamp.
                "owner_last_request": if owner_last_used_ms == 0 {
                    serde_json::Value::Null
                } else {
                    serde_json::json!(owner_last_used_ms / 1000)
                },
                "cooldown_remaining_secs": worker.cooldown_remaining(cooldown_minutes),
                "last_client": worker.last_client.load(Ordering::Relaxed),
                "failures": failures,
                // Timeouts in a row (see WorkerState::timeouts).
                "timeouts": worker.timeouts.load(Ordering::Relaxed),
                // Cumulative lifetime hang failures (never reset by success,
                // unlike the consecutive strikes above). Visible to all
                // roles: your machine's reliability history.
                "hang_failures": worker.hang_failures.load(Ordering::Relaxed),
                "suspended_until": suspended_until,
                "suspensions": worker.suspensions.load(Ordering::Relaxed),
                "suspended_remaining_secs": suspended_remaining_secs,
            })
        }).collect();
        let activity: Vec<serde_json::Value> = core.activity.iter().map(|entry| serde_json::json!({
            "timestamp": entry.timestamp, "model": entry.model, "preference": entry.preference,
            "caller": entry.caller, "client": entry.client, "cache_key": entry.cache_key,
            "status": entry.status, "worker": entry.worker, "worker_name": entry.worker_name,
            "ms": entry.ms,
            // Feature B enriched fields (null until a Stats frame arrives).
            "tokens": entry.tokens, "secs": entry.secs, "ttft": entry.ttft,
            "queue_ms": entry.queue_ms, "select_ms": entry.select_ms, "cache_ms": entry.cache_ms,
        })).collect();
        // Per-model stats (multi-model normalization, Dec 20 2026): trailing-
        // window raw tokens/seconds/jobs + average speed + credit ratio +
        // baseline flag. The ledger is a leaf store that never calls back into
        // the core, so reading it while holding the core lock is safe (same
        // pattern as `bar` above). Empty map until the first chat job lands.
        let last_clients: std::collections::HashSet<u32> = workers.iter()
            .map(|worker| worker.last_client.load(Ordering::Relaxed))
            .filter(|number| *number != 0)
            .collect();
        let models: serde_json::Map<String, serde_json::Value> = self.ledger.models_snapshot()
            .into_iter()
            .collect();
        serde_json::json!({
            "workers": worker_json,
            "cooldown_minutes": self.cooldown_minutes.load(Ordering::Relaxed),
            "counts": {
                "requests": core.counters.requests, "succeeded": core.counters.succeeded,
                "failed": core.counters.failed, "preempts": core.counters.preempts,
                "reissued": core.counters.reissued, "benchmarks": core.counters.benchmarks,
            },
            "waiting": self.waiting.load(Ordering::Relaxed),
            "cache_entries": core.workers.values().filter(|w| w.record.lock().unwrap_or_else(|e| e.into_inner()).is_some()).count(),
            // Only the keys behind each worker's "last client" chip: the
            // dashboard needs nothing else from this map.
            "client_map": core.clients.keys_for(&last_clients).into_iter()
                .map(|(number, key)| serde_json::json!({"client": number, "key": key}))
                .collect::<Vec<_>>(),
            "activity": activity,
            "models": models,
        })
    }
}

/// Assemble the assistant reply from a non-streaming JSON response body.
/// Returns None when ambiguous (multiple choices), incomplete, or invalid.
fn assemble_plain_reply(text: &str) -> Option<serde_json::Value> {
    let value: serde_json::Value = serde_json::from_str(text).ok()?;
    let choices = value.get("choices")?.as_array()?;
    if choices.len() != 1 {
        return None;
    }
    let message = choices[0].get("message")?;
    // Only store when the turn actually completed.
    if choices[0].get("finish_reason").and_then(serde_json::Value::as_str) != Some("stop") {
        return None;
    }
    Some(message.clone())
}

/// Reassemble the assistant reply from an SSE stream: content and tool calls
/// by index, across deltas. Returns None on incomplete/ambiguous streams.
fn assemble_stream_reply(text: &str) -> Option<serde_json::Value> {
    let mut content = String::new();
    let mut tool_calls: Vec<serde_json::Value> = Vec::new();
    let mut finished = false;
    let mut saw_choice = false;
    for line in text.lines() {
        let Some(payload) = line.strip_prefix("data:").map(str::trim) else { continue };
        if payload == "[DONE]" {
            break;
        }
        let Ok(value) = serde_json::from_str::<serde_json::Value>(payload) else { continue };
        let Some(choices) = value.get("choices").and_then(serde_json::Value::as_array) else { continue };
        // The usage-only tail chunk (stream_options.include_usage, which
        // the worker always asks for) has no choices: nothing to assemble.
        // More than one choice (n > 1) cannot be cached as one reply.
        let choice = match choices.as_slice() {
            [] => continue,
            [choice] => choice,
            _ => return None,
        };
        saw_choice = true;
        if let Some(delta) = choice.get("delta") {
            if let Some(piece) = delta.get("content").and_then(serde_json::Value::as_str) {
                content.push_str(piece);
            }
            if let Some(calls) = delta.get("tool_calls").and_then(serde_json::Value::as_array) {
                for call in calls {
                    let index = call.get("index").and_then(serde_json::Value::as_u64).unwrap_or(0) as usize;
                    while tool_calls.len() <= index {
                        tool_calls.push(serde_json::json!({"id": "", "type": "function",
                            "function": {"name": "", "arguments": ""}}));
                    }
                    let slot = &mut tool_calls[index];
                    if let Some(id) = call.get("id").and_then(serde_json::Value::as_str) {
                        slot["id"] = serde_json::json!(id);
                    }
                    if let Some(function) = call.get("function") {
                        if let Some(name) = function.get("name").and_then(serde_json::Value::as_str) {
                            slot["function"]["name"] = serde_json::json!(name);
                        }
                        if let Some(args) = function.get("arguments").and_then(serde_json::Value::as_str) {
                            slot["function"]["arguments"] =
                                serde_json::json!(slot["function"]["arguments"].as_str().unwrap_or("").to_string() + args);
                        }
                    }
                }
            }
        }
        if choice.get("finish_reason").and_then(serde_json::Value::as_str).is_some() {
            finished = true;
        }
    }
    if !saw_choice || !finished {
        return None;
    }
    let mut message = serde_json::json!({"role": "assistant", "content": content});
    if !tool_calls.is_empty() {
        message["tool_calls"] = serde_json::Value::Array(tool_calls);
    }
    Some(message)
}

#[cfg(test)]
mod reply_tests {
    use super::*;

    #[test]
    fn plain_reply_requires_single_stopped_choice() {
        let ok = r#"{"choices":[{"message":{"role":"assistant","content":"hi"},"finish_reason":"stop"}]}"#;
        assert!(assemble_plain_reply(ok).is_some());
        let multi = r#"{"choices":[{"message":{"content":"a"},"finish_reason":"stop"},{"message":{"content":"b"},"finish_reason":"stop"}]}"#;
        assert!(assemble_plain_reply(multi).is_none());
        let incomplete = r#"{"choices":[{"message":{"content":"a"},"finish_reason":"length"}]}"#;
        assert!(assemble_plain_reply(incomplete).is_none());
        assert!(assemble_plain_reply("not json").is_none());
    }

    #[test]
    fn stream_reply_assembles_content_and_tool_calls() {
        // Build every SSE line as a json! value — no literal JSON strings,
        // so no escaping traps.
        let line = |value: &serde_json::Value| format!("data: {}\n", value);
        let content_delta = |text: &str| {
            serde_json::json!({"choices": [{"delta": {"content": text}}]})
        };
        let mut stream = String::new();
        stream.push_str(&line(&content_delta("Hello ")));
        stream.push_str(&line(&content_delta("world")));
        let arg1 = serde_json::json!({"choices": [{"delta": {"tool_calls": [
            {"index": 0, "id": "call_1",
             "function": {"name": "get_weather", "arguments": "{\"city\":"}}
        ]}}]});
        let arg2 = serde_json::json!({"choices": [{"delta": {"tool_calls": [
            {"index": 0, "function": {"arguments": "\"Paris\"}"}}
        ]}}]});
        let finish = serde_json::json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]});
        for value in [&arg1, &arg2, &finish] {
            stream.push_str(&line(value));
        }
        stream.push_str("data: [DONE]\n");
        let reply = assemble_stream_reply(&stream).unwrap();
        assert_eq!(reply["content"], "Hello world");
        assert_eq!(reply["tool_calls"][0]["id"], "call_1");
        assert_eq!(reply["tool_calls"][0]["function"]["name"], "get_weather");
        assert_eq!(reply["tool_calls"][0]["function"]["arguments"], "{\"city\":\"Paris\"}");
        // incomplete stream (no finish_reason) => None
        let incomplete = line(&content_delta("hi"));
        assert!(assemble_stream_reply(&incomplete).is_none());
    }

    /// The worker asks for stream_options.include_usage, so backends end
    /// the stream with a usage-only chunk whose choices array is empty.
    /// That chunk carries no reply text and must not void the reply.
    #[test]
    fn stream_reply_ignores_the_usage_only_tail_chunk() {
        let line = |value: serde_json::Value| format!("data: {value}\n\n");
        let mut stream = String::new();
        stream.push_str(&line(serde_json::json!({"choices": [{"delta": {"content": "Hi"}}]})));
        stream.push_str(&line(serde_json::json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})));
        stream.push_str(&line(serde_json::json!({"choices": [],
            "usage": {"prompt_tokens": 5, "completion_tokens": 1, "total_tokens": 6}})));
        stream.push_str("data: [DONE]\n\n");
        let reply = assemble_stream_reply(&stream).expect("the usage tail is skipped");
        assert_eq!(reply["content"], "Hi");
        // More than one choice (n > 1) still cannot be cached.
        let multi = line(serde_json::json!({"choices": [
            {"delta": {"content": "a"}, "finish_reason": "stop"},
            {"delta": {"content": "b"}, "finish_reason": "stop"}]}));
        assert!(assemble_stream_reply(&multi).is_none());
    }
}

#[cfg(test)]
mod speed_tests {
    use super::*;

    #[test]
    fn effective_average_without_bar_is_raw_average() {
        // Fresh network: nothing in the ledger window yet.
        let samples = [5.0, 15.0, 25.0];
        let eff = effective_average(&samples, None);
        assert!((eff - 15.0).abs() < 1e-9, "eff={eff}");
    }

    #[test]
    fn effective_average_clamps_like_the_ledger() {
        // Bar 20 => credited range [10, 60]. A 5 tok/s sample floors to 10,
        // a 200 tok/s sample caps at 60, 30 stays put.
        let samples = [5.0, 30.0, 200.0];
        let eff = effective_average(&samples, Some(20.0));
        // (10 + 30 + 60) / 3 = 33.33...
        assert!((eff - 100.0 / 3.0).abs() < 1e-9, "eff={eff}");
    }

    #[test]
    fn effective_average_cap_never_below_floor() {
        // Degenerate bar: cap < MIN_CREDIT_TPS must not panic (clamp with
        // min > max). The cap lifts to the floor, so every sample earns floor.
        let samples = [2.0, 8.0];
        let eff = effective_average(&samples, Some(1.0));
        assert!((eff - 10.0).abs() < 1e-9, "eff={eff}");
    }

    #[test]
    fn effective_average_empty_is_zero() {
        assert_eq!(effective_average(&[], None), 0.0);
        assert_eq!(effective_average(&[], Some(50.0)), 0.0);
    }

    #[test]
    fn prefill_samples_are_sanity_checked() {
        let mut speed = Speed::default();
        speed.record_prefill(f64::NAN);
        speed.record_prefill(0.0);
        speed.record_prefill(-5.0);
        speed.record_prefill(f64::INFINITY);
        speed.record_prefill(MAX_SPEED + 1.0);
        assert!(speed.prefill.is_empty(), "insane values rejected");
        speed.record_prefill(120.5);
        assert_eq!(speed.prefill.len(), 1);
        assert_eq!(*speed.prefill.front().unwrap(), 120.5);
    }

    #[test]
    fn prefill_samples_keep_last_owner_samples() {
        let mut speed = Speed::default();
        for i in 0..(OWNER_SAMPLES + 5) {
            speed.record_prefill(i as f64 + 1.0);
        }
        assert_eq!(speed.prefill.len(), OWNER_SAMPLES);
        // Oldest dropped: the deque holds the newest OWNER_SAMPLES values
        // (pushed 1.0..=15.0 => keeps 6.0..=15.0).
        let first = (OWNER_SAMPLES + 5) as f64 - OWNER_SAMPLES as f64 + 1.0;
        let last = (OWNER_SAMPLES + 5) as f64;
        assert_eq!(speed.prefill.front(), Some(&first));
        assert_eq!(speed.prefill.back(), Some(&last));
    }
}

#[cfg(test)]
pub(crate) use test_core::TestCore;

#[cfg(test)]
mod test_core {
    use super::*;
    use crate::test_support::TempDir;

    /// A RelayCore built directly (no spawned tasks) over fresh store files
    /// in a temp folder of its own, so unit tests can drive it step by step
    /// and never share a file. The folder is removed when this is dropped.
    /// It derefs to the `Arc<RelayCore>`.
    pub(crate) struct TestCore {
        // Declared before `dir` so it drops first: the stores flush on drop,
        // then the folder goes.
        pub core: Arc<RelayCore>,
        pub dir: TempDir,
    }

    impl TestCore {
        pub(crate) fn new(tag: &str) -> Self {
            Self::with(tag, Arc::new(WorkerStateStore::in_memory()), 0)
        }

        pub(crate) fn with(
            tag: &str,
            worker_state: Arc<WorkerStateStore>,
            auto_pause_suspensions: u32,
        ) -> Self {
            let dir = TempDir::new(&format!("sched-{tag}"));
            let core = Arc::new(RelayCore {
                inner: Mutex::new(Core::default()),
                waiting: AtomicUsize::new(0),
                cooldown_minutes: AtomicU64::new(0),
                usage: Arc::new(UsageStore::open(dir.file("usage")).unwrap()),
                ledger: Arc::new(LedgerStore::open(dir.file("ledger")).unwrap()),
                exchange: Arc::new(ExchangeStore::open(dir.file("exchange")).unwrap()),
                availability: Arc::new(AvailabilityStore::open(dir.file("avail")).unwrap()),
                abuse: Arc::new(AbuseMonitor::open(dir.file("abuse")).unwrap()),
                worker_state,
                preempt_cooldown_ms: AtomicU64::new(30_000),
                owner_affinity_ms: AtomicU64::new((OWNER_AFFINITY_SECS * 1000.0) as u64),
                preempt_hold_ms: AtomicU64::new((PREEMPT_HOLD_SECS * 1000.0) as u64),
                comms_tx: mpsc::unbounded_channel().0,
                failover_attempts: 2,
                auto_pause_suspensions,
                changed: Notify::new(),
            });
            TestCore { core, dir }
        }
    }

    impl std::ops::Deref for TestCore {
        type Target = Arc<RelayCore>;
        fn deref(&self) -> &Arc<RelayCore> {
            &self.core
        }
    }

    #[test]
    fn same_tag_gets_separate_store_files_removed_on_drop() {
        let a = TestCore::new("same");
        let b = TestCore::new("same");
        assert_ne!(a.dir.path(), b.dir.path());
        a.ledger.record_consumption("bob", 100);
        a.ledger.flush().unwrap();
        assert!(a.dir.file("ledger").exists());
        assert!(!b.dir.file("ledger").exists(), "b sees a's ledger file");
        let folder = a.dir.path().to_path_buf();
        drop(a);
        assert!(!folder.exists(), "the store files outlived the test");
    }
}

#[cfg(test)]
mod timing_tests {
    use super::*;

    #[test]
    fn timing_accumulates_prefill_and_generation() {
        let mut timing = Timing::default();
        timing.record(0.25, 0.75, Some(5), 10);
        timing.record(1.0, 3.0, Some(100), 40);
        assert_eq!(timing.jobs, 2);
        assert!((timing.prefill_secs - 1.25).abs() < 1e-9);
        assert!((timing.generation_secs - 3.75).abs() < 1e-9);
        assert_eq!(timing.prefill_tokens, 105);
        assert_eq!(timing.generation_tokens, 50);
        // A job without usage info still splits time; token counts stay 0.
        timing.record(0.5, 0.5, None, 7);
        assert_eq!(timing.jobs, 3);
        assert_eq!(timing.prefill_tokens, 105);
        assert_eq!(timing.generation_tokens, 57);
    }

    #[test]
    fn timing_rejects_insane_values() {
        let mut timing = Timing::default();
        timing.record(f64::NAN, 1.0, None, 1);
        timing.record(0.0, 1.0, None, 1);
        timing.record(-1.0, 1.0, None, 1);
        timing.record(1.0, f64::INFINITY, None, 1);
        timing.record(1.0, -1.0, None, 1);
        assert_eq!(timing.jobs, 0, "insane splits rejected");
        // Zero generation time is legitimate (prefill-only job); negative is
        // not.
        timing.record(1.0, 0.0, None, 0);
        assert_eq!(timing.jobs, 1);
    }

    #[test]
    fn timing_json_is_null_until_there_is_measured_time() {
        let empty = timing_json(&Timing::default());
        assert_eq!(empty["jobs"], 0);
        assert!(empty["prefill_pct"].is_null(), "no measurement => null, never NaN");
        assert!(empty["generation_pct"].is_null());
        assert!(empty["prefill_tok_s"].is_null());
        assert!(empty["generation_tok_s"].is_null());

        let mut timing = Timing::default();
        timing.record(0.5, 1.5, Some(100), 30);
        let json = timing_json(&timing);
        assert!((json["prefill_pct"].as_f64().unwrap() - 0.25).abs() < 1e-9);
        assert!((json["generation_pct"].as_f64().unwrap() - 0.75).abs() < 1e-9);
        assert!((json["prefill_tok_s"].as_f64().unwrap() - 200.0).abs() < 1e-9);
        assert!((json["generation_tok_s"].as_f64().unwrap() - 20.0).abs() < 1e-9);
    }

    /// A RelayCore for driving record_stats/status deterministically.
    fn fixture() -> TestCore {
        TestCore::new("timing")
    }

    #[test]
    fn repeated_suspension_rounds_auto_pause_the_worker() {
        // Dec 22 2026 (Doug): a worker that keeps failing WITHOUT a single
        // success must eventually be quarantined (paused, like a manual
        // dashboard pause) instead of being re-admitted forever at the
        // backoff ladder's 1h cap. Field case: aaron-pc burned jobs all day.
        let core = TestCore::with("auto-pause", Arc::new(WorkerStateStore::in_memory()), 3);
        let (tx, _rx) = mpsc::unbounded_channel();
        let worker = Arc::new(WorkerState::new(
            "w-auto-pause".to_string(), "owner".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx));

        // Three full ladder rounds: BAD_STRIKES failures each; force each
        // previous suspension to have expired so every round is a fresh rung.
        for round in 1..=3u32 {
            worker.suspended_until.store(0, Ordering::Relaxed);
            for _ in 0..3 {
                core.note_failure(&worker, "worker_error");
            }
            assert_eq!(worker.suspensions.load(Ordering::Relaxed), round);
            assert_eq!(
                worker.paused.load(Ordering::Relaxed),
                round >= 3,
                "auto-paused exactly at the third unrecovered suspension round"
            );
        }
        // A success (note_success) resets the ladder — an auto-paused worker
        // is recovered the same way as a manual one: un-pause on the dashboard.
        core.note_success(&worker);
        assert_eq!(worker.suspensions.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn record_stats_fills_worker_timing_and_status() {
        let core = fixture();
        let (tx, _rx) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            "w1".to_string(), "alice".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        let (session, _rx) = Session::new(
            Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat);
        let lease = Arc::new(Lease::new(session, worker.id.clone()));
        // 100 completion tokens in 4s, 1s to first token, 500 prompt tokens
        // (200 cached): prefill 25% / generation 75%.
        core.record_stats(&lease, 100, 4.0, Some(500), Some(200), Some(1.0));
        let timing = worker.timing_view();
        assert_eq!(timing.jobs, 1);
        assert!((timing.prefill_secs - 1.0).abs() < 1e-9);
        assert!((timing.generation_secs - 3.0).abs() < 1e-9);
        assert_eq!(timing.prefill_tokens, 500);
        assert_eq!(timing.generation_tokens, 100);
        // Jobs without ttft (non-streaming) cannot be split: no contribution.
        core.record_stats(&lease, 50, 2.0, Some(100), None, None);
        assert_eq!(worker.timing_view().jobs, 1);
        // The status JSON carries the split for this worker.
        let status = core.status();
        let timing = &status["workers"][0]["timing"];
        assert!((timing["prefill_pct"].as_f64().unwrap() - 0.25).abs() < 1e-9);
        assert!((timing["generation_pct"].as_f64().unwrap() - 0.75).abs() < 1e-9);
        assert!((timing["prefill_tok_s"].as_f64().unwrap() - 500.0).abs() < 1e-9);
        assert!((timing["generation_tok_s"].as_f64().unwrap() - (100.0 / 3.0)).abs() < 1e-9);
    }

    #[test]
    fn record_stats_ignores_overbudget_and_insane_ttft() {
        let core = fixture();
        let (tx, _rx) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            "w1".to_string(), "alice".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        let (session, _rx) = Session::new(
            Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({}), JobKind::Chat);
        let lease = Arc::new(Lease::new(session, worker.id.clone()));
        // ttft not strictly before completion: no split.
        core.record_stats(&lease, 10, 1.0, Some(5), None, Some(1.0));
        // Beyond the job budget: no split.
        core.record_stats(&lease, 10, JOB.as_secs_f64() + 1.0, Some(5), None, Some(0.5));
        assert_eq!(worker.timing_view().jobs, 0);
    }

    #[test]
    fn lifecycle_reconciles_relay_time_against_backend_time() {
        let mut timing = Timing::default();
        // A = 2.0s relay-side, B = 1.5s backend => 0.5s overhead.
        timing.record_lifecycle(2.0, 1.5);
        timing.record_lifecycle(1.0, 0.25);
        assert_eq!(timing.relay_jobs, 2);
        assert!((timing.relay_secs - 3.0).abs() < 1e-9);
        assert!((timing.backend_secs - 1.75).abs() < 1e-9);
        assert!((timing.overhead_secs - 1.25).abs() < 1e-9);
        // Zero-overhead job (perfect reconciliation) is legitimate.
        timing.record_lifecycle(1.0, 1.0);
        assert_eq!(timing.relay_jobs, 3);
        assert!((timing.overhead_secs - 1.25).abs() < 1e-9);
        // The backend split counters are untouched by lifecycle records.
        assert_eq!(timing.jobs, 0);
    }

    #[test]
    fn lifecycle_rejects_insane_or_impossible_reconciliation() {
        let mut timing = Timing::default();
        timing.record_lifecycle(f64::NAN, 1.0);
        timing.record_lifecycle(0.0, 1.0);
        timing.record_lifecycle(-1.0, 1.0);
        timing.record_lifecycle(f64::INFINITY, 1.0);
        timing.record_lifecycle(1.0, f64::NAN);
        timing.record_lifecycle(1.0, -1.0);
        // Backend time outlasting the whole relay request is impossible:
        // the sample is dropped rather than reporting negative overhead.
        timing.record_lifecycle(0.5, 1.0);
        assert_eq!(timing.relay_jobs, 0);
        // Zero backend time (instant job) with real relay time is fine:
        // the whole request time is overhead.
        timing.record_lifecycle(0.1, 0.0);
        assert_eq!(timing.relay_jobs, 1);
        assert!((timing.overhead_secs - 0.1).abs() < 1e-9);
    }

    #[test]
    fn lifecycle_json_is_null_until_jobs_are_reconciled() {
        let empty = timing_json(&Timing::default());
        assert_eq!(empty["relay_jobs"], 0);
        assert!(empty["work_pct"].is_null(), "no reconciliation => null, never NaN");
        assert!(empty["overhead_pct"].is_null());
        assert!(empty["avg_relay_secs"].is_null());
        assert!(empty["avg_overhead_secs"].is_null());

        let mut timing = Timing::default();
        timing.record_lifecycle(2.0, 1.0);
        let json = timing_json(&timing);
        assert!((json["work_pct"].as_f64().unwrap() - 0.5).abs() < 1e-9);
        assert!((json["overhead_pct"].as_f64().unwrap() - 0.5).abs() < 1e-9);
        assert!((json["avg_relay_secs"].as_f64().unwrap() - 2.0).abs() < 1e-9);
        assert!((json["avg_backend_secs"].as_f64().unwrap() - 1.0).abs() < 1e-9);
        assert!((json["avg_overhead_secs"].as_f64().unwrap() - 1.0).abs() < 1e-9);
    }

    #[test]
    fn record_stats_stashes_backend_time_for_lifecycle_reconciliation() {
        let core = fixture();
        let (tx, _rx) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            "w1".to_string(), "alice".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        let (session, _rx) = Session::new(
            Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({}), JobKind::Chat);
        let lease = Arc::new(Lease::new(session, worker.id.clone()));
        // No Stats frame yet: nothing to reconcile against.
        core.record_lifecycle(&lease);
        assert_eq!(worker.timing_view().relay_jobs, 0);
        // Stats arrives: the backend job time is stashed on the lease.
        core.record_stats(&lease, 10, 0.01, Some(5), None, None);
        // Wait past the stashed backend time so the relay-side clock is
        // strictly larger (the sleep guarantees at least the span elapsed).
        std::thread::sleep(Duration::from_millis(50));
        core.record_lifecycle(&lease);
        let timing = worker.timing_view();
        assert_eq!(timing.relay_jobs, 1);
        assert!((timing.backend_secs - 0.01).abs() < 1e-9);
        assert!(timing.relay_secs >= 0.05, "relay clock ran at least the sleep");
        assert!(timing.overhead_secs > 0.0);
        assert!((timing.overhead_secs - (timing.relay_secs - 0.01)).abs() < 1e-9);
    }
}

#[cfg(test)]
mod contribution_tests {
    use super::*;

    struct Fixture {
        exchange: Arc<ExchangeStore>,
        availability: Arc<AvailabilityStore>,
        // Last, so the stores above flush on drop before its folder goes.
        core: TestCore,
    }

    /// Unit tests drive admit()/capacity() deterministically.
    fn fixture(tag: &str) -> Fixture {
        let core = TestCore::new(&format!("contrib-{tag}"));
        let exchange = core.exchange.clone();
        let availability = core.availability.clone();
        Fixture { core, exchange, availability }
    }

    fn add_worker(f: &Fixture, owner: &str, name: &str, slots: u32) {
        let (tx, _rx) = mpsc::unbounded_channel();
        let w = WorkerState::new(
            name.to_string(), owner.to_string(), slots,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx);
        f.core.attach(w).unwrap();
    }

    fn session(caller: &str) -> Arc<Session> {
        let (session, _rx) = Session::new(
            Some(caller.to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat);
        session
    }

    fn load(avail: usize, credit: usize) -> CallerLoad {
        CallerLoad { active: avail + credit, avail, credit }
    }

    /// Give `owner` an availability score of exactly `tps * 100` that does
    /// not move with the clock. An open segment from `epoch() - 100` scores
    /// whatever time has passed since, so shares built on it change from run
    /// to run. Here the score comes from one closed 100 s segment on whole
    /// seconds, and the owner's tenure starts before the window, so the
    /// tenure scaling is exactly 1.
    fn fixed_score(f: &Fixture, owner: &str, tps: f64) {
        let end = epoch().floor() - 100.0;
        let joined = end - 2.0 * f.availability.window_secs();
        // Zero throughput: sets the tenure anchor, adds nothing to the score.
        f.availability.begin(owner, "tenure", 0.0, joined);
        f.availability.end(owner, "tenure", joined + 1.0);
        f.availability.begin(owner, "w", tps, end - 100.0);
        f.availability.end(owner, "w", end);
    }

    /// A finished request runs record_stats on the worker's socket loop. It
    /// used to rewrite the usage, ledger and abuse files there, one full
    /// file write per store. It now changes memory only and the saver
    /// writes the files later, off the runtime.
    #[test]
    fn record_stats_does_not_write_store_files() {
        let tag = "no-inline-writes";
        let f = fixture(tag);
        let (tx, _rx) = mpsc::unbounded_channel();
        let worker = f.core.attach(WorkerState::new(
            "w1".to_string(), "bob".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        let (session, _rx) = Session::new(
            Some("alice".to_string()), Some("key-1".to_string()), 0, "fast".to_string(), None,
            false, "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat);
        let lease = Arc::new(Lease::new(session, worker.id.clone()));
        f.core.record_stats(&lease, 100, 4.0, Some(500), Some(200), Some(1.0));
        // The request was counted in memory.
        assert_eq!(f.core.usage.snapshot()["key-1"].requests, 1);
        assert!(f.core.ledger.owner("bob").is_some());
        let file = |store: &str| f.core.dir.file(store);
        for store in ["usage", "ledger", "abuse"] {
            assert!(!file(store).exists(), "record_stats wrote the {store} file inline");
        }
        // The saver writes them later.
        f.core.usage.flush().unwrap();
        f.core.ledger.flush().unwrap();
        for store in ["usage", "ledger"] {
            assert!(file(store).exists(), "flush did not write the {store} file");
            let _ = std::fs::remove_file(file(store));
        }
    }

    /// Spec test #1: a sole contributing requester can use ALL compatible spare
    /// capacity, even with a negative exchange balance. Negative balance is
    /// not a debt — it must not restrict spare-capacity use.
    #[test]
    fn admit_solo_requester_gets_all_even_with_negative_balance() {
        let f = fixture("solo");
        add_worker(&f, "bob", "w1", 1);
        add_worker(&f, "bob", "w2", 1);
        // alice has consumed 1000 credit-units and supplied nothing: balance < 0.
        f.exchange.record_exchange("bob", "alice", 1000.0, "e1");
        assert!(f.exchange.balance("alice") < 0.0, "alice is in the red");
        let mut core = f.core.lock();
        core.caller_load.insert("alice".to_string(), load(1, 0));
        let s = session("alice");
        // Sole requester: admitted via the availability share at any load.
        for used in 0..4usize {
            core.caller_load.get_mut("alice").unwrap().active = used;
            core.caller_load.get_mut("alice").unwrap().avail = used;
            let d = f.core.admit("alice", &s, &core);
            assert!(matches!(d, Admit::Avail),
                "solo requester with negative balance must be admitted (used={used})");
        }
    }

    /// Spec test #5: equal availability scores produce equal basic shares.
    #[test]
    fn admit_equal_availability_scores_get_equal_share() {
        let f = fixture("equal");
        for i in 0..4 { add_worker(&f, "bob", &format!("w{i}"), 1); } // capacity 4
        let now = epoch();
        f.availability.begin("alice", "a1", 100.0, now - 100.0);
        f.availability.begin("bob", "b1", 100.0, now - 100.0);
        let mut core = f.core.lock();
        core.caller_load.insert("alice".to_string(), load(1, 0));
        core.caller_load.insert("bob".to_string(), load(1, 0));
        f.core.waiting.store(1, Ordering::Relaxed); // contention
        let sa = session("alice");
        // Equal scores, both active => equal entitlement (2 of 4 each). At
        // their own entitlement neither leaves a surplus: both wait.
        core.caller_load.get_mut("alice").unwrap().avail = 2;
        core.caller_load.get_mut("bob").unwrap().avail = 2;
        assert!(matches!(f.core.admit("alice", &sa, &core), Admit::Wait),
            "at entitlement: no surplus and no legacy entitlement => wait");
        assert!(matches!(f.core.admit("bob", &session("bob"), &core), Admit::Wait));
        // One below entitlement => admitted.
        core.caller_load.get_mut("alice").unwrap().avail = 1;
        assert!(matches!(f.core.admit("alice", &sa, &core), Admit::Avail));
        core.caller_load.get_mut("bob").unwrap().avail = 1;
        assert!(matches!(f.core.admit("bob", &session("bob"), &core), Admit::Avail));
    }

    /// Spec test #6: negative balances do not reduce basic service shares.
    #[test]
    fn admit_negative_balance_does_not_reduce_share() {
        let f = fixture("negative");
        for i in 0..4 { add_worker(&f, "bob", &format!("w{i}"), 1); }
        let now = epoch();
        f.availability.begin("alice", "a1", 100.0, now - 100.0);
        f.availability.begin("bob", "b1", 100.0, now - 100.0);
        // alice is deeply negative (consumed from carol); bob stays at zero.
        f.exchange.record_exchange("carol", "alice", 50_000.0, "debt1");
        assert!(f.exchange.balance("alice") < -49_000.0);
        assert_eq!(f.exchange.balance("bob"), 0.0);
        let mut core = f.core.lock();
        core.caller_load.insert("alice".to_string(), load(1, 0));
        core.caller_load.insert("bob".to_string(), load(1, 0));
        f.core.waiting.store(1, Ordering::Relaxed);
        let sa = session("alice");
        let sb = session("bob");
        // Both have identical caps (2): alice's negative balance did not shrink hers.
        core.caller_load.get_mut("alice").unwrap().avail = 1;
        core.caller_load.get_mut("bob").unwrap().avail = 1;
        assert!(matches!(f.core.admit("alice", &sa, &core), Admit::Avail));
        assert!(matches!(f.core.admit("bob", &sb, &core), Admit::Avail));
        core.caller_load.get_mut("alice").unwrap().avail = 2;
        core.caller_load.get_mut("bob").unwrap().avail = 2;
        assert!(matches!(f.core.admit("alice", &sa, &core), Admit::Wait));
        assert!(matches!(f.core.admit("bob", &sb, &core), Admit::Wait));
    }

    /// Design §5.1 / §7 test #1 (the core Doug rule): a credit holder under
    /// contention is admitted AHEAD of a general requester. Capacity 2,
    /// alice (general, no credits) and carol (credit holder, +5000 earned)
    /// are both active: the credit class claims both slots (carol's demand =
    /// her active lease + this arrival), alice's general share drops to 0 so
    /// she queues, and carol is admitted on the credit path (reservation
    /// held) — Allocation::Credit is reachable again.
    #[test]
    fn admit_credit_holder_admitted_ahead_of_general_under_contention() {
        let f = fixture("priority");
        add_worker(&f, "bob", "w1", 2); // capacity 2
        let now = epoch();
        f.availability.begin("alice", "a1", 100.0, now - 100.0);
        // carol earned 5000 credit-units (supplied work to bob).
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        assert!(f.exchange.balance("carol") > 4999.0);
        let mut core = f.core.lock();
        // alice (general) holds 1 general lease; carol (credit holder) holds
        // 1 credit lease and is requesting another.
        core.caller_load.insert("alice".to_string(), load(1, 0));
        core.caller_load.insert("carol".to_string(), load(0, 1));
        f.core.waiting.store(1, Ordering::Relaxed);
        let d = f.core.admit("carol", &session("carol"), &core);
        assert!(matches!(d, Admit::Credit(_)),
            "credit holder must be admitted (credit path) under contention, got {d:?}");
        // The credit claim (carol's active lease + arrival = 2) leaves the
        // general class zero capacity: alice — admitted on this pool when no
        // credit holder competes — now queues.
        let d = f.core.admit("alice", &session("alice"), &core);
        assert!(matches!(d, Admit::Wait),
            "general requester queues behind the credit-class claim, got {d:?}");
    }

    /// Design §5.1 / §7 test #2: two credit holders splitting the credit
    /// claim do so proportionally to earned balance — 3:1 balances produce a
    /// 3:1 entitlement ratio (entitlements 6 and 2 on capacity 8), and the
    /// admission cap sits exactly at each holder's entitlement.
    #[test]
    fn admit_credit_holders_split_by_balance_three_to_one() {
        let f = fixture("credit-ratio");
        add_worker(&f, "bob", "w1", 8); // capacity 8
        f.exchange.record_exchange("carol", "bob", 3000.0, "c3000");
        f.exchange.record_exchange("dave", "bob", 1000.0, "d1000");
        let mut core = f.core.lock();
        // Both credit holders at their entitlement (6 and 2 of 8).
        core.caller_load.insert("carol".to_string(), load(0, 6));
        core.caller_load.insert("dave".to_string(), load(0, 2));
        f.core.waiting.store(1, Ordering::Relaxed);
        assert!(matches!(f.core.admit("carol", &session("carol"), &core), Admit::Wait),
            "carol caps at 3/4 of the credit claim (6 of 8)");
        assert!(matches!(f.core.admit("dave", &session("dave"), &core), Admit::Wait),
            "dave caps at 1/4 of the credit claim (2 of 8)");
        // One slot below entitlement each => admitted on the credit path.
        core.caller_load.insert("dave".to_string(), load(0, 1));
        assert!(matches!(f.core.admit("dave", &session("dave"), &core), Admit::Credit(_)));
        core.caller_load.insert("dave".to_string(), load(0, 2));
        core.caller_load.insert("carol".to_string(), load(0, 5));
        assert!(matches!(f.core.admit("carol", &session("carol"), &core), Admit::Credit(_)));
    }

    /// Design §5.1 / §7 test #2: equal balances split the credit claim 50/50
    /// (entitlement 4 and 4 on capacity 8).
    #[test]
    fn admit_credit_holders_equal_balances_split_fifty_fifty() {
        let f = fixture("credit-even");
        add_worker(&f, "bob", "w1", 8); // capacity 8
        f.exchange.record_exchange("carol", "bob", 2000.0, "c2000");
        f.exchange.record_exchange("dave", "bob", 2000.0, "d2000");
        let mut core = f.core.lock();
        core.caller_load.insert("carol".to_string(), load(0, 4));
        core.caller_load.insert("dave".to_string(), load(0, 4));
        f.core.waiting.store(1, Ordering::Relaxed);
        assert!(matches!(f.core.admit("carol", &session("carol"), &core), Admit::Wait),
            "carol caps at half the claim (4 of 8)");
        assert!(matches!(f.core.admit("dave", &session("dave"), &core), Admit::Wait),
            "dave caps at half the claim (4 of 8)");
        core.caller_load.insert("carol".to_string(), load(0, 3));
        assert!(matches!(f.core.admit("carol", &session("carol"), &core), Admit::Credit(_)));
    }

    /// Design §5.1: the general class gets total capacity minus the credit
    /// class's claim (the idle capacity left over), split by the existing
    /// availability-entitlement math.
    #[test]
    fn admit_general_class_capacity_is_total_minus_credit_claim() {
        let f = fixture("general-left");
        add_worker(&f, "bob", "w1", 4); // capacity 4
        let now = epoch();
        f.availability.begin("alice", "a1", 100.0, now - 100.0);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        let mut core = f.core.lock();
        // carol holds 1 active credit lease => the credit-class claim is 1
        // when a general requester asks (her existing demand), leaving the
        // general class 4 - 1 = 3 slots.
        core.caller_load.insert("carol".to_string(), load(0, 1));
        core.caller_load.insert("alice".to_string(), load(1, 0));
        f.core.waiting.store(1, Ordering::Relaxed);
        core.caller_load.get_mut("alice").unwrap().avail = 2;
        assert!(matches!(f.core.admit("alice", &session("alice"), &core), Admit::Avail),
            "alice under her 3-slot general share is admitted");
        core.caller_load.get_mut("alice").unwrap().avail = 3;
        assert!(matches!(f.core.admit("alice", &session("alice"), &core), Admit::Wait),
            "alice at the 3-slot general share waits");
    }

    /// Acceptance (correction Dec 19 2026): unused shares redistribute among
    /// active requesters. A and B are active with contribution weights 1/3
    /// and 2/3 (entitlements 3 and 6 of 9); when one is idle the other's
    /// effective cap exceeds their own baseline share.
    #[test]
    fn admit_unused_share_redistributes_to_active_requester() {
        let f = fixture("redistrib");
        for i in 0..9 { add_worker(&f, "bob", &format!("w{i}"), 1); } // capacity 9
        fixed_score(&f, "alice", 100.0); // weight 1/3 => 3
        fixed_score(&f, "bob", 200.0);   // weight 2/3 => 6
        let mut core = f.core.lock();
        core.caller_load.insert("alice".to_string(), load(1, 0));
        core.caller_load.insert("bob".to_string(), load(1, 0));
        f.core.waiting.store(1, Ordering::Relaxed);
        // alice is active but idle (using 0 of her 3); bob requesting beyond
        // his 2/3 baseline share (avail 7 > entitlement 6).
        core.caller_load.get_mut("alice").unwrap().avail = 0;
        core.caller_load.get_mut("bob").unwrap().avail = 7;
        assert!(matches!(f.core.admit("bob", &session("bob"), &core), Admit::Avail),
            "bob absorbs alice's unused 1/3 share (effective cap 9 > 6)");
        // Symmetrically: bob idle, alice requesting beyond her 1/3 share.
        core.caller_load.get_mut("bob").unwrap().avail = 0;
        core.caller_load.get_mut("alice").unwrap().avail = 5;
        assert!(matches!(f.core.admit("alice", &session("alice"), &core), Admit::Avail),
            "alice absorbs bob's unused 2/3 share (effective cap 9 > 3)");
    }

    /// Acceptance (correction Dec 19 2026): a 1:2 contribution ratio yields
    /// roughly 1:2 service when both members are active under contention.
    /// Scores s and 2s on capacity 9 => entitlements 3 and 6.
    #[test]
    fn admit_contribution_ratio_two_to_one_gets_two_to_one_service() {
        let f = fixture("ratio");
        for i in 0..9 { add_worker(&f, "bob", &format!("w{i}"), 1); } // capacity 9
        fixed_score(&f, "alice", 100.0); // score s
        fixed_score(&f, "bob", 200.0);   // score 2s
        let mut core = f.core.lock();
        core.caller_load.insert("alice".to_string(), load(1, 0));
        core.caller_load.insert("bob".to_string(), load(1, 0));
        f.core.waiting.store(1, Ordering::Relaxed);
        // Both at their entitlement: each waits (no surplus).
        core.caller_load.get_mut("alice").unwrap().avail = 3;
        core.caller_load.get_mut("bob").unwrap().avail = 6;
        assert!(matches!(f.core.admit("alice", &session("alice"), &core), Admit::Wait),
            "alice caps at 1/3 of 9 = 3");
        assert!(matches!(f.core.admit("bob", &session("bob"), &core), Admit::Wait),
            "bob caps at 2/3 of 9 = 6");
        // One below entitlement: admitted.
        core.caller_load.get_mut("alice").unwrap().avail = 2;
        assert!(matches!(f.core.admit("alice", &session("alice"), &core), Admit::Avail));
        core.caller_load.get_mut("bob").unwrap().avail = 5;
        assert!(matches!(f.core.admit("bob", &session("bob"), &core), Admit::Avail));
    }

    /// Spec test #10: additional connections do not increase a member's share.
    #[test]
    fn admit_additional_connections_do_not_increase_share() {
        let f = fixture("conns");
        for i in 0..4 { add_worker(&f, "bob", &format!("w{i}"), 1); }
        fixed_score(&f, "alice", 100.0);
        fixed_score(&f, "bob", 100.0);
        let mut core = f.core.lock();
        // alice opens three connections (three active leases); bob is active
        // with one connection, using 1 of his 2-slot entitlement.
        core.caller_load.insert("alice".to_string(), load(3, 0));
        core.caller_load.insert("bob".to_string(), load(1, 0));
        f.core.waiting.store(1, Ordering::Relaxed);
        // bob's unused share is 1, so alice's effective cap is 2 + 1 = 3; her
        // three connections do not raise it beyond that.
        assert!(matches!(f.core.admit("alice", &session("alice"), &core), Admit::Wait),
            "extra connections must not raise entitlement (3 active == effective cap 3)");
        // bob keeps his share.
        assert!(matches!(f.core.admit("bob", &session("bob"), &core), Admit::Avail));
    }

    /// Shares are float fractions of capacity, so a whole-slot share can
    /// come out as 3.0000000000000004. A member already at that share must
    /// still wait. Scores 1:2 on 9 slots at 50 different scales give shares
    /// of 3 and 6 that land on both sides of the whole number in floats;
    /// every scale must give the same verdicts.
    #[test]
    fn admit_general_cap_is_exact_at_a_whole_share_for_any_score_scale() {
        for k in 0..50 {
            let tps = 100.0 + f64::from(k) * 0.731;
            let f = fixture(&format!("scale-avail-{k}"));
            for i in 0..9 { add_worker(&f, "bob", &format!("w{i}"), 1); } // capacity 9
            fixed_score(&f, "alice", tps);
            fixed_score(&f, "bob", 2.0 * tps);
            let mut core = f.core.lock();
            f.core.waiting.store(1, Ordering::Relaxed);
            let verdict = |core: &Core, member: &str| {
                matches!(f.core.admit(member, &session(member), core), Admit::Avail)
            };
            core.caller_load.insert("alice".to_string(), load(3, 0));
            core.caller_load.insert("bob".to_string(), load(6, 0));
            assert!(!verdict(&core, "alice"), "tps {tps}: alice at 3 of 3 must wait");
            assert!(!verdict(&core, "bob"), "tps {tps}: bob at 6 of 6 must wait");
            core.caller_load.insert("alice".to_string(), load(2, 0));
            assert!(verdict(&core, "alice"), "tps {tps}: alice at 2 of 3 is admitted");
            core.caller_load.insert("alice".to_string(), load(3, 0));
            core.caller_load.insert("bob".to_string(), load(5, 0));
            assert!(verdict(&core, "bob"), "tps {tps}: bob at 5 of 6 is admitted");
        }
    }

    /// The credit-class cap has the same float edge: balances 1:2 on a
    /// 9-slot credit claim give entitlements of 3 and 6.
    #[test]
    fn admit_credit_cap_is_exact_at_a_whole_share_for_any_balance_scale() {
        for k in 0..50 {
            let balance = 1000.0 + f64::from(k) * 7.31;
            let f = fixture(&format!("scale-credit-{k}"));
            add_worker(&f, "bob", "w1", 9); // capacity 9
            f.exchange.record_exchange("carol", "bob", balance, &format!("c{k}"));
            f.exchange.record_exchange("dave", "bob", 2.0 * balance, &format!("d{k}"));
            let mut core = f.core.lock();
            f.core.waiting.store(1, Ordering::Relaxed);
            // Demand 3 + 6 + the arrival = 10, so the credit claim is all 9.
            core.caller_load.insert("carol".to_string(), load(0, 3));
            core.caller_load.insert("dave".to_string(), load(0, 6));
            assert!(matches!(f.core.admit("carol", &session("carol"), &core), Admit::Wait),
                "balance {balance}: carol at 3 of 3 must wait");
            assert!(matches!(f.core.admit("dave", &session("dave"), &core), Admit::Wait),
                "balance {balance}: dave at 6 of 6 must wait");
            core.caller_load.insert("carol".to_string(), load(0, 2));
            assert!(matches!(f.core.admit("carol", &session("carol"), &core), Admit::Credit(_)),
                "balance {balance}: carol at 2 of 3 is admitted");
        }
    }

    /// Spec test #15 (decision level): a new requester gets served under
    /// contention — admitted via the availability share at the next request
    /// boundary, with no ahead-of-history catch-up penalty.
    #[test]
    fn admit_new_requester_is_served_under_contention() {
        let f = fixture("newcomer");
        for i in 0..4 { add_worker(&f, "bob", &format!("w{i}"), 1); }
        let now = epoch();
        f.availability.begin("alice", "a1", 100.0, now - 100.0);
        f.availability.begin("bob", "b1", 100.0, now - 100.0);
        let mut core = f.core.lock();
        core.caller_load.insert("alice".to_string(), load(1, 0));
        core.caller_load.insert("bob".to_string(), load(1, 0));
        f.core.waiting.store(1, Ordering::Relaxed);
        // carol is new (not in caller_load, no availability score yet).
        let d = f.core.admit("carol", &session("carol"), &core);
        assert!(matches!(d, Admit::Avail), "newcomer is admitted (basic share floor >= 1)");
    }

    /// Dashboard contract: capacity() reports live workers/slots/tok/s using
    /// measured chat speeds (a benchmark probe alone contributes 0).
    #[test]
    fn capacity_reflects_workers_slots_and_measured_speeds() {
        let f = fixture("capacity");
        add_worker(&f, "alice", "w1", 2);
        add_worker(&f, "bob", "w2", 1);
        add_worker(&f, "carol", "w3", 1);
        {
            let core = f.core.lock();
            for w in core.workers.values() {
                match w.name.as_str() {
                    // Only a benchmark sample: contributes 0 tok/s.
                    "w1" => w.record(JobKind::Benchmark, 40.0),
                    // Chat samples: contributes the mean (25).
                    "w2" => w.record(JobKind::Chat, 25.0),
                    // Timing samples beat raw chat samples: 100 / 2.0 = 50.
                    "w3" => {
                        w.record_timing(0.5, 2.0, Some(10), 100);
                        w.record(JobKind::Chat, 999.0);
                    }
                    _ => {}
                }
            }
        }
        let cap = f.core.capacity();
        assert_eq!(cap.workers_online, 3);
        assert_eq!(cap.workers_available, 3);
        assert_eq!(cap.total_slots, 4);
        assert_eq!(cap.available_slots, 4);
        // 0 (benchmark only) + 25 (chat) + 50 (decode timing) = 75.
        assert!((cap.total_tok_s - 75.0).abs() < 1e-9, "total={}", cap.total_tok_s);
        // Slots math: 0*2 + 25*1 + 50*1 = 75.
        assert!((cap.available_tok_s - 75.0).abs() < 1e-9,
            "available={}", cap.available_tok_s);
        // All slots free => network 100% idle on both throughput and slots.
        assert!((cap.idle_tok_s_pct - 100.0).abs() < 1e-9, "idle tok/s pct={}", cap.idle_tok_s_pct);
        assert!((cap.idle_slots_pct - 100.0).abs() < 1e-9, "idle slots pct={}", cap.idle_slots_pct);

        // With one of w3's slot busy: slot-weighted capacity = 0*2 + 25*1 + 50*1
        // = 75; available = 0*2 + 25*1 + 50*0 = 25 => 33.33%; slots 3/4 = 75%.
        {
            let core = f.core.lock();
            let w = core.workers.values().find(|w| w.name == "w3").unwrap();
            w.job_count.store(1, Ordering::Relaxed);
        }
        let cap = f.core.capacity();
        assert_eq!(cap.available_slots, 3);
        assert!((cap.idle_slots_pct - 75.0).abs() < 1e-9, "idle slots pct={}", cap.idle_slots_pct);
        assert!((cap.idle_tok_s_pct - 25.0 / 75.0 * 100.0).abs() < 1e-6,
            "idle tok/s pct={}", cap.idle_tok_s_pct);
    }

    /// The capacity card showed "169.1 / 47.3 tok/s free" (free above the
    /// total, because the total was per worker and free per slot) and
    /// "18/18 free" with two suspended workers that could take no job.
    #[test]
    fn capacity_free_never_exceeds_total_and_skips_suspended_workers() {
        let f = fixture("capacity-slots");
        add_worker(&f, "alice", "w1", 4);
        add_worker(&f, "bob", "w2", 4);
        {
            let core = f.core.lock();
            for w in core.workers.values() {
                w.record(JobKind::Chat, 20.0);
            }
            let w2 = core.workers.values().find(|w| w.name == "w2").unwrap();
            w2.suspended_until.store(epoch() as u64 + 300, Ordering::Relaxed);
        }
        let cap = f.core.capacity();
        assert_eq!(cap.workers_online, 2, "a suspended worker is still online");
        assert_eq!(cap.workers_available, 1);
        assert_eq!(cap.total_slots, 4, "suspended slots are not capacity");
        assert_eq!(cap.available_slots, 4);
        assert!((cap.total_tok_s - 80.0).abs() < 1e-9, "total={}", cap.total_tok_s);
        assert!(cap.available_tok_s <= cap.total_tok_s + 1e-9,
            "free {} above total {}", cap.available_tok_s, cap.total_tok_s);
    }

    /// A benchmark probe alone never feeds the availability score.
    #[test]
    fn effective_tps_ignores_benchmark_probe() {
        let f = fixture("effective-tps-bench");
        add_worker(&f, "alice", "w1", 1);
        let core = f.core.lock();
        let w = core.workers.values().next().unwrap();
        w.record(JobKind::Benchmark, 40.0);
        assert_eq!(w.effective_tps(None), 0.0);
        w.record(JobKind::Chat, 25.0);
        assert!((w.effective_tps(None) - 25.0).abs() < 1e-9);
    }

    // --- Earned Credits + bump preemption (design Dec 21 2026) ---------------

    /// Design §5.3 / §7 test #6: earned_credits is the single canonical
    /// number = exchange balance + contribution spendable. Either store
    /// positive counts; the two stores add; a negative exchange balance
    /// offsets the contribution side in the sum.
    #[test]
    fn earned_credits_sums_exchange_and_contribution_stores() {
        let f = fixture("earned");
        assert_eq!(f.core.earned_credits("nobody"), 0.0);
        // Exchange only.
        f.exchange.record_exchange("exchange-only", "bob", 250.0, "x1");
        assert!((f.core.earned_credits("exchange-only") - 250.0).abs() < 1e-9);
        // Contribution ledger only (earned credits; reserve share locked).
        f.core.ledger.credit_owner_for_test("ledger-only", 1000.0);
        let contribution = f.core.ledger.owner("ledger-only").unwrap().spendable();
        assert!(contribution > 0.0);
        assert!((f.core.earned_credits("ledger-only") - contribution).abs() < 1e-9);
        // Both stores add.
        f.core.ledger.credit_owner_for_test("both", 400.0);
        f.exchange.record_exchange("both", "bob", 100.0, "b1");
        let contribution = f.core.ledger.owner("both").unwrap().spendable();
        assert!((f.core.earned_credits("both") - (100.0 + contribution)).abs() < 1e-9);
        // A negative exchange balance offsets the ledger in the canonical sum.
        f.exchange.record_exchange("bob", "both", 120.0, "b2");
        assert!((f.core.earned_credits("both") - (contribution - 20.0)).abs() < 1e-9);
    }

    /// §5.3 / §7 test #6 (scheduler side): a member whose only positive store
    /// is contribution spendable is still classified credit class and is
    /// never queued behind a general requester.
    #[test]
    fn admit_classifies_ledger_only_holder_as_credit_class() {
        let f = fixture("ledger-credit");
        add_worker(&f, "bob", "w1", 2);
        f.core.ledger.credit_owner_for_test("carol", 5000.0);
        assert!(f.core.earned_credits("carol") > 0.0);
        let mut core = f.core.lock();
        core.caller_load.insert("alice".to_string(), load(1, 0));
        core.caller_load.insert("carol".to_string(), load(0, 1));
        f.core.waiting.store(1, Ordering::Relaxed);
        let d = f.core.admit("carol", &session("carol"), &core);
        // Folded model: contribution-ledger spendable credits ride through
        // the same credit reservation path (extra credit line on the hold),
        // so a ledger-only holder gets a real Admit::Credit reservation.
        assert!(matches!(d, Admit::Credit(_)), "got {d:?}");
        assert!(matches!(f.core.admit("alice", &session("alice"), &core), Admit::Wait));
    }

    /// Admin contribution overview JSON contract (design §6.1): owner rows
    /// carry ONE earned_credits field (+ breakdown) instead of the separate
    /// exchange_balance / legacy_spendable fields, and keep uptime.
    #[test]
    fn contribution_overview_reports_single_earned_credits_field() {
        let f = fixture("overview");
        let now = epoch();
        f.availability.begin("carol", "w1", 100.0, now - 100.0);
        f.exchange.record_exchange("carol", "bob", 300.0, "ov1");
        f.core.ledger.credit_owner_for_test("carol", 500.0);
        let contribution = f.core.ledger.owner("carol").unwrap().spendable();
        let overview = f.core.contribution_overview();
        let owners = overview["owners"].as_array().expect("owners array");
        let row = owners.iter().find(|o| o["owner"] == "carol").expect("carol row");
        assert!(row.get("exchange_balance").is_none(), "exchange_balance removed");
        assert!(row.get("legacy_spendable").is_none(), "legacy_spendable removed");
        let earned = row["earned_credits"].as_f64().expect("earned_credits numeric");
        assert!((earned - (300.0 + contribution)).abs() < 1e-6, "earned={earned}");
        assert!((row["earned_breakdown"]["exchange"].as_f64().unwrap() - 300.0).abs() < 1e-9);
        assert!((row["earned_breakdown"]["contribution"].as_f64().unwrap() - contribution).abs() < 1e-9);
        assert!(row["uptime_pct"].is_number(), "Dec 20 uptime fields stay");
        // The dashboard's abuse tags read these keys (tests/abuse_tags.rs).
        let summary = &overview["abuse"]["summary"];
        for key in ["duplicate_count", "self_service_count", "open_flags"] {
            assert!(summary[key].is_u64(), "contribution.abuse.summary.{key}: {summary}");
        }
        assert!(overview["abuse"]["flags"].is_array(), "contribution.abuse.flags");
    }

    /// Attach a worker and hand back its command receiver so preemption tests
    /// can observe Cancel frames.
    fn add_worker_with_rx(f: &Fixture, owner: &str, name: &str, slots: u32)
        -> (Arc<WorkerState>, mpsc::UnboundedReceiver<ServerFrame>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let w = WorkerState::new(
            name.to_string(), owner.to_string(), slots,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx);
        let w = f.core.attach(w).unwrap();
        (w, rx)
    }

    /// Session with its downstream receiver kept, for asserting the error a
    /// preempted caller receives.
    fn session_with_rx(caller: &str) -> (Arc<Session>, mpsc::Receiver<Downstream>) {
        Session::new(
            Some(caller.to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat)
    }

    /// Put one in-flight lease on `worker` directly (test setup helper).
    fn lease_on(core: &Arc<RelayCore>, worker: &Arc<WorkerState>, session: Arc<Session>,
                allocation: Allocation) -> Arc<Lease> {
        let mut c = core.lock();
        core.lease_locked(session, worker, allocation, None, &mut c, None)
    }

    /// The vision probe and benchmark the hub sends a newly connected worker
    /// are not user requests. They must not set "Last request" or start the
    /// cache cooldown, or a worker that never served anyone looks warm.
    #[test]
    fn probe_and_benchmark_leases_do_not_set_last_request() {
        let f = fixture("last-request-kind");
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "w1", 2);
        let kind_session = |kind: JobKind| Session::new(
            None, None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"max_tokens": 8}), kind).0;
        for kind in [JobKind::Probe, JobKind::Benchmark] {
            let lease = lease_on(&f.core, &worker, kind_session(kind), Allocation::None);
            f.core.drop_lease(&lease, &mut f.core.lock());
        }
        assert_eq!(worker.last_request.load(Ordering::Relaxed), 0, "synthetic job set last_request");
        assert_eq!(worker.cooldown_remaining(10), 0);
        assert_eq!(worker.cooldown_free(10), 2, "synthetic job held a cooldown slot");
        assert!(f.core.status()["workers"][0]["last_request"].is_null());

        let lease = lease_on(&f.core, &worker, kind_session(JobKind::Chat), Allocation::None);
        f.core.drop_lease(&lease, &mut f.core.lock());
        assert!(worker.last_request.load(Ordering::Relaxed) > 0, "a chat sets last_request");
        assert!(worker.cooldown_remaining(10) > 590, "a chat starts the 10 minute cooldown");
        assert_eq!(worker.cooldown_free(10), 1);
    }

    /// §5.2 guard 1: never preempt a credit-class job — neither a lease
    /// admitted on the Credit allocation nor a credit holder's job admitted
    /// on the avail path while capacity was idle.
    #[test]
    fn bump_never_preempts_credit_class_jobs() {
        let f = fixture("bump-guard1");
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "w1", 2);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        f.exchange.record_exchange("erin", "bob", 5000.0, "earn-erin");
        let (s1, _r1) = session_with_rx("carol");
        let (s2, _r2) = session_with_rx("carol");
        lease_on(&f.core, &worker, s1, Allocation::Credit);
        // Same credit holder, but admitted on the avail path while idle.
        lease_on(&f.core, &worker, s2, Allocation::Avail);
        let rest = vec![worker.clone()];
        let core = f.core.lock();
        assert!(f.core.bump_candidate("erin", &rest, &core).is_none(),
            "credit-class jobs (Credit allocation or credit-holder caller) are never bumped");
    }

    /// §5.2 guard 2: never preempt a machine owner's own work.
    #[test]
    fn bump_never_preempts_workers_owner_work() {
        let f = fixture("bump-guard2");
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "w1", 1);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        let (s_owner, _r) = session_with_rx("bob");
        lease_on(&f.core, &worker, s_owner, Allocation::Avail);
        let rest = vec![worker.clone()];
        let core = f.core.lock();
        assert!(f.core.bump_candidate("carol", &rest, &core).is_none(),
            "the machine owner's own work is never bumped");
    }

    /// §5.2 guard 3: a job preempted once is never preempted again — the
    /// flag lives on the session so it survives a reissued lease.
    #[test]
    fn bump_never_repreempts_a_previously_preempted_job() {
        let f = fixture("bump-guard3");
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "w1", 1);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        let (s_alice, _r) = session_with_rx("alice");
        let lease = lease_on(&f.core, &worker, s_alice, Allocation::Avail);
        lease.session.preempted.store(true, Ordering::Relaxed);
        let rest = vec![worker.clone()];
        let core = f.core.lock();
        assert!(f.core.bump_candidate("carol", &rest, &core).is_none(),
            "a job already preempted once is never preempted again");
    }

    /// §5.2 guard 4: per-worker preemption cooldown (default 30 s). The
    /// candidate selection stamps the worker; inside the window the worker
    /// is skipped, and once the window has expired it is eligible again.
    #[test]
    fn bump_respects_per_worker_cooldown() {
        let f = fixture("bump-guard4");
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "w1", 1);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        let (s_alice, _r) = session_with_rx("alice");
        lease_on(&f.core, &worker, s_alice, Allocation::Avail);
        let rest = vec![worker.clone()];
        {
            let core = f.core.lock();
            assert!(f.core.bump_candidate("carol", &rest, &core).is_some(),
                "no recent preemption => bump allowed");
        }
        assert!(worker.last_preempt_ms.load(Ordering::Relaxed) > 0,
            "selection stamps the per-worker cooldown");
        {
            let core = f.core.lock();
            assert!(f.core.bump_candidate("carol", &rest, &core).is_none(),
                "within the 30s cooldown => no second bump off this worker");
        }
        // Simulate the cooldown window expiring.
        worker.last_preempt_ms.store(0, Ordering::Relaxed);
        {
            let core = f.core.lock();
            assert!(f.core.bump_candidate("carol", &rest, &core).is_some(),
                "cooldown expired => bump allowed again");
        }
    }

    /// §5.2 victim selection: the MOST RECENTLY STARTED in-flight general
    /// job is chosen (LIFO), regardless of which candidate worker it runs on.
    #[test]
    fn bump_candidate_picks_most_recently_started_general_job() {
        let f = fixture("bump-lifo");
        let (w1, _r1) = add_worker_with_rx(&f, "bob", "w1", 1);
        let (w2, _r2) = add_worker_with_rx(&f, "bob", "w2", 1);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        let (s_a, _ra) = session_with_rx("alice");
        let (s_d, _rd) = session_with_rx("dave");
        let first = lease_on(&f.core, &w1, s_a, Allocation::Avail);
        std::thread::sleep(Duration::from_millis(5));
        let second = lease_on(&f.core, &w2, s_d, Allocation::Avail);
        let rest = vec![w1.clone(), w2.clone()];
        let core = f.core.lock();
        let victim = f.core.bump_candidate("carol", &rest, &core).expect("candidate");
        assert_eq!(victim.id, second.id, "most recently started general job is bumped");
        assert_ne!(victim.id, first.id);
    }

    /// §7 test #4 / §5.2 end-to-end through reserve(): all slots busy with
    /// general work => a credit holder's arrival bumps exactly ONE job — the
    /// most recently started — the bumped caller receives 503 "preempted",
    /// and the freed slot is granted as a credit lease (Allocation::Credit,
    /// reservation held). Also proves guard 4 at the scheduler level: a
    /// second credit holder arriving inside the cooldown does NOT bump again.
    #[tokio::test]
    async fn credit_holder_bumps_most_recent_general_job_and_gets_credit_lease() {
        let f = fixture("bump-e2e");
        let (worker, mut cmd_rx) = add_worker_with_rx(&f, "bob", "w1", 2);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        f.exchange.record_exchange("erin", "bob", 5000.0, "earn-erin");
        // Two general requests fill both slots (not contended => Avail).
        let (s_alice, mut rx_alice) = session_with_rx("alice");
        let lease_alice = f.core.reserve(s_alice, true, Duration::from_millis(50), None)
            .await.expect("alice admitted");
        assert_eq!(lease_alice.allocation, Allocation::Avail);
        tokio::time::sleep(Duration::from_millis(5)).await;
        let (s_dave, mut rx_dave) = session_with_rx("dave");
        let session_dave = s_dave.clone();
        let lease_dave = f.core.reserve(s_dave, true, Duration::from_millis(50), None)
            .await.expect("dave admitted");
        assert_eq!(lease_dave.allocation, Allocation::Avail);
        assert_eq!(worker.job_count.load(Ordering::Relaxed), 2);
        // Credit holder arrives: no free slot anywhere => bump the most
        // recently started general job (dave's).
        let (s_carol, mut rx_carol) = session_with_rx("carol");
        let core = f.core.clone();
        let task = tokio::spawn(async move {
            core.reserve(s_carol, true, Duration::from_secs(2), None).await
        });
        let frame = tokio::time::timeout(Duration::from_secs(1), cmd_rx.recv()).await
            .expect("cancel frame within 1s").expect("frame");
        let ServerFrame::Cancel { id } = frame else { panic!("expected Cancel, got {frame:?}") };
        assert_eq!(id, lease_dave.id, "the most recently started general job is bumped");
        f.core.route(&worker.id, WorkerFrame::Cancelled { id }).await;
        let lease_carol = tokio::time::timeout(Duration::from_secs(2), task).await
            .expect("reserve completes").expect("join").expect("carol admitted");
        assert_eq!(lease_carol.allocation, Allocation::Credit,
            "the freed slot is granted as a credit lease");
        assert_eq!(lease_carol.worker, worker.id);
        // Bumped caller gets the retryable 503 "preempted" error; alice is untouched.
        match rx_dave.try_recv().expect("bumped caller receives an error frame") {
            Downstream::Failed(err) => {
                assert_eq!(err.status, 503);
                assert_eq!(err.code, "preempted");
            }
            other => panic!("expected Failed(503 preempted), got {other:?}"),
        }
        assert!(session_dave.preempted.load(Ordering::Relaxed),
            "victim's session is flagged preempted-once");
        assert!(rx_alice.try_recv().is_err(), "the older general job is not disturbed");
        assert!(rx_carol.try_recv().is_err(), "the credit lease was granted cleanly");
        {
            let core_guard = f.core.lock();
            assert!(core_guard.jobs.contains_key(&lease_alice.id), "alice still running");
            assert!(!core_guard.jobs.contains_key(&lease_dave.id), "dave was bumped");
            assert!(core_guard.jobs.contains_key(&lease_carol.id), "carol granted");
            assert_eq!(core_guard.counters.preempts, 1, "exactly one preemption");
        }
        assert_eq!(worker.job_count.load(Ordering::Relaxed), 2);
        // Guard 4 at the scheduler level: a second credit holder arriving
        // while the pool is full (alice general + carol credit) inside the
        // worker cooldown must NOT bump alice — it queues instead.
        let (s_erin, _rx_erin) = session_with_rx("erin");
        let outcome = f.core.reserve(s_erin, true, Duration::from_millis(80), None).await;
        assert!(matches!(outcome, Err(ref e) if e.status == 503 && e.code == "workers_busy"),
            "second credit holder within cooldown queues");
        assert!(cmd_rx.try_recv().is_err(), "no second Cancel frame inside the cooldown");
        assert!(f.core.lock().jobs.contains_key(&lease_alice.id), "alice survived the cooldown");
    }

    /// §5.2 guard 1 end-to-end through reserve(): a credit holder arriving to
    /// a pool full of another credit holder's work never bumps it — the
    /// request queues (times out) and no Cancel frame is sent.
    #[tokio::test]
    async fn reserve_does_not_bump_credit_class_job() {
        let f = fixture("bump-res-credit");
        let (worker, mut cmd_rx) = add_worker_with_rx(&f, "bob", "w1", 1);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        f.exchange.record_exchange("erin", "bob", 5000.0, "earn-erin");
        let (s_carol, _rx_carol) = session_with_rx("carol");
        let lease_carol = f.core.reserve(s_carol, true, Duration::from_millis(50), None)
            .await.expect("carol admitted");
        assert_eq!(worker.job_count.load(Ordering::Relaxed), 1);
        let (s_erin, _rx_erin) = session_with_rx("erin");
        let outcome = f.core.reserve(s_erin, true, Duration::from_millis(80), None).await;
        assert!(matches!(outcome, Err(ref e) if e.status == 503 && e.code == "workers_busy"));
        assert!(cmd_rx.try_recv().is_err(), "no Cancel sent for a credit-class job");
        assert!(f.core.lock().jobs.contains_key(&lease_carol.id), "carol still running");
    }

    /// §5.2 guard 2 end-to-end through reserve(): the machine owner's own
    /// work on their own node is never bumped; the credit holder queues.
    #[tokio::test]
    async fn reserve_does_not_bump_machine_owners_own_work() {
        let f = fixture("bump-res-owner");
        let (_worker, mut cmd_rx) = add_worker_with_rx(&f, "bob", "w1", 1);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        // bob's own request is served on bob's own node (own-priority path,
        // Allocation::None).
        let (s_bob, _rx_bob) = session_with_rx("bob");
        let lease_bob = f.core.reserve(s_bob, true, Duration::from_millis(50), None)
            .await.expect("bob admitted on own node");
        assert_eq!(lease_bob.allocation, Allocation::None);
        // carol (credit holder) would otherwise queue: bob's own job is not
        // a bump victim, so she waits and no Cancel is sent.
        let (s_carol, _rx_carol) = session_with_rx("carol");
        let outcome = f.core.reserve(s_carol, true, Duration::from_millis(80), None).await;
        assert!(matches!(outcome, Err(ref e) if e.status == 503 && e.code == "workers_busy"));
        assert!(cmd_rx.try_recv().is_err(), "no Cancel sent for the owner's own work");
        assert!(f.core.lock().jobs.contains_key(&lease_bob.id), "bob's job untouched");
    }

    /// §5.2 guard 5: at most one preemption per arriving request — a request
    /// that has already been preempted once (the same session reissued after
    /// an owner recall) queues instead of bumping another job.
    #[tokio::test]
    async fn already_preempted_request_does_not_bump_again() {
        let f = fixture("bump-guard5");
        let (worker, mut cmd_rx) = add_worker_with_rx(&f, "bob", "w1", 1);
        f.exchange.record_exchange("carol", "bob", 5000.0, "earn-carol");
        let (s_alice, _ra) = session_with_rx("alice");
        let _lease_alice = f.core.reserve(s_alice, true, Duration::from_millis(50), None)
            .await.expect("alice admitted");
        let (s_carol, _rc) = session_with_rx("carol");
        // This arriving request was already preempted once: it must queue.
        s_carol.preempted.store(true, Ordering::Relaxed);
        let outcome = f.core.reserve(s_carol, true, Duration::from_millis(80), None).await;
        assert!(matches!(outcome, Err(ref e) if e.status == 503 && e.code == "workers_busy"));
        assert!(cmd_rx.try_recv().is_err(), "no Cancel frame was sent");
        assert_eq!(worker.job_count.load(Ordering::Relaxed), 1, "alice still running");
    }

    /// Feature 1: after the owner's own request uses their worker, a
    /// different caller (and an anonymous guest) cannot have it while the
    /// affinity window is live, even though the slot is idle; the owner
    /// himself stays eligible.
    #[tokio::test]
    async fn owner_affinity_reserves_own_worker_for_owner() {
        let f = fixture("affinity-own");
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "aff-own-w1", 1);
        // bob's own request leases the worker => the affinity window opens.
        let (s_bob, _rb) = session_with_rx("bob");
        let lease = f.core.reserve(s_bob, false, Duration::from_millis(100), None).await
            .expect("owner leases own worker");
        assert!(worker.owner_last_used_ms.load(Ordering::Relaxed) > 0,
            "the owner's dispatch stamps owner_last_used_ms");
        // Free the slot again, but keep the window live.
        {
            let mut c = f.core.lock();
            f.core.drop_lease(&lease, &mut c);
        }
        // dave (a different caller) is excluded while the worker is idle.
        let (s_dave, _rd) = session_with_rx("dave");
        let outcome = f.core.reserve(s_dave, false, Duration::from_millis(100), None).await;
        assert!(matches!(outcome, Err(ref e) if e.status == 503 && e.code == "workers_busy"),
            "a guest caller is excluded from the owner's freshly-used worker");
        // An anonymous guest (caller = None) is excluded too.
        let (s_anon, _ra) = Session::new(
            None, None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat);
        let outcome = f.core.reserve(s_anon, false, Duration::from_millis(50), None).await;
        assert!(matches!(outcome, Err(ref e) if e.code == "workers_busy"),
            "an anonymous guest is excluded from the owner's freshly-used worker");
        // The owner himself remains eligible on his own machine.
        let (s_bob2, _rb2) = session_with_rx("bob");
        f.core.reserve(s_bob2, false, Duration::from_millis(100), None).await
            .expect("the owner is always eligible on his own worker");
    }

    /// Feature 1: the affinity window expires: once the window (1s here)
    /// has elapsed, the guest is admitted again.
    #[tokio::test]
    async fn owner_affinity_expires() {
        let f = fixture("affinity-exp");
        f.core.set_owner_affinity_ms(1000);
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "aff-exp-w1", 1);
        let (s_bob, _rb) = session_with_rx("bob");
        let lease = f.core.reserve(s_bob, false, Duration::from_millis(100), None).await
            .expect("owner leases own worker");
        {
            let mut c = f.core.lock();
            f.core.drop_lease(&lease, &mut c);
        }
        // Inside the 1s window: the guest queues out.
        let (s_dave, _rd) = session_with_rx("dave");
        assert!(matches!(
            f.core.reserve(s_dave, false, Duration::from_millis(50), None).await,
            Err(ref e) if e.code == "workers_busy"),
            "guest excluded inside the affinity window");
        // Past the window: the guest is served on the (now idle) worker.
        tokio::time::sleep(Duration::from_millis(1200)).await;
        let (s_dave2, _rd2) = session_with_rx("dave");
        let lease = f.core.reserve(s_dave2, false, Duration::from_secs(2), None).await
            .expect("the affinity window expired => guest admitted");
        assert_eq!(lease.worker, worker.id);
    }

    /// A short window set on one core does not change another core's
    /// window, so tests running side by side do not see each other's
    /// settings (they used to share RELAY_OWNER_AFFINITY_SECS).
    #[tokio::test]
    async fn owner_affinity_window_belongs_to_one_core() {
        let short = fixture("affinity-short");
        short.core.set_owner_affinity_ms(0);
        let f = fixture("affinity-default");
        let (_worker, _rx) = add_worker_with_rx(&f, "bob", "aff-default-w1", 1);
        let (s_bob, _rb) = session_with_rx("bob");
        let lease = f.core.reserve(s_bob, false, Duration::from_millis(100), None).await
            .expect("owner leases own worker");
        {
            let mut c = f.core.lock();
            f.core.drop_lease(&lease, &mut c);
        }
        let (s_dave, _rd) = session_with_rx("dave");
        assert!(matches!(
            f.core.reserve(s_dave, false, Duration::from_millis(50), None).await,
            Err(ref e) if e.code == "workers_busy"),
            "the other core keeps its default window");
    }

    /// Feature 2: an owner-recall preemption holds the victim worker's
    /// freed slot for the preempting session. Phase A checks the hold's
    /// eligibility rule directly (only the holding session may lease);
    /// phase B drives a real preemption through reserve(): the hold is
    /// stamped on the victim worker, a concurrent different-session
    /// reserve cannot steal the slot when it frees, and the preemptor
    /// consumes the hold with its lease.
    #[tokio::test]
    async fn preempt_hold_gives_freed_slot_to_the_preemptor() {
        // --- Phase A: a live hold admits only the holding session. ---
        let f = fixture("preempt-hold-a");
        let (w2, _rx2) = add_worker_with_rx(&f, "bob", "hold-w2", 1);
        let (s_carol, _rc) = session_with_rx("carol");
        {
            // Hold mutation happens under the core lock (its access rule).
            let _guard = f.core.lock();
            *w2.hold.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((s_carol.id.clone(), (epoch() * 1000.0) as u64 + 10_000));
        }
        let (s_dave, _rd) = session_with_rx("dave");
        assert!(matches!(
            f.core.reserve(s_dave, false, Duration::from_millis(100), None).await,
            Err(ref e) if e.code == "workers_busy"),
            "a different session cannot lease a held worker");
        let held_lease = f.core.reserve(s_carol, false, Duration::from_millis(100), None).await
            .expect("the holding session leases the held worker");
        assert_eq!(held_lease.worker, w2.id);
        assert!(w2.hold.lock().unwrap_or_else(|e| e.into_inner()).is_none(),
            "the hold is consumed by the holding session's lease");
        {
            let mut c = f.core.lock();
            f.core.drop_lease(&held_lease, &mut c);
        }

        // --- Phase B: a real owner-recall preemption sets the hold. ---
        // A separate core: phase A's worker (also bob's, and free again)
        // would otherwise serve bob's request outright.
        let f = fixture("preempt-hold-b");
        let (worker, mut cmd_rx) = add_worker_with_rx(&f, "bob", "hold-w1", 1);
        // alice's borrowed job occupies bob's single slot.
        let (s_alice, _ra) = session_with_rx("alice");
        let victim = lease_on(&f.core, &worker, s_alice, Allocation::Avail);
        // bob (the machine owner) arrives and preempts it.
        let (s_bob, _rb) = session_with_rx("bob");
        let bob_session_id = s_bob.id.clone();
        let core = f.core.clone();
        let task = tokio::spawn(async move {
            core.reserve(s_bob, true, Duration::from_secs(3), None).await
        });
        let frame = tokio::time::timeout(Duration::from_secs(1), cmd_rx.recv()).await
            .expect("cancel within 1s").expect("frame");
        let ServerFrame::Cancel { id } = frame else { panic!("expected Cancel, got {frame:?}") };
        assert_eq!(id, victim.id, "the borrowed job is the preemption victim");
        // The freed slot is held for bob's session and is live.
        {
            let hold = worker.hold.lock().unwrap_or_else(|e| e.into_inner());
            let (sid, until) = hold.as_ref().expect("hold set on the victim worker");
            assert_eq!(sid, &bob_session_id, "the hold names the preempting session");
            assert!(*until > (epoch() * 1000.0) as u64, "the hold window is live");
        }
        // A concurrent different-session reserve cannot take that worker
        // while the hold is live.
        let (s_carol2, _rc2) = session_with_rx("carol");
        let carol_core = f.core.clone();
        let carol = tokio::spawn(async move {
            carol_core.reserve(s_carol2, false, Duration::from_millis(400), None).await
        });
        // Release the victim: the slot frees and wakes every waiter.
        f.core.route(&worker.id, WorkerFrame::Cancelled { id }).await;
        let lease = tokio::time::timeout(Duration::from_secs(2), task).await
            .expect("preemptor gets the slot").expect("join")
            .expect("the freed slot goes to the preemptor");
        assert_eq!(lease.worker, worker.id);
        assert_eq!(lease.allocation, Allocation::None);
        assert!(worker.hold.lock().unwrap_or_else(|e| e.into_inner()).is_none(),
            "the preemptor's lease consumed the hold");
        // carol (a different session) could not steal the held slot.
        let outcome = tokio::time::timeout(Duration::from_secs(2), carol).await
            .expect("carol completes").expect("join");
        assert!(matches!(outcome, Err(ref e) if e.code == "workers_busy"),
            "a different session cannot take the held slot");
    }

    /// Owner recall with the rest of the network full: the owner gets the
    /// freed slot as soon as the victim's cancel is acknowledged. The
    /// victim's reissue runs on its own and does not hold the owner back
    /// for REISSUE_WAIT (8s), which outlasted the 5s slot-hold and let a
    /// queued waiter take the owner's slot.
    #[tokio::test]
    async fn owner_recall_does_not_wait_for_the_victims_reissue() {
        let f = fixture("preempt-no-reissue-wait");
        let (bob_w, mut bob_cmd) = add_worker_with_rx(&f, "bob", "recall-bob", 1);
        let (other_w, mut other_cmd) = add_worker_with_rx(&f, "carol", "recall-other", 1);
        // alice's borrowed job holds bob's only slot; dave fills the rest.
        let (s_alice, mut alice_rx) = session_with_rx("alice");
        let victim = lease_on(&f.core, &bob_w, s_alice, Allocation::Avail);
        let (s_dave, _rd) = session_with_rx("dave");
        let dave = lease_on(&f.core, &other_w, s_dave, Allocation::Avail);
        let acker = {
            let core = f.core.clone();
            let bob_id = bob_w.id.clone();
            tokio::spawn(async move {
                while let Some(frame) = bob_cmd.recv().await {
                    if let ServerFrame::Cancel { id } = frame {
                        core.route(&bob_id, WorkerFrame::Cancelled { id }).await;
                    }
                }
            })
        };
        let (s_bob, _rb) = session_with_rx("bob");
        let started = Instant::now();
        let lease = tokio::time::timeout(Duration::from_secs(20),
            f.core.reserve(s_bob, true, Duration::from_secs(20), None)).await
            .expect("reserve returns")
            .expect("the owner gets the freed slot");
        let elapsed = started.elapsed();
        assert_eq!(lease.worker, bob_w.id);
        assert!(victim.preempted.load(Ordering::Relaxed), "alice's job was recalled");
        assert!(elapsed < Duration::from_secs(2),
            "the owner waited {elapsed:?} for the victim's reissue");
        // The victim's reissue still runs: once a slot frees elsewhere,
        // alice is moved onto it.
        {
            let mut c = f.core.lock();
            f.core.drop_lease(&dave, &mut c);
        }
        f.core.changed.notify_waiters();
        let moved = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match alice_rx.recv().await {
                    Some(Downstream::Moved(next)) => return next,
                    Some(_) => continue,
                    None => panic!("alice's channel closed without a replacement"),
                }
            }
        }).await.expect("alice is reissued");
        assert_eq!(moved.worker, other_w.id, "alice moves to the freed worker");
        assert!(std::iter::from_fn(|| other_cmd.try_recv().ok())
            .any(|frame| matches!(frame, ServerFrame::Job { ref id, .. } if *id == moved.id)),
            "the replacement worker is sent alice's job");
        acker.abort();
    }

    /// Feature 3: the preempt loop is bounded by the request's wait
    /// deadline. The slot-hold is disabled (set_preempt_hold_ms(0)) so
    /// freed slots really are stolen by parked guests — the pre-fix
    /// steady state — and new victims keep arriving; without the deadline
    /// gate the preemptor would loop until every guest was burned. With
    /// the gate it stops preempting once its wait budget (100ms) is spent,
    /// falls into Choice::Wait, and returns the 503 workers_busy.
    #[tokio::test]
    async fn preempt_loop_is_bounded_by_the_wait_deadline() {
        let f = fixture("preempt-deadline");
        f.core.set_preempt_hold_ms(0);
        let (worker, mut cmd_rx) = add_worker_with_rx(&f, "bob", "pd-bob", 8);
        // Eight borrowed jobs fill the worker's slots.
        for _ in 0..8 {
            let (s, _r) = session_with_rx("alice");
            let _ = lease_on(&f.core, &worker, s, Allocation::Avail);
        }
        // The Cancel answerer: replies Cancelled 5ms after each Cancel, so
        // each preempt cycle costs >= 5ms.
        let answerer_core = f.core.clone();
        let answerer_worker = worker.id.clone();
        let answerer = tokio::spawn(async move {
            while let Some(frame) = cmd_rx.recv().await {
                if let ServerFrame::Cancel { id } = frame {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    let _ = answerer_core
                        .route(&answerer_worker, WorkerFrame::Cancelled { id }).await;
                }
            }
        });
        // Parked anonymous guests: each steals a freed slot exactly once
        // (its lease then becomes the next preemption victim).
        let mut guests = Vec::new();
        for _ in 0..60 {
            let (s, _r) = Session::new(
                None, None, 0, "fast".to_string(), None, false,
                "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat);
            let core = f.core.clone();
            guests.push(tokio::spawn(async move {
                core.reserve(s, false, Duration::from_secs(10), None).await
            }));
        }
        // bob (the owner) arrives with a 100ms wait budget.
        let (s_bob, _rb) = session_with_rx("bob");
        let started = Instant::now();
        let outcome = tokio::time::timeout(Duration::from_secs(8),
            f.core.reserve(s_bob, true, Duration::from_millis(100), None)).await
            .expect("reserve is bounded by the wait deadline");
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_secs(8),
            "the preempt loop is bounded, took {elapsed:?}");
        assert!(matches!(outcome, Err(ref e) if e.status == 503 && e.code == "workers_busy"),
            "after the wait budget is spent the request stops preempting and 503s");
        // The preemption counter stops growing once the deadline passed.
        let preempts = f.core.lock().counters.preempts;
        assert!(preempts >= 1, "at least one preempt happened before the deadline");
        assert!(preempts < 60, "the deadline stopped the loop before the pool was burned");
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(f.core.lock().counters.preempts, preempts,
            "counters.preempts stops growing after the deadline");
        answerer.abort();
        for guest in guests {
            guest.abort();
        }
    }

    /// An anonymous guest session: no caller, so no admission cap applies.
    fn guest_session() -> (Arc<Session>, mpsc::Receiver<Downstream>) {
        Session::new(
            None, None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat)
    }

    /// Reserve for a guest with a 3s wait and assert it lands on `worker`
    /// well before the deadline. Nothing else happens meanwhile, so only a
    /// wake-up at the skipped worker's expiry can let it in.
    async fn assert_guest_gets_worker_before_deadline(f: &Fixture, worker: &Arc<WorkerState>) {
        let (s, _r) = guest_session();
        let started = Instant::now();
        let lease = f.core.reserve(s, false, Duration::from_secs(3), None).await
            .expect("the waiter is served once the skipped worker is eligible again");
        assert_eq!(lease.worker, worker.id);
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_secs(2),
            "the waiter rescanned at the expiry, not the deadline: {elapsed:?}");
    }

    /// A waiter skipped because another session holds the worker is
    /// served when the hold runs out, for example when the preemptor went
    /// elsewhere and never came back for the slot.
    #[tokio::test]
    async fn waiter_rescans_when_a_preempt_hold_expires() {
        let f = fixture("wake-hold");
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "wake-hold-w1", 1);
        let (holder, _rh) = session_with_rx("bob");
        {
            let _guard = f.core.lock();
            *worker.hold.lock().unwrap_or_else(|e| e.into_inner()) =
                Some((holder.id.clone(), (epoch() * 1000.0) as u64 + 500));
        }
        assert_guest_gets_worker_before_deadline(&f, &worker).await;
    }

    /// A guest waiting behind an owner-affinity window is served when the
    /// window closes.
    #[tokio::test]
    async fn waiter_rescans_when_owner_affinity_expires() {
        let f = fixture("wake-affinity");
        let (worker, _rx) = add_worker_with_rx(&f, "bob", "wake-aff-w1", 1);
        let now_ms = (epoch() * 1000.0) as u64;
        let window_ms = f.core.owner_affinity_ms.load(Ordering::Relaxed);
        worker.owner_last_used_ms.store(now_ms + 500 - window_ms, Ordering::Relaxed);
        assert_guest_gets_worker_before_deadline(&f, &worker).await;
    }

    /// A waiter queued behind a busy worker is served by a second worker
    /// whose suspension ends while it waits.
    #[tokio::test]
    async fn waiter_rescans_when_a_suspension_expires() {
        let f = fixture("wake-suspend");
        let (busy, _rb) = add_worker_with_rx(&f, "bob", "wake-sus-busy", 1);
        let (suspended, _rs) = add_worker_with_rx(&f, "bob", "wake-sus-back", 1);
        let (s_busy, _r) = guest_session();
        let _running = lease_on(&f.core, &busy, s_busy, Allocation::Avail);
        suspended.suspended_until.store(epoch() as u64 + 1, Ordering::Relaxed);
        assert_guest_gets_worker_before_deadline(&f, &suspended).await;
    }
}

#[cfg(test)]
mod normalization_tests {
    use super::*;

    /// RelayCore with fresh temp stores, for driving record_stats/status.
    fn fixture(tag: &str) -> TestCore {
        TestCore::new(&format!("norm-{tag}"))
    }

    /// Attach a worker serving `model` and return it.
    fn attach_worker(core: &Arc<RelayCore>, owner: &str, name: &str, model: &str) -> Arc<WorkerState> {
        let (tx, _rx) = mpsc::unbounded_channel();
        core.attach(WorkerState::new(
            name.to_string(), owner.to_string(), 1,
            vec![model.to_string()], HashMap::new(), HashMap::new(), tx)).unwrap()
    }

    /// A chat session requesting `model`.
    fn session_for(model: &str) -> Arc<Session> {
        let (session, _rx) = Session::new(
            Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            model.to_string(), serde_json::json!({}), JobKind::Chat);
        session
    }

    /// Seed `count` jobs of a model at `speed` tok/s into the ledger's
    /// per-model stats (raw tokens/seconds).
    fn seed_model(ledger: &LedgerStore, model: &str, count: u64, tokens: u64, speed: f64) {
        for _ in 0..count {
            ledger.record_model_stats(model, tokens, tokens as f64 / speed);
        }
    }

    /// Doug's example end-to-end through record_stats: baseline avg 100,
    /// XL avg 80 -> ratio 1.25. An XL job at par (80 tok/s raw) against a
    /// bar of 100 earns 1.0 credit/token; unnormalized it would earn 0.8.
    #[test]
    fn record_stats_normalizes_xl_credits_to_baseline_equivalent() {
        let core = fixture("doug");
        let worker = attach_worker(&core, "alice", "w1", "xl-model");
        // Seed the ledger: baseline avg 100 tok/s, XL avg 80 tok/s.
        seed_model(&core.ledger, core.ledger.baseline_model(), 10, 1000, 100.0);
        seed_model(&core.ledger, "xl-model", 10, 1000, 80.0);
        // Seed the bar at 100 (baseline-equivalent space).
        core.ledger.record_job("seed", 500, 5.0, 100.0, None);
        let ratio = core.ledger.normalization_ratio("xl-model");
        assert!((ratio - 1.25).abs() < 1e-9, "ratio={ratio}");
        // XL job at par for its model: 1000 tokens in 12.5s = 80 tok/s raw.
        let lease = Arc::new(Lease::new(session_for("xl-model"), worker.id.clone()));
        core.record_stats(&lease, 1000, 12.5, None, None, None);
        let alice = core.ledger.owner("alice").unwrap();
        // s_adj = 80 * 1.25 = 100 = bar => 1.0 credit/token => 1000 credits.
        assert!((alice.credits - 1000.0).abs() < 1.0, "credits={}", alice.credits);
        // The raw formula would have paid 80/100 = 0.8 -> 800 credits.
        assert!(alice.credits > 900.0, "normalization must lift XL credits");
    }

    /// Per-model RAW stats are recorded for the job's requested model, and
    /// the job never normalizes against itself: its own stats land AFTER the
    /// ratio is computed.
    #[test]
    fn record_stats_records_model_stats_after_ratio() {
        let core = fixture("selfnorm");
        let worker = attach_worker(&core, "alice", "w1", "m1");
        // No model data yet: ratio is 1.0 (no-op), job records raw stats.
        let lease = Arc::new(Lease::new(session_for("m1"), worker.id.clone()));
        core.record_stats(&lease, 1000, 10.0, None, None, None);
        let avg = core.ledger.model_avg_speed("m1").unwrap();
        assert!((avg - 100.0).abs() < 1e-9, "avg={avg}");
        // A second job on the same model: its ratio is computed BEFORE its
        // own stats land, so it sees only the first job's average.
        let lease2 = Arc::new(Lease::new(session_for("m1"), worker.id.clone()));
        core.record_stats(&lease2, 1000, 10.0, None, None, None);
        let avg2 = core.ledger.model_avg_speed("m1").unwrap();
        assert!((avg2 - 100.0).abs() < 1e-9, "avg={avg2}");
    }

    /// Worker speed samples stay on RAW speeds: normalization is an
    /// accounting concept only (spec §5).
    #[test]
    fn worker_speed_samples_stay_raw() {
        let core = fixture("rawsamples");
        let worker = attach_worker(&core, "alice", "w1", "xl-model");
        seed_model(&core.ledger, core.ledger.baseline_model(), 10, 1000, 100.0);
        seed_model(&core.ledger, "xl-model", 10, 1000, 80.0);
        let lease = Arc::new(Lease::new(session_for("xl-model"), worker.id.clone()));
        // 80 tok/s raw job: the worker sample must be 80, not 80*1.25=100.
        core.record_stats(&lease, 800, 10.0, None, None, None);
        let samples = worker.raw_samples();
        assert_eq!(samples.len(), 1);
        assert!((samples[0] - 80.0).abs() < 1e-9, "sample={}", samples[0]);
    }

    /// Status API exposes the per-model section (spec §6).
    #[test]
    fn status_exposes_models_section() {
        let core = fixture("status");
        attach_worker(&core, "alice", "w1", "m1");
        seed_model(&core.ledger, "m1", 6, 1000, 80.0);
        let status = core.status();
        let models = status["models"].as_object().unwrap();
        assert!(models.contains_key("m1"));
        let m = &models["m1"];
        assert_eq!(m["jobs"], 6);
        assert_eq!(m["tokens"], 6000);
        assert!((m["avg_tok_s"].as_f64().unwrap() - 80.0).abs() < 1e-9);
        // No baseline data: ratio is the no-op 1.0.
        assert!((m["credit_ratio"].as_f64().unwrap() - 1.0).abs() < 1e-9);
        assert!(!m["is_baseline"].as_bool().unwrap());
    }

    /// No-data no-op: with no model stats anywhere, record_stats behaves
    /// exactly as before normalization (ratio 1.0 everywhere).
    #[test]
    fn no_model_data_is_a_noop() {
        let core = fixture("noop");
        let worker = attach_worker(&core, "alice", "w1", "m1");
        let lease = Arc::new(Lease::new(session_for("m1"), worker.id.clone()));
        // 50 tok/s job, empty ledger: bar seeds at its own speed, credits =
        // tokens * (s_eff/bar) = 1.0/token — identical to pre-normalization.
        core.record_stats(&lease, 1000, 20.0, None, None, None);
        let alice = core.ledger.owner("alice").unwrap();
        assert!((alice.credits - 1000.0).abs() < 1.0, "credits={}", alice.credits);
    }
}

#[cfg(test)]
mod stats_features_tests {
    use super::*;

    pub(super) fn fixture(tag: &str) -> TestCore {
        TestCore::new(&format!("stats-{tag}"))
    }

    fn fixture_with_state(tag: &str, worker_state: Arc<WorkerStateStore>) -> TestCore {
        TestCore::with(&format!("stats-{tag}"), worker_state, 0)
    }

    pub(super) fn attach_worker(core: &Arc<RelayCore>, owner: &str, name: &str) -> Arc<WorkerState> {
        let (tx, _rx) = mpsc::unbounded_channel();
        core.attach(WorkerState::new(
            name.to_string(), owner.to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap()
    }

    pub(super) fn chat_session(stats_optin: bool) -> (Arc<Session>, mpsc::Receiver<Downstream>) {
        Session::with_pin(
            None, Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat, stats_optin)
    }

    #[test]
    fn assignment_records_last_selection_timing_on_worker_and_status() {
        let core = fixture("sel-assign");
        let worker = attach_worker(&core, "alice", "w1");
        let (session, _rx) = chat_session(false);
        let timing = SelectionTiming { select_ms: 12.5, queue_ms: 4.25, cache_ms: Some(1.5) };
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c, Some(timing))
        };
        assert_eq!(lease.selection.map(|s| s.select_ms), Some(12.5));
        let last = *worker.last_selection.lock().unwrap();
        assert_eq!(last.map(|s| s.queue_ms), Some(4.25));
        let status = core.status();
        let w = &status["workers"][0];
        assert_eq!(w["last_select_ms"].as_f64(), Some(12.5));
        assert_eq!(w["last_queue_ms"].as_f64(), Some(4.25));
        assert_eq!(w["last_select_cache_ms"].as_f64(), Some(1.5));
    }

    #[tokio::test]
    async fn reserve_stamps_total_select_time_and_zero_queue_when_immediate() {
        let core = fixture("sel-reserve");
        let _worker = attach_worker(&core, "alice", "w1");
        let (session, _rx) = chat_session(false);
        let lease = core.reserve(session, false, Duration::from_millis(100), None).await.unwrap();
        let timing = lease.selection.expect("reserve stamps selection timing");
        assert!(timing.select_ms >= 0.0);
        assert_eq!(timing.queue_ms, 0.0, "worker was immediately available");
        assert!(timing.cache_ms.is_none(), "no messages => no matching ran");
        let w = &core.status()["workers"][0];
        assert!(w["last_select_ms"].is_number());
        assert_eq!(w["last_queue_ms"].as_f64(), Some(0.0));
    }

    #[tokio::test]
    async fn reserve_records_queue_wait_inside_total_select_time() {
        let core = fixture("sel-queue");
        let _worker = attach_worker(&core, "alice", "w1");
        let (s1, _r1) = chat_session(false);
        let lease1 = core.reserve(s1, false, Duration::from_millis(100), None).await.unwrap();
        let core2 = core.clone();
        let lease_id = lease1.id.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(25)).await;
            let mut c = core2.lock();
            if let Some(l) = c.jobs.get(&lease_id).cloned() {
                core2.drop_lease(&l, &mut c);
            }
        });
        let (s2, _r2) = chat_session(false);
        let lease2 = core.reserve(s2, false, Duration::from_millis(1000), None).await.unwrap();
        let timing = lease2.selection.unwrap();
        assert!(timing.queue_ms >= 10.0, "waited for the busy slot: {}", timing.queue_ms);
        assert!(timing.select_ms >= timing.queue_ms, "select_ms is TOTAL find time (incl. queue)");
    }

    #[tokio::test]
    async fn relay_stats_event_only_with_optin_and_streaming() {
        // Opt-in + streaming => exactly one relay_stats event chunk.
        let core = fixture("relay-stats");
        let worker = attach_worker(&core, "alice", "w1");
        let (session, mut rx) = chat_session(true);
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c,
                Some(SelectionTiming { select_ms: 2.0, queue_ms: 0.0, cache_ms: None }))
        };
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200,
            content_type: "text/event-stream".to_string() }).await;
        core.route(&worker.id, WorkerFrame::Stats {
            id: lease.id.clone(), tokens: 42, seconds: 1.5,
            prompt_tokens: Some(100), cached_tokens: Some(20), ttft_secs: Some(0.2) }).await;
        let mut chunks = Vec::new();
        while let Ok(item) = rx.try_recv() {
            if let Downstream::Chunk(bytes) = item {
                chunks.push(String::from_utf8_lossy(&bytes).into_owned());
            }
        }
        let events: Vec<&String> = chunks.iter().filter(|c| c.contains("relay_stats")).collect();
        assert_eq!(events.len(), 1, "exactly one relay_stats event");
        let event = events[0];
        assert!(event.starts_with("data: {"), "SSE data frame: {event}");
        assert!(event.ends_with("}\n\n"), "blank line terminates the event");
        let payload: serde_json::Value =
            serde_json::from_str(event.trim_start_matches("data: ").trim_end()).unwrap();
        let stats = &payload["relay_stats"];
        assert_eq!(stats["tokens"], 42);
        assert_eq!(stats["prompt_tokens"], 100);
        assert_eq!(stats["cached_tokens"], 20);
        assert!((stats["seconds"].as_f64().unwrap() - 1.5).abs() < 1e-9);
        assert!((stats["ttft_secs"].as_f64().unwrap() - 0.2).abs() < 1e-9);
        assert_eq!(stats["queue_ms"].as_f64(), Some(0.0));
        assert!((stats["select_ms"].as_f64().unwrap() - 2.0).abs() < 1e-9);
        assert!(stats["cache_ms"].is_null(), "unmeasured cache_ms is null");

        // Non-opt-in + streaming => no relay_stats chunk (byte-identical).
        let core2 = fixture("relay-stats-nooptin");
        let worker2 = attach_worker(&core2, "alice", "w2");
        let (session2, mut rx2) = chat_session(false);
        let lease2 = { let mut c = core2.lock();
            core2.lease_locked(session2, &worker2, Allocation::None, None, &mut c, None) };
        core2.route(&worker2.id, WorkerFrame::Headers {
            id: lease2.id.clone(), status: 200,
            content_type: "text/event-stream".to_string() }).await;
        core2.route(&worker2.id, WorkerFrame::Stats {
            id: lease2.id.clone(), tokens: 5, seconds: 1.0,
            prompt_tokens: None, cached_tokens: None, ttft_secs: None }).await;
        let mut saw_chunk = false;
        while let Ok(item) = rx2.try_recv() {
            if let Downstream::Chunk(_) = item { saw_chunk = true; }
        }
        assert!(!saw_chunk, "non-opt-in response must not get an extra chunk");

        // Opt-in + non-streaming => no relay_stats chunk either.
        let core3 = fixture("relay-stats-nonstream");
        let worker3 = attach_worker(&core3, "alice", "w3");
        let (session3, mut rx3) = chat_session(true);
        let lease3 = { let mut c = core3.lock();
            core3.lease_locked(session3, &worker3, Allocation::None, None, &mut c, None) };
        core3.route(&worker3.id, WorkerFrame::Headers {
            id: lease3.id.clone(), status: 200,
            content_type: "application/json".to_string() }).await;
        core3.route(&worker3.id, WorkerFrame::Stats {
            id: lease3.id.clone(), tokens: 5, seconds: 1.0,
            prompt_tokens: None, cached_tokens: None, ttft_secs: None }).await;
        let mut saw_chunk3 = false;
        while let Ok(item) = rx3.try_recv() {
            if let Downstream::Chunk(_) = item { saw_chunk3 = true; }
        }
        assert!(!saw_chunk3, "non-streaming response must not get an SSE event");
    }

    #[test]
    fn activity_entry_is_enriched_from_stats_and_selection_timing() {
        let core = fixture("activity-enrich");
        let worker = attach_worker(&core, "alice", "w1");
        let (session, _rx) = chat_session(false);
        let timing = SelectionTiming { select_ms: 9.5, queue_ms: 3.25, cache_ms: Some(0.75) };
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c, Some(timing))
        };
        // Record the activity entry (as api::record does when headers arrive).
        let id = core.record_completion(Activity {
            timestamp: epoch(), model: "m".into(), preference: "fast".into(),
            caller: Some("alice".into()), client: None, cache_key: None,
            status: 200, worker: worker.id.clone(),
            worker_name: worker.name.clone(), ms: 12,
            id: 0, tokens: None, secs: None, ttft: None,
            queue_ms: None, select_ms: None, cache_ms: None,
        }, 200);
        lease.activity_id.store(id, Ordering::Relaxed);
        // Before Stats: the served entry keeps nulls for the enriched fields.
        let before = core.status();
        let a0 = &before["activity"][0];
        assert!(a0["tokens"].is_null() && a0["secs"].is_null() && a0["ttft"].is_null());
        assert!(a0["queue_ms"].is_null() && a0["select_ms"].is_null() && a0["cache_ms"].is_null());
        // Stats frame arrives => the matching entry is enriched in place.
        core.record_stats(&lease, 100, 4.0, Some(500), Some(200), Some(1.0));
        let after = core.status();
        let a = &after["activity"][0];
        assert_eq!(a["tokens"], 100);
        assert!((a["secs"].as_f64().unwrap() - 4.0).abs() < 1e-9);
        assert!((a["ttft"].as_f64().unwrap() - 1.0).abs() < 1e-9);
        assert!((a["select_ms"].as_f64().unwrap() - 9.5).abs() < 1e-9);
        assert!((a["queue_ms"].as_f64().unwrap() - 3.25).abs() < 1e-9);
        assert!((a["cache_ms"].as_f64().unwrap() - 0.75).abs() < 1e-9);
        // Existing fields keep their names/values.
        assert_eq!(a["worker"], worker.id);
        assert_eq!(a["worker_name"], "w1", "the entry names its worker: {a}");
        assert_eq!(a["status"], 200);
        // Entry recorded without Stats (e.g. an error) keeps nulls.
        core.record_completion(Activity {
            timestamp: epoch(), model: "m".into(), preference: "fast".into(),
            caller: None, client: None, cache_key: None,
            status: 502, worker: worker.id.clone(),
            worker_name: worker.name.clone(), ms: 1,
            id: 0, tokens: None, secs: None, ttft: None,
            queue_ms: None, select_ms: None, cache_ms: None,
        }, 502);
        let err = &core.status()["activity"][0];
        assert!(err["tokens"].is_null() && err["secs"].is_null() && err["ttft"].is_null());
        assert!(err["queue_ms"].is_null() && err["select_ms"].is_null() && err["cache_ms"].is_null());
    }

    /// Collects formatted tracing output for log-line assertions.
    #[derive(Clone, Default)]
    struct LogBuffer(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn finished_chat_lease_logs_worker_status_and_outcome() {
        let core = fixture("lease-log");
        let worker = attach_worker(&core, "alice", "gpu-box");
        let (session, _rx) = chat_session(false);
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c, None)
        };
        lease.status.store(400, Ordering::Relaxed);
        core.set_outcome(&lease, "http_400");
        let buffer = LogBuffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            let mut c = core.lock();
            core.drop_lease(&lease, &mut c);
        });
        let log = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        let line = log.lines().find(|line| line.contains("chat lease finished"))
            .unwrap_or_else(|| panic!("no lease log line in: {log}"));
        assert!(line.contains("INFO"), "{line}");
        assert!(line.contains("worker=gpu-box"), "{line}");
        assert!(line.contains(&format!("worker_id={}", worker.id)), "{line}");
        assert!(line.contains("status=400"), "{line}");
        assert!(line.contains("attempt=1"), "{line}");
        assert!(line.contains("outcome=http_400"), "{line}");
        assert!(line.contains("ms="), "{line}");
    }

    #[test]
    fn activity_entry_is_enriched_when_stats_arrive_before_it_is_recorded() {
        let core = fixture("activity-stats-first");
        let worker = attach_worker(&core, "alice", "w1");
        let (session, _rx) = chat_session(false);
        let selection = SelectionTiming { select_ms: 3.0, queue_ms: 7.0, cache_ms: Some(1.5) };
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c, Some(selection))
        };
        // The worker's Stats frame wins the race with the api task: route()
        // stashes the snapshot, then record_stats finds no entry to enrich.
        *lease.stats_snapshot.lock().unwrap() = Some(RelayStatsSnapshot {
            tokens: 42, seconds: 2.5, ttft_secs: Some(0.5), ..Default::default()
        });
        core.record_stats(&lease, 42, 2.5, Some(5), None, Some(0.5));
        // Only now does the api record the entry and link it to the lease.
        let id = core.record_completion(Activity {
            timestamp: epoch(), model: "m".into(), preference: "fast".into(),
            caller: Some("alice".into()), client: None, cache_key: None,
            status: 200, worker: worker.id.clone(),
            worker_name: worker.name.clone(), ms: 12,
            id: 0, tokens: None, secs: None, ttft: None,
            queue_ms: None, select_ms: None, cache_ms: None,
        }, 200);
        core.link_activity(&lease, id);
        let entry = &core.status()["activity"][0];
        assert_eq!(entry["tokens"], 42, "late link still picks up the stats: {entry}");
        assert!((entry["secs"].as_f64().unwrap() - 2.5).abs() < 1e-9);
        assert!((entry["ttft"].as_f64().unwrap() - 0.5).abs() < 1e-9);
        // The Find worker and Find cache columns come from the lease's
        // selection timing and must not stay null either.
        assert_eq!(entry["queue_ms"].as_f64(), Some(7.0), "{entry}");
        assert_eq!(entry["select_ms"].as_f64(), Some(3.0), "{entry}");
        assert_eq!(entry["cache_ms"].as_f64(), Some(1.5), "{entry}");
    }

    #[test]
    fn reset_stats_clears_speed_prefill_cache_timing_but_preserves_pause_and_jobs() {
        let core = fixture("reset-stats");
        let worker = attach_worker(&core, "alice", "w1");
        let (session, _rx) = chat_session(false);
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c,
                Some(SelectionTiming { select_ms: 1.0, queue_ms: 0.0, cache_ms: None }))
        };
        // Seed stats: one measured chat job + a lifetime hang failure.
        core.record_stats(&lease, 100, 4.0, Some(500), Some(200), Some(1.0));
        worker.hang_failures.store(3, Ordering::Relaxed);
        assert!(worker.speed_view().2 > 0, "speed samples seeded");
        assert!(worker.prefill_average().is_some(), "prefill samples seeded");
        assert_eq!(worker.timing_view().jobs, 1);
        assert_eq!(worker.cache_stats.lock().unwrap().jobs, 1);
        // Pause state + in-flight job_count must survive the reset.
        worker.paused.store(true, Ordering::Relaxed);
        assert_eq!(worker.job_count.load(Ordering::Relaxed), 1);

        assert!(core.reset_worker_stats(&worker.id));

        let speed = worker.speed.lock().unwrap();
        assert!(speed.benchmark.is_none() && speed.samples.is_empty() && speed.prefill.is_empty());
        drop(speed);
        assert!(worker.prefill_average().is_none());
        let cache = worker.cache_stats.lock().unwrap();
        assert_eq!(cache.jobs, 0);
        assert_eq!(cache.prompt_tokens, 0);
        assert_eq!(cache.cached_tokens, 0);
        assert_eq!(cache.completion_tokens, 0);
        assert_eq!(cache.backend_hits, 0);
        drop(cache);
        assert_eq!(worker.timing_view().jobs, 0);
        assert_eq!(worker.hang_failures.load(Ordering::Relaxed), 0);
        assert!(worker.last_selection.lock().unwrap().is_none());
        assert!(worker.paused.load(Ordering::Relaxed), "pause state preserved");
        assert_eq!(worker.job_count.load(Ordering::Relaxed), 1, "in-flight job_count preserved");
        // Unknown worker id => false (404 at the HTTP layer).
        assert!(!core.reset_worker_stats("no-such-worker"));
    }

    fn mark_bad(worker: &WorkerState, until: u64) {
        worker.paused.store(true, Ordering::Relaxed);
        worker.failures.store(3, Ordering::Relaxed);
        worker.timeouts.store(1, Ordering::Relaxed);
        worker.suspended_until.store(until, Ordering::Relaxed);
        worker.suspensions.store(2, Ordering::Relaxed);
        worker.hang_failures.store(4, Ordering::Relaxed);
        worker.owner_last_used_ms.store(1_234, Ordering::Relaxed);
    }

    fn assert_bad(worker: &WorkerState, until: u64) {
        assert!(worker.paused.load(Ordering::Relaxed), "pause kept");
        assert_eq!(worker.failures.load(Ordering::Relaxed), 3, "strikes kept");
        assert_eq!(worker.timeouts.load(Ordering::Relaxed), 1, "timeout run kept");
        assert_eq!(worker.suspended_until.load(Ordering::Relaxed), until, "suspension kept");
        assert_eq!(worker.suspensions.load(Ordering::Relaxed), 2, "backoff ladder kept");
        assert_eq!(worker.hang_failures.load(Ordering::Relaxed), 4, "hang failures kept");
        assert_eq!(worker.owner_last_used_ms.load(Ordering::Relaxed), 1_234, "owner affinity kept");
    }

    /// ST-05: a worker that disconnects and reconnects later (no live twin
    /// left in the registry) used to come back unpaused with no strikes, so
    /// an owner's pause was lost and a quarantined worker was routed again.
    #[test]
    fn pause_and_strikes_survive_a_disconnect_then_reconnect() {
        let core = fixture("st05-reconnect");
        let until = epoch() as u64 + 3_600;
        let first = attach_worker(&core, "alice", "gpu-box");
        mark_bad(&first, until);
        core.close_worker_sync(&first);
        assert!(!core.has_worker(&first.id));

        let second = attach_worker(&core, "alice", "gpu-box");
        assert_bad(&second, until);
        let other_owner = attach_worker(&core, "bob", "gpu-box");
        assert!(!other_owner.paused.load(Ordering::Relaxed), "state is per owner");
        assert_eq!(other_owner.failures.load(Ordering::Relaxed), 0);
    }

    /// ST-05: the state of a worker that is still connected when relayd
    /// stops comes back when it reconnects to the new process.
    #[test]
    fn pause_and_strikes_survive_a_relayd_restart() {
        let dir = crate::test_support::TempDir::new("st05-restart-state");
        let path = dir.file("worker-state");
        let until = epoch() as u64 + 3_600;
        {
            let core = fixture_with_state("st05-restart-a",
                Arc::new(WorkerStateStore::open(&path).unwrap()));
            let worker = attach_worker(&core, "alice", "gpu-box");
            mark_bad(&worker, until);
            core.remember_live_workers(); // the reap tick
            core.worker_state.flush().unwrap(); // the saver
        }
        let core = fixture_with_state("st05-restart-b",
            Arc::new(WorkerStateStore::open(&path).unwrap()));
        let worker = attach_worker(&core, "alice", "gpu-box");
        assert_bad(&worker, until);
    }

    /// ST-05: while a reconnect overlaps its old socket, the periodic save
    /// takes the new connection's state, not the stale one's.
    #[test]
    fn periodic_save_prefers_the_newest_connection() {
        let core = fixture("st05-overlap");
        let ghost = attach_worker(&core, "alice", "gpu-box");
        ghost.paused.store(true, Ordering::Relaxed);
        let current = attach_worker(&core, "alice", "gpu-box");
        assert_eq!(core.toggle_pause(&current.id), Some(false));
        for _ in 0..8 {
            core.remember_live_workers();
            let saved = core.worker_state.recall("alice", "gpu-box", epoch() as u64).unwrap();
            assert!(!saved.paused, "the ghost's old pause must not be saved");
        }
    }

    /// ST-05: an un-pause from the dashboard is remembered too, so a later
    /// reconnect does not bring back the old pause.
    #[test]
    fn unpause_is_remembered_across_a_reconnect() {
        let core = fixture("st05-unpause");
        let first = attach_worker(&core, "alice", "gpu-box");
        mark_bad(&first, epoch() as u64 + 3_600);
        core.close_worker_sync(&first);
        let second = attach_worker(&core, "alice", "gpu-box");
        assert_eq!(core.toggle_pause(&second.id), Some(false));
        core.close_worker_sync(&second);
        let third = attach_worker(&core, "alice", "gpu-box");
        assert!(!third.paused.load(Ordering::Relaxed));
        assert_eq!(third.failures.load(Ordering::Relaxed), 0);
        assert_eq!(third.suspensions.load(Ordering::Relaxed), 0);
    }
}

#[cfg(test)]
mod http_fault_tests {
    use super::*;

    #[test]
    fn server_side_statuses_are_worker_faults() {
        for status in [502, 503, 504, 408, 429] {
            assert!(is_worker_fault(status, b""), "{status} is the worker's fault");
        }
        let crashed = br#"{"error":{"message":"CUDA error: out of memory"}}"#;
        assert!(is_worker_fault(500, crashed), "a 500 that names the GPU is the worker's");
        let died = br#"{"error":"llama runner process has terminated: exit status 2"}"#;
        assert!(is_worker_fault(500, died), "a 500 for a dead Ollama runner is the worker's");
    }

    /// A plain 500 used to strike every worker it was tried on. llama-server
    /// sends one for a bad conversation, so one client retrying it could
    /// suspend every worker for a model. A plain 500 and a 501 are the
    /// caller's, as on main: no strike, the answer goes back as it is.
    #[test]
    fn a_plain_500_or_501_is_the_callers() {
        let template = br#"{"error":{"code":500,"message":"Conversation roles must alternate user/assistant/user/assistant/...","type":"server_error"}}"#;
        assert_eq!(judge_error(500, template), Fault::Caller);
        assert_eq!(judge_error(500, b""), Fault::Caller);
        assert_eq!(judge_error(505, b""), Fault::Caller);
        assert_eq!(judge_error(501, b"not implemented"), Fault::Caller);
        let metal = br#"{"error":{"message":"ggml_metal: command buffer failed: Insufficient Memory (00000008:kIOGPUCommandBufferCallbackErrorOutOfMemory)"}}"#;
        assert_eq!(judge_error(500, metal), Fault::Worker);
        assert!(!is_worker_fault(500, template));
        assert!(!is_worker_fault(501, b""));
    }

    #[test]
    fn resource_failures_dressed_as_400_are_worker_faults() {
        let bodies: [&[u8]; 6] = [
            br#"{"error":{"type":"invalid_request_error","message":"cudaMemGetInfo: out of memory"}}"#,
            br#"{"error":{"message":"CUBLAS_STATUS_ALLOC_FAILED"}}"#,
            br#"{"error":{"message":"ggml_backend_alloc: failed to allocate buffer"}}"#,
            br#"{"error":{"message":"Model is loading, try again"}}"#,
            br#"{"error":{"message":"no slots available"}}"#,
            br#"{"error":{"message":"failed to find free space in the KV cache"}}"#,
        ];
        for body in bodies {
            assert!(is_worker_fault(400, body), "{}", String::from_utf8_lossy(body));
        }
    }

    #[test]
    fn genuine_client_errors_are_not_worker_faults() {
        let invalid = br#"{"error":{"type":"invalid_request_error","message":"'messages' is required"}}"#;
        for status in [400, 401, 404, 413, 422] {
            assert!(!is_worker_fault(status, invalid), "{status} is the caller's fault");
        }
        for status in [200, 204, 301] {
            assert!(!is_worker_fault(status, b"out of memory"), "{status} is not an error");
        }
    }
}

#[cfg(test)]
mod strike_tests {
    use super::*;
    use super::stats_features_tests::{attach_worker, chat_session, fixture};

    fn lease_for(core: &Arc<RelayCore>, worker: &Arc<WorkerState>) -> Arc<Lease> {
        let (session, _rx) = chat_session(false);
        let mut c = core.lock();
        core.lease_locked(session, worker, Allocation::None, None, &mut c, None)
    }

    fn strikes(worker: &WorkerState) -> u32 {
        worker.failures.load(Ordering::Relaxed)
    }

    fn suspended(worker: &WorkerState) -> bool {
        worker.suspended_until.load(Ordering::Relaxed) > epoch() as u64
    }

    /// The worker answers the relay's own Cancel with Cancelled even when its
    /// backend is wedged. That ack is not evidence of health, so it must not
    /// wipe the strike abandon() just gave it.
    #[tokio::test]
    async fn cancelled_ack_after_abandon_keeps_the_strike() {
        let core = fixture("strike-cancelled");
        let worker = attach_worker(&core, "alice", "w1");
        for round in 1..=BAD_STRIKES {
            let lease = lease_for(&core, &worker);
            core.abandon(&lease);
            assert_eq!(strikes(&worker), round, "abandon with no headers strikes");
            core.route(&worker.id, WorkerFrame::Cancelled { id: lease.id.clone() }).await;
            assert_eq!(strikes(&worker), round, "the Cancelled ack must not clear the strike");
            assert!(!core.lock().jobs.contains_key(&lease.id), "the ack still frees the slot");
        }
        assert!(suspended(&worker), "{BAD_STRIKES} silent hangs suspend the worker");
        assert_eq!(worker.suspensions.load(Ordering::Relaxed), 1);
    }

    /// An End with no Headers means the worker produced no response at all:
    /// the caller gets a backend error, and the worker's strikes stay.
    #[tokio::test]
    async fn end_without_headers_does_not_clear_strikes() {
        let core = fixture("strike-end-no-headers");
        let worker = attach_worker(&core, "alice", "w1");
        core.note_failure(&worker, "test");
        let lease = lease_for(&core, &worker);
        core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
        assert_eq!(strikes(&worker), 1);
    }

    /// A preempted job is cancelled by the hub, not finished by the
    /// backend. Its Cancelled ack proves nothing about the backend, even
    /// after real Headers, so the worker keeps its strikes and its place on
    /// the backoff ladder.
    #[tokio::test]
    async fn preempted_job_keeps_strikes_and_ladder() {
        let core = fixture("strike-preempted");
        let worker = attach_worker(&core, "alice", "w1");
        core.note_failure(&worker, "test");
        core.note_failure(&worker, "test");
        worker.suspensions.store(1, Ordering::Relaxed);
        let lease = lease_for(&core, &worker);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "application/json".to_string() }).await;

        let preempt = tokio::spawn({
            let (core, lease) = (core.clone(), lease.clone());
            async move { core.cancel_for_preempt(&lease).await }
        });
        while !lease.abandoned.load(Ordering::Relaxed) {
            tokio::task::yield_now().await;
        }
        core.route(&worker.id, WorkerFrame::Cancelled { id: lease.id.clone() }).await;
        assert!(preempt.await.unwrap(), "the ack releases the slot");

        assert_eq!(strikes(&worker), 2, "a preempt must not clear strikes");
        assert_eq!(worker.suspensions.load(Ordering::Relaxed), 1, "nor the backoff ladder");
        assert_eq!(lease.outcome.lock().unwrap().as_deref(), Some("preempted"));
    }

    /// A worker with strikes ranks after a clean one. Before, a failure
    /// cleared the worker's record, its dispatch time read as 0.0 and it
    /// sorted FIRST, so a worker that kept failing (the OOM worker) kept
    /// getting picked over a healthy one that had served recently.
    #[tokio::test]
    async fn a_striked_worker_ranks_after_a_clean_one() {
        let core = fixture("strike-rank");
        let clean = attach_worker(&core, "alice", "clean");
        let striked = attach_worker(&core, "alice", "striked");
        *clean.record.lock().unwrap() = Some(crate::routing::WorkerRecord::new(
            (Some("alice".to_string()), "m".to_string()), Vec::new(), None, epoch()));
        core.note_failure(&striked, "test");
        core.note_failure(&striked, "test");
        assert!(!suspended(&striked), "two strikes do not suspend");

        let (session, _rx) = chat_session(false);
        let lease = core.reserve(session, false, Duration::from_millis(50), None).await.unwrap();
        assert_eq!(lease.worker, clean.id, "the clean worker is preferred");

        // Still eligible as a last resort.
        let (session, _rx) = chat_session(false);
        let lease = core.reserve(session, false, Duration::from_millis(50), Some(clean.id.clone()))
            .await.unwrap();
        assert_eq!(lease.worker, striked.id, "a striked worker still serves when it is the only one");
    }

    /// A worker that drops mid-stream used to be logged as "abandoned" in
    /// the hub log and the comms log, though the caller got the right
    /// worker_disconnected error.
    #[tokio::test]
    async fn a_mid_stream_disconnect_is_logged_as_worker_disconnected() {
        let core = fixture("drop-mid-stream");
        let worker = attach_worker(&core, "alice", "w1");
        let (session, _rx) = chat_session(false);
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c, None)
        };
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        core.route(&worker.id, WorkerFrame::Chunk {
            id: lease.id.clone(), data: STANDARD.encode("data: {\"choices\":[]}\n\n") }).await;
        assert!(lease.session.response_started.load(Ordering::Relaxed), "bytes reached the client");
        core.close_worker(&worker);
        let outcome = lease.outcome.lock().unwrap().clone();
        assert_eq!(outcome.as_deref(), Some("worker_disconnected"));
    }

    /// Routing strikes are sticky (Aaron, Dec 24 2026): a worker with a
    /// real-fault strike still ranks behind a clean worker after many
    /// successes and a few hours. The run of failures that drives
    /// suspension still resets on a success, as on main.
    #[tokio::test]
    async fn a_strike_outlasts_many_successes_and_hours() {
        let core = fixture("strike-rank-sticky");
        let struck = attach_worker(&core, "alice", "a-struck");
        let clean = attach_worker(&core, "alice", "b-clean");
        // The clean worker was used most recently, so on dispatch order
        // alone the struck one would come first.
        *clean.record.lock().unwrap() = Some(crate::routing::WorkerRecord::new(
            (Some("alice".to_string()), "m".to_string()), Vec::new(), None, epoch()));
        let hours_ago = epoch() as u64 - 5 * 3600;
        struck.add_rank_strike(hours_ago);
        for _ in 0..20 {
            core.note_success(&struck);
        }
        assert_eq!(strikes(&struck), 0, "the run of failures resets, as on main");
        assert_eq!(struck.ranking_strikes(epoch() as u64), 1, "the routing strike stays");

        let (session, _rx) = chat_session(false);
        let lease = core.reserve(session, false, Duration::from_millis(50), None).await.unwrap();
        assert_eq!(lease.worker, clean.id, "a struck worker ranks behind a clean one");
        {
            let mut c = core.lock();
            core.drop_lease(&lease, &mut c);
        }

        // A real chat success through the frame loop does not clear it.
        let lease = lease_for(&core, &struck);
        answer(&core, &struck, &lease, 200, r#"{"choices":[]}"#).await;
        assert_eq!(struck.ranking_strikes(epoch() as u64), 1, "a chat success leaves it");

        // When the clean worker is busy, the struck one still gets traffic.
        let (session, _rx) = chat_session(false);
        let busy = core.reserve(session, false, Duration::from_millis(50), None).await.unwrap();
        assert_eq!(busy.worker, clean.id);
        let (session, _rx) = chat_session(false);
        let lease = core.reserve(session, false, Duration::from_millis(50), None).await.unwrap();
        assert_eq!(lease.worker, struck.id, "a struck worker still serves");
    }

    /// A strike older than STRIKE_EXPIRY_SECS (7 days) no longer counts.
    #[tokio::test]
    async fn a_strike_older_than_seven_days_stops_counting() {
        assert_eq!(STRIKE_EXPIRY_SECS, 7 * 24 * 3600);
        let core = fixture("strike-rank-expiry");
        let struck = attach_worker(&core, "alice", "a-struck");
        let clean = attach_worker(&core, "alice", "b-clean");
        *clean.record.lock().unwrap() = Some(crate::routing::WorkerRecord::new(
            (Some("alice".to_string()), "m".to_string()), Vec::new(), None, epoch()));
        let now = epoch() as u64;
        struck.add_rank_strike(now - STRIKE_EXPIRY_SECS - 1);
        struck.add_rank_strike(now - STRIKE_EXPIRY_SECS + 3600);
        assert_eq!(struck.ranking_strikes(now), 1, "only the one inside 7 days counts");
        assert_eq!(struck.ranking_strikes(now + 3601), 0, "and then none");

        *struck.strike_times.lock().unwrap() = vec![now - STRIKE_EXPIRY_SECS - 1];
        let (session, _rx) = chat_session(false);
        let lease = core.reserve(session, false, Duration::from_millis(50), None).await.unwrap();
        assert_eq!(lease.worker, struck.id, "an expired strike ranks like a clean worker");
    }

    /// The clear paths kept from main: a dashboard un-pause and a clean
    /// registration benchmark clear routing strikes.
    #[tokio::test]
    async fn unpause_and_a_clean_benchmark_clear_routing_strikes() {
        let core = fixture("strike-rank-clear");
        let worker = attach_worker(&core, "alice", "w1");
        core.note_failure(&worker, "test");
        assert_eq!(worker.ranking_strikes(epoch() as u64), 1);
        assert_eq!(core.toggle_pause(&worker.id), Some(true));
        assert_eq!(core.toggle_pause(&worker.id), Some(false));
        assert_eq!(worker.ranking_strikes(epoch() as u64), 0, "un-pause clears");
    }

    /// HF-11: a reissue skips every worker this request already tried, not
    /// only the one that just failed. Before, the second failover (away
    /// from B) went straight back to A, so one client request struck the
    /// same bad machine twice.
    #[tokio::test]
    async fn a_reissue_skips_every_worker_the_request_already_tried() {
        let core = fixture("tried-skip");
        let a = attach_worker(&core, "alice", "a");
        let b = attach_worker(&core, "alice", "b");
        let (session, _rx) = chat_session(false);
        // The first attempt ran on A and the first failover on B.
        for worker in [&a, &b] {
            let mut c = core.lock();
            let lease = core.lease_locked(session.clone(), worker, Allocation::None, None,
                                          &mut c, None);
            core.drop_lease(&lease, &mut c);
        }

        let outcome = core.reserve(session.clone(), false, Duration::from_millis(50),
                                   Some(b.id.clone())).await;
        assert!(outcome.is_err(), "A was already tried, so the reissue must not land there: {:?}",
            outcome.map(|lease| lease.worker_name.clone()));

        // A worker the request has not tried yet still takes it.
        let c = attach_worker(&core, "alice", "c");
        let lease = core.reserve(session, false, Duration::from_millis(50), Some(b.id.clone()))
            .await.unwrap();
        assert_eq!(lease.worker, c.id);
    }

    fn timeout_frame(lease: &Arc<Lease>) -> WorkerFrame {
        WorkerFrame::Error { id: lease.id.clone(), reason: Some("timeout".to_string()), reply: None }
    }

    /// A lease that cannot fail over, so a test is not held up waiting
    /// REISSUE_WAIT for a second worker that does not exist.
    fn final_lease_for(core: &Arc<RelayCore>, worker: &Arc<WorkerState>) -> Arc<Lease> {
        let lease = lease_for(core, worker);
        lease.session.attempts.store(core.failover_attempts, Ordering::Relaxed);
        lease
    }

    /// A worker that answers "timeout" (no bytes from its backend for 300s)
    /// on every job has a wedged backend. One timeout is tolerated as a long
    /// prefill, but a run of them must strike and then suspend it. Before,
    /// every timeout was strike-free and a hung machine stayed in rotation.
    #[tokio::test]
    async fn consecutive_timeouts_suspend_a_hung_worker() {
        let core = fixture("strike-timeouts");
        let worker = attach_worker(&core, "alice", "w1");

        let lease = final_lease_for(&core, &worker);
        core.route(&worker.id, timeout_frame(&lease)).await;
        assert_eq!(strikes(&worker), 0, "one timeout may be a long prefill");
        assert_eq!(worker.timeouts.load(Ordering::Relaxed), 1);
        assert!(!suspended(&worker));

        let lease = final_lease_for(&core, &worker);
        core.route(&worker.id, timeout_frame(&lease)).await;
        assert_eq!(strikes(&worker), 2, "a second timeout in a row counts both as strikes");
        assert!(!suspended(&worker));

        let lease = final_lease_for(&core, &worker);
        core.route(&worker.id, timeout_frame(&lease)).await;
        assert_eq!(strikes(&worker), BAD_STRIKES);
        assert!(suspended(&worker), "{BAD_STRIKES} timeouts in a row suspend the worker");
        assert_eq!(core.status()["workers"][0]["timeouts"].as_u64(), Some(3),
            "the dashboard sees the run of timeouts");

        // Suspended: routing skips it.
        let (session, _rx) = chat_session(false);
        assert!(core.reserve(session, false, Duration::from_millis(50), None).await.is_err());
    }

    /// A worker that is only slow, with a real answer between timeouts, is
    /// never struck: the success ends the run.
    #[tokio::test]
    async fn a_success_between_timeouts_keeps_a_slow_worker_clean() {
        let core = fixture("strike-timeouts-ok");
        let worker = attach_worker(&core, "alice", "w1");
        for _ in 0..(BAD_STRIKES * 2) {
            let lease = final_lease_for(&core, &worker);
            core.route(&worker.id, timeout_frame(&lease)).await;
            let lease = lease_for(&core, &worker);
            core.route(&worker.id, WorkerFrame::Headers {
                id: lease.id.clone(), status: 200, content_type: "application/json".to_string() }).await;
            core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
            assert_eq!(worker.timeouts.load(Ordering::Relaxed), 0, "a success clears the run");
        }
        assert_eq!(strikes(&worker), 0);
        assert!(!suspended(&worker));
    }

    /// Every worker for the model is connected but suspended. The caller
    /// must hear that, with when to retry, not "No connected worker serves
    /// the model", which sent operators looking for a missing machine.
    #[tokio::test]
    async fn all_suspended_workers_report_workers_unhealthy() {
        let core = fixture("strike-all-suspended");
        let a = attach_worker(&core, "alice", "a");
        let b = attach_worker(&core, "alice", "b");
        let now = epoch() as u64;
        a.suspended_until.store(now + 300, Ordering::Relaxed);
        b.suspended_until.store(now + 120, Ordering::Relaxed);

        let (session, _rx) = chat_session(false);
        let err = core.reserve(session, false, Duration::from_millis(50), None).await.unwrap_err();
        assert_eq!((err.status, err.code), (503, "workers_unhealthy"));
        let retry = err.retry_after.expect("tells the caller when to retry");
        assert!((119..=120).contains(&retry), "the earliest suspension ends first: {retry}");
        assert!(err.message.contains("suspended"), "{}", err.message);
    }

    /// Control: a model nobody serves is still "no worker", and so is a model
    /// only a paused worker serves (paused is the owner's choice, not a fault).
    #[tokio::test]
    async fn no_worker_still_reported_for_missing_or_paused_only() {
        let core = fixture("strike-none");
        let paused = attach_worker(&core, "alice", "p");
        paused.paused.store(true, Ordering::Relaxed);
        let (session, _rx) = chat_session(false);
        let err = core.reserve(session, false, Duration::from_millis(50), None).await.unwrap_err();
        assert_eq!(err.code, "no_worker", "only a paused worker matches");
        assert_eq!(err.retry_after, None);

        let empty = fixture("strike-none-empty");
        let (session, _rx) = chat_session(false);
        let err = empty.reserve(session, false, Duration::from_millis(50), None).await.unwrap_err();
        assert_eq!(err.code, "no_worker");
    }

    /// A new worker reports a backend failure as an Error frame that carries
    /// the backend's own reply. A job that cannot move (pinned here) used to
    /// get a generic 502 backend_error; the caller now gets the real status
    /// and message, and the worker still takes its strike.
    #[tokio::test]
    async fn a_pinned_job_gets_the_reply_from_a_worker_error_frame() {
        let core = fixture("error-reply-pinned");
        let worker = attach_worker(&core, "alice", "w1");
        let (session, mut rx) = Session::with_pin(
            Some(worker.id.clone()), Some("alice".to_string()), None, 0, "fast".to_string(),
            None, false, "m".to_string(), serde_json::json!({}), JobKind::Chat, false);
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c, None)
        };
        let oom = r#"{"error":{"type":"invalid_request_error","message":"cudaMemGetInfo: out of memory"}}"#;
        core.route(&worker.id, WorkerFrame::Error {
            id: lease.id.clone(), reason: Some("backend_oom".to_string()),
            reply: Some(crate::protocol::ErrorReply {
                status: 400, content_type: "application/json".to_string(), body: oom.to_string() }),
        }).await;
        let mut items = Vec::new();
        while let Ok(item) = rx.try_recv() {
            items.push(item);
        }
        assert!(matches!(items.first(), Some(Downstream::Headers { status: 400, .. })),
            "the backend's status: {:?}", items.len());
        let body: Vec<u8> = items.iter().filter_map(|item| match item {
            Downstream::Chunk(bytes) => Some(bytes.clone()),
            _ => None,
        }).flatten().collect();
        assert_eq!(String::from_utf8(body).unwrap(), oom);
        assert!(matches!(items.last(), Some(Downstream::End)));
        assert_eq!(strikes(&worker), 1, "still a strike");
    }

    /// Control: a real response (Headers, then End) clears strikes and the
    /// suspension ladder.
    #[tokio::test]
    async fn end_after_headers_clears_strikes() {
        let core = fixture("strike-end-ok");
        let worker = attach_worker(&core, "alice", "w1");
        for _ in 0..BAD_STRIKES {
            core.note_failure(&worker, "test");
        }
        assert!(suspended(&worker));
        let lease = lease_for(&core, &worker);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "application/json".to_string() }).await;
        core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
        assert_eq!(strikes(&worker), 0);
        assert!(!suspended(&worker));
        assert_eq!(worker.suspensions.load(Ordering::Relaxed), 0);
    }

    /// The worker answers a chat lease with `status` and `body`, then End.
    async fn answer(core: &Arc<RelayCore>, worker: &WorkerState, lease: &Lease,
                    status: u16, body: &str) {
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status, content_type: "application/json".to_string() }).await;
        core.route(&worker.id, WorkerFrame::Chunk {
            id: lease.id.clone(), data: STANDARD.encode(body) }).await;
        core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
    }

    /// A backend that answers 503 failed the job, even though the worker
    /// ended it with End: a strike and a hang failure, never a success, and
    /// BAD_STRIKES of them suspend the worker.
    #[tokio::test]
    async fn headers_503_then_end_is_a_strike() {
        let core = fixture("strike-http-503");
        let worker = attach_worker(&core, "alice", "w1");
        for round in 1..=BAD_STRIKES {
            let lease = lease_for(&core, &worker);
            answer(&core, &worker, &lease, 503, r#"{"error":"loading"}"#).await;
            assert_eq!(strikes(&worker), round, "a 503 is a strike");
            assert_eq!(worker.hang_failures.load(Ordering::Relaxed), round);
        }
        assert!(suspended(&worker), "{BAD_STRIKES} failed answers suspend the worker");
    }

    /// A plain 500 may be the request's fault (llama-server's answer to a
    /// bad chat template), so a worker that gives one is not struck,
    /// however many arrive. As on main, the backend answered for itself,
    /// so it counts as a real answer and resets the run of failures.
    #[tokio::test]
    async fn a_plain_500_with_nobody_else_to_ask_is_no_strike() {
        let core = fixture("strike-http-500");
        let worker = attach_worker(&core, "alice", "w1");
        core.note_failure(&worker, "earlier");
        for _ in 0..(BAD_STRIKES * 2) {
            let lease = lease_for(&core, &worker);
            answer(&core, &worker, &lease, 500, r#"{"error":"internal"}"#).await;
            for _ in 0..100 {
                if core.lock().jobs.is_empty() { break; }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
        assert_eq!(strikes(&worker), 0, "no new strike; a real answer resets the run, as on main");
        assert_eq!(worker.hang_failures.load(Ordering::Relaxed), 0);
        assert!(!suspended(&worker));
    }

    /// A plain 400 is the caller's fault: the backend answered correctly,
    /// so no strike, however many arrive.
    #[tokio::test]
    async fn a_client_400_never_strikes() {
        let core = fixture("strike-http-400");
        let worker = attach_worker(&core, "alice", "w1");
        let too_long = r#"{"error":{"type":"invalid_request_error","message":"the request exceeds the available context size"}}"#;
        for _ in 0..20 {
            let lease = lease_for(&core, &worker);
            answer(&core, &worker, &lease, 400, too_long).await;
        }
        assert_eq!(strikes(&worker), 0);
        assert_eq!(worker.hang_failures.load(Ordering::Relaxed), 0);
        assert!(!suspended(&worker));
    }
}

#[cfg(test)]
mod client_gone_tests {
    use super::*;
    use super::stats_features_tests::{chat_session, fixture};

    /// Attach a one-slot worker and keep its command receiver, so a test
    /// can see the Cancel frames the hub sends it.
    fn worker_with_rx(core: &Arc<RelayCore>, name: &str)
        -> (Arc<WorkerState>, mpsc::UnboundedReceiver<ServerFrame>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            name.to_string(), "alice".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        (worker, rx)
    }

    fn lease_on(core: &Arc<RelayCore>, worker: &Arc<WorkerState>, session: Arc<Session>)
        -> Arc<Lease> {
        let mut c = core.lock();
        core.lease_locked(session, worker, Allocation::None, None, &mut c, None)
    }

    fn cancels(rx: &mut mpsc::UnboundedReceiver<ServerFrame>, lease: &Lease) -> usize {
        let mut count = 0;
        while let Ok(frame) = rx.try_recv() {
            if matches!(frame, ServerFrame::Cancel { ref id } if *id == lease.id) {
                count += 1;
            }
        }
        count
    }

    async fn stream_chunk(core: &Arc<RelayCore>, worker: &WorkerState, lease: &Lease) {
        core.route(&worker.id, WorkerFrame::Chunk {
            id: lease.id.clone(), data: STANDARD.encode(b"data: x\n\n") }).await;
    }

    /// A client that stops reading fills its channel, and forward() finds
    /// no room. The worker must be told to stop: before, forward() only marked
    /// the lease abandoned, which turned every later abandon() into a no-op
    /// and left the slot held until the backend finished (or forever, if
    /// it then hung).
    #[tokio::test(start_paused = true)]
    async fn a_client_that_stops_reading_cancels_the_job() {
        let core = fixture("client-gone-slow");
        let (worker, mut cmd) = worker_with_rx(&core, "w1");
        let (session, _rx_never_read) = chat_session(false);
        let lease = lease_on(&core, &worker, session);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        // Headers plus CHANNEL_CAPACITY chunks: one more than the channel holds.
        for _ in 0..CHANNEL_CAPACITY {
            stream_chunk(&core, &worker, &lease).await;
        }
        assert!(!lease.abandoned.load(Ordering::Relaxed), "a short pause is allowed, as on main");
        tokio::time::sleep(CLIENT_GRACE + Duration::from_secs(1)).await;
        assert!(lease.abandoned.load(Ordering::Relaxed), "the stuck client gives the lease up");
        assert_eq!(cancels(&mut cmd, &lease), 1, "the worker is told to stop");
        assert_eq!(worker.failures.load(Ordering::Relaxed), 0,
            "a slow client is not the worker's fault");
        core.route(&worker.id, WorkerFrame::Cancelled { id: lease.id.clone() }).await;
        assert!(!core.lock().jobs.contains_key(&lease.id), "the slot is free again");
    }

    /// Read everything a client's channel still delivers and return the
    /// last item and how many came. A channel that goes quiet for 30
    /// seconds while its sender is still alive is a stream that would hang.
    async fn drain(rx: &mut mpsc::Receiver<Downstream>) -> (Downstream, usize) {
        let mut items = 0;
        loop {
            let item = tokio::time::timeout(Duration::from_secs(30), rx.recv()).await
                .expect("the stream ends instead of hanging").expect("the channel is open");
            items += 1;
            if !matches!(item, Downstream::Headers { .. } | Downstream::Chunk(_)) {
                return (item, items);
            }
        }
    }

    /// A client that fell so far behind that its job was cancelled must
    /// still see its answer end once it reads again. Before, nothing
    /// terminal was ever sent: the cancelled lease forwards nothing more,
    /// and the stream's guard keeps the sender alive, so the client read
    /// the 64 buffered items and then waited forever.
    #[tokio::test(start_paused = true)]
    async fn a_client_that_fell_behind_sees_its_answer_fail() {
        let core = fixture("client-gone-slow-ends");
        let (worker, _cmd) = worker_with_rx(&core, "w1");
        let (session, mut rx) = chat_session(false);
        let lease = lease_on(&core, &worker, session);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        for _ in 0..CHANNEL_CAPACITY {
            stream_chunk(&core, &worker, &lease).await;
        }
        tokio::time::sleep(CLIENT_GRACE + Duration::from_secs(1)).await;
        assert!(lease.abandoned.load(Ordering::Relaxed), "the stuck client gives the lease up");
        core.route(&worker.id, WorkerFrame::Cancelled { id: lease.id.clone() }).await;
        let (last, items) = drain(&mut rx).await;
        assert!(matches!(last, Downstream::Failed(_)), "the answer ends as failed");
        assert_eq!(items, CHANNEL_CAPACITY + 1, "what was buffered, then the failure");
    }

    /// A client that pauses reading for a moment still gets its whole
    /// answer, in order. Main waited up to 2 seconds for room; the branch
    /// once cut the answer off the moment the 64-item channel was full.
    #[tokio::test(start_paused = true)]
    async fn a_client_that_pauses_reading_still_gets_the_whole_answer() {
        let core = fixture("client-pause");
        let (worker, mut cmd) = worker_with_rx(&core, "w1");
        let (session, mut rx) = chat_session(false);
        let lease = lease_on(&core, &worker, session);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        for n in 0..200 {
            core.route(&worker.id, WorkerFrame::Chunk {
                id: lease.id.clone(), data: STANDARD.encode(format!("data: {n}\n\n")) }).await;
        }
        core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
        // The client reads nothing for a second, then catches up.
        tokio::time::sleep(Duration::from_secs(1)).await;
        assert!(!lease.abandoned.load(Ordering::Relaxed), "not given up");
        assert!(matches!(rx.recv().await, Some(Downstream::Headers { status: 200, .. })));
        for n in 0..200 {
            match rx.recv().await {
                Some(Downstream::Chunk(bytes)) =>
                    assert_eq!(bytes, format!("data: {n}\n\n").into_bytes(), "in order"),
                _ => panic!("chunk {n} missing"),
            }
        }
        assert!(matches!(rx.recv().await, Some(Downstream::End)), "a clean End");
        assert_eq!(cancels(&mut cmd, &lease), 0, "the worker was not told to stop");
    }

    /// A terminal item that finds the channel full waits for the client
    /// however long it takes to read. Before, it gave up after 2 seconds,
    /// and a client that caught up later never got its End.
    #[tokio::test(start_paused = true)]
    async fn a_full_channel_gets_the_end_after_a_long_pause() {
        let core = fixture("client-gone-end-late");
        let (worker, _cmd) = worker_with_rx(&core, "w1");
        let (session, mut rx) = chat_session(false);
        let lease = lease_on(&core, &worker, session);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        for _ in 1..CHANNEL_CAPACITY {
            stream_chunk(&core, &worker, &lease).await;
        }
        core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
        tokio::time::sleep(Duration::from_secs(10)).await;
        let (last, items) = drain(&mut rx).await;
        assert!(matches!(last, Downstream::End), "the client gets a clean End");
        assert_eq!(items, CHANNEL_CAPACITY + 1, "nothing was dropped");
    }

    /// A client that stops reading must not stall its worker's frame loop.
    /// Before, forward() waited up to 2s per chunk for room in the client's
    /// channel, and every other frame from that worker waited behind it.
    #[tokio::test]
    async fn a_full_client_channel_does_not_stall_the_worker_loop() {
        let core = fixture("client-gone-no-stall");
        let (worker, mut cmd) = worker_with_rx(&core, "w1");
        let (session, _rx_never_read) = chat_session(true);
        let lease = lease_on(&core, &worker, session);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        // Headers plus CHANNEL_CAPACITY - 1 chunks fill the channel.
        for _ in 1..CHANNEL_CAPACITY {
            stream_chunk(&core, &worker, &lease).await;
        }
        assert!(!lease.abandoned.load(Ordering::Relaxed), "a full channel is not a stall yet");
        let started = Instant::now();
        stream_chunk(&core, &worker, &lease).await;
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_millis(500), "the chunk blocked the loop for {elapsed:?}");
        tokio::time::sleep(CLIENT_GRACE + Duration::from_millis(500)).await;
        assert!(lease.abandoned.load(Ordering::Relaxed), "the stuck client gives the lease up");
        assert_eq!(cancels(&mut cmd, &lease), 1, "the worker is told to stop");
    }

    /// A slow client whose channel is full when the job ends still gets
    /// the End once it catches up: the terminal item waits for room off
    /// the worker's frame loop.
    #[tokio::test]
    async fn a_full_channel_still_gets_the_end_off_the_loop() {
        let core = fixture("client-gone-end-full");
        let (worker, _cmd) = worker_with_rx(&core, "w1");
        let (session, mut rx) = chat_session(false);
        let lease = lease_on(&core, &worker, session);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        for _ in 1..CHANNEL_CAPACITY {
            stream_chunk(&core, &worker, &lease).await;
        }
        let started = Instant::now();
        core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
        assert!(started.elapsed() < Duration::from_millis(500), "End blocked the loop");
        let mut items = 0;
        let last = loop {
            let item = tokio::time::timeout(Duration::from_secs(1), rx.recv()).await
                .expect("the channel keeps delivering").expect("the channel is open");
            items += 1;
            if !matches!(item, Downstream::Headers { .. } | Downstream::Chunk(_)) {
                break item;
            }
        };
        assert!(matches!(last, Downstream::End), "the client gets a clean End");
        assert_eq!(items, CHANNEL_CAPACITY + 1, "nothing was dropped");
    }

    /// The opt-in relay_stats event is sent the same way: it never waits
    /// on a client that is not reading.
    #[tokio::test]
    async fn a_relay_stats_event_does_not_stall_the_worker_loop() {
        let core = fixture("client-gone-stats-no-stall");
        let (worker, _cmd) = worker_with_rx(&core, "w1");
        let (session, _rx_never_read) = chat_session(true);
        let lease = lease_on(&core, &worker, session);
        lease.streaming.store(true, Ordering::Relaxed);
        for _ in 0..CHANNEL_CAPACITY {
            lease.session.tx.try_send(Downstream::Chunk(b"data: x\n\n".to_vec())).unwrap();
        }
        let started = Instant::now();
        core.route(&worker.id, WorkerFrame::Stats {
            id: lease.id.clone(), tokens: 10, seconds: 1.0,
            prompt_tokens: None, cached_tokens: None, ttft_secs: None }).await;
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_millis(500), "Stats blocked the loop for {elapsed:?}");
    }

    /// A client that is gone (its receiver dropped) is noticed at the next
    /// content frame, even if nothing else cancelled the job.
    #[tokio::test]
    async fn a_closed_client_channel_cancels_the_job() {
        let core = fixture("client-gone-closed");
        let (worker, mut cmd) = worker_with_rx(&core, "w1");
        let (session, rx) = chat_session(false);
        let lease = lease_on(&core, &worker, session);
        drop(rx);
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        stream_chunk(&core, &worker, &lease).await;
        assert_eq!(cancels(&mut cmd, &lease), 1, "the worker is told to stop");
        stream_chunk(&core, &worker, &lease).await;
        assert_eq!(cancels(&mut cmd, &lease), 0, "and only once");
    }

    /// A client that leaves while a failover is finding a replacement must
    /// not get one: before, the replacement was reserved and sent the job
    /// anyway, and generated for nobody until the reaper (315s).
    #[tokio::test]
    async fn a_failover_for_a_departed_client_sends_no_job() {
        let core = fixture("client-gone-failover");
        let (w1, mut cmd1) = worker_with_rx(&core, "w1");
        let (_w2, mut cmd2) = worker_with_rx(&core, "w2");
        let (session, rx) = chat_session(false);
        let lease = lease_on(&core, &w1, session);
        // The client leaves before the failover hands over.
        drop(rx);
        // w1 acknowledges the failover's Cancel, as a live worker does.
        let acker = {
            let core = core.clone();
            let w1_id = w1.id.clone();
            tokio::spawn(async move {
                while let Some(frame) = cmd1.recv().await {
                    if let ServerFrame::Cancel { id } = frame {
                        core.route(&w1_id, WorkerFrame::Cancelled { id }).await;
                    }
                }
            })
        };
        core.failover(&lease, "timeout", "The worker did not respond in time.").await;
        acker.abort();
        let jobs: Vec<String> = std::iter::from_fn(|| cmd2.try_recv().ok())
            .filter_map(|frame| match frame {
                ServerFrame::Job { id, .. } => Some(id),
                _ => None,
            })
            .collect();
        assert!(jobs.is_empty(), "the replacement is not sent the job: {jobs:?}");
        assert!(core.lock().jobs.is_empty(), "no slot is held for the departed client");
    }

    /// P6: a client that leaves during prefill (nothing sent back yet) has
    /// its job cancelled. If the worker is slow to acknowledge and the
    /// reaper runs first, the reaper must neither strike the worker nor
    /// reissue the request on another one: the abandon was the client's
    /// doing, and a reissue would burn a second GPU for nobody.
    #[tokio::test]
    async fn the_reaper_does_not_reissue_or_strike_after_the_client_left() {
        let core = fixture("client-gone-reap");
        let (w1, mut cmd1) = worker_with_rx(&core, "w1");
        let (_w2, mut cmd2) = worker_with_rx(&core, "w2");
        let (session, rx) = chat_session(false);
        let lease = lease_on(&core, &w1, session.clone());
        let attempts = session.attempts.load(Ordering::Relaxed);
        drop(rx);
        core.client_gone(&session);
        assert_eq!(cancels(&mut cmd1, &lease), 1, "the worker is told to stop");
        // w1 has not acknowledged yet; the reaper sees a silent lease.
        core.reap(Duration::ZERO, LEASE_MAX).await;
        let jobs: Vec<String> = std::iter::from_fn(|| cmd2.try_recv().ok())
            .filter_map(|frame| match frame {
                ServerFrame::Job { id, .. } => Some(id),
                _ => None,
            })
            .collect();
        assert!(jobs.is_empty(), "no reissue for a departed client: {jobs:?}");
        assert_eq!(w1.failures.load(Ordering::Relaxed), 0, "a client leaving is no strike");
        assert_eq!(session.attempts.load(Ordering::Relaxed), attempts, "no failover attempt is made");
        assert_eq!(cancels(&mut cmd1, &lease), 0, "the Cancel is not sent twice");
    }

    /// A reissued attempt gets the same dispatch bookkeeping as a first
    /// attempt: its warm score (the dashboard's "routed warm" cache stat)
    /// and the replacement worker's least-recently-dispatched stamp. Before,
    /// the reissue sent a bare Job frame, so a warm replacement counted as
    /// cold and kept ranking as if it had not just been used.
    #[tokio::test]
    async fn a_failover_replacement_is_dispatched_like_a_first_attempt() {
        let core = fixture("failover-dispatch");
        let (w1, mut cmd1) = worker_with_rx(&core, "w1");
        let (w2, mut cmd2) = worker_with_rx(&core, "w2");
        let messages = vec![serde_json::json!({"role": "user", "content": "hello"})];
        *w2.record.lock().unwrap() = Some(WorkerRecord::new(
            (Some("alice".to_string()), "m".to_string()), messages.clone(), None, 0.0));
        let (session, mut rx) = Session::with_pin(
            None, Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"messages": messages}), JobKind::Chat, false);
        let lease = lease_on(&core, &w1, session);
        let acker = {
            let core = core.clone();
            let w1_id = w1.id.clone();
            tokio::spawn(async move {
                while let Some(frame) = cmd1.recv().await {
                    if let ServerFrame::Cancel { id } = frame {
                        core.route(&w1_id, WorkerFrame::Cancelled { id }).await;
                    }
                }
            })
        };
        core.failover(&lease, "timeout", "The worker did not respond in time.").await;
        acker.abort();
        let replacement = std::iter::from_fn(|| rx.try_recv().ok())
            .find_map(|item| match item {
                Downstream::Moved(next) => Some(next),
                _ => None,
            })
            .expect("the caller is handed the replacement lease");
        assert_eq!(replacement.worker, w2.id);
        assert!(std::iter::from_fn(|| cmd2.try_recv().ok())
            .any(|frame| matches!(frame, ServerFrame::Job { ref id, .. } if *id == replacement.id)),
            "the replacement worker is sent the job");
        assert_eq!(replacement.warm_score.load(Ordering::Relaxed), 1,
            "the replacement's warm score is measured");
        let dispatched = w2.record.lock().unwrap().as_ref().map(|r| r.dispatched);
        assert!(dispatched.is_some_and(|at| at > 0.0),
            "the replacement worker is stamped as just dispatched: {dispatched:?}");
    }

    /// Owner recall (kill) reissues a borrowed job on another worker. The
    /// caller is handed the replacement lease, the replacement is
    /// dispatched like a first attempt, and a client that then leaves
    /// cancels the replacement, not only the recalled job.
    #[tokio::test]
    async fn a_client_leaving_after_owner_recall_cancels_the_replacement() {
        let core = fixture("client-gone-recall");
        let (bob_tx, mut bob_cmd) = mpsc::unbounded_channel();
        let bob = core.attach(WorkerState::new(
            "bob-w".to_string(), "bob".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), bob_tx)).unwrap();
        let (other, mut other_cmd) = worker_with_rx(&core, "other-w");
        let messages = vec![serde_json::json!({"role": "user", "content": "hello"})];
        *other.record.lock().unwrap() = Some(WorkerRecord::new(
            (Some("alice".to_string()), "m".to_string()), messages.clone(), None, 0.0));
        let (session, mut rx) = Session::with_pin(
            None, Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"messages": messages}), JobKind::Chat, false);
        // alice's borrowed job holds bob's only slot.
        let borrowed = lease_on(&core, &bob, session.clone());
        let acker = {
            let core = core.clone();
            let bob_id = bob.id.clone();
            tokio::spawn(async move {
                while let Some(frame) = bob_cmd.recv().await {
                    if let ServerFrame::Cancel { id } = frame {
                        core.route(&bob_id, WorkerFrame::Cancelled { id }).await;
                    }
                }
            })
        };
        core.kill(&borrowed).await.expect("the recalled job is reissued")
            .await.expect("reissue task");
        acker.abort();
        let replacement = std::iter::from_fn(|| rx.try_recv().ok())
            .find_map(|item| match item {
                Downstream::Moved(next) => Some(next),
                _ => None,
            })
            .expect("the caller is handed the replacement lease");
        assert_eq!(replacement.worker, other.id, "the job moves off the recalled machine");
        assert!(std::iter::from_fn(|| other_cmd.try_recv().ok())
            .any(|frame| matches!(frame, ServerFrame::Job { ref id, .. } if *id == replacement.id)),
            "the replacement worker is sent the job");
        assert_eq!(replacement.warm_score.load(Ordering::Relaxed), 1,
            "the replacement's warm score is measured");

        // The client leaves (the api layer's guard calls client_gone).
        core.client_gone(&session);
        assert_eq!(cancels(&mut other_cmd, &replacement), 1,
            "the replacement worker is told to stop");
        assert_eq!(other.failures.load(Ordering::Relaxed), 0,
            "a client leaving is not the worker's fault");
    }

    /// Two owner recalls of the same borrowed job, at once, cancel and
    /// reissue it once. Before, the victim was only flagged after the core
    /// lock was released, so two preemptors could both pick it: two
    /// Cancels, and the one request reissued onto two workers.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_recalls_of_one_job_cancel_and_reissue_it_once() {
        let core = fixture("double-recall");
        let (bob_tx, mut bob_cmd) = mpsc::unbounded_channel();
        let bob = core.attach(WorkerState::new(
            "bob-w".to_string(), "bob".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), bob_tx)).unwrap();
        // Room for two reissues, so a double reissue would show.
        let (other_tx, _other_cmd) = mpsc::unbounded_channel();
        let other = core.attach(WorkerState::new(
            "other-w".to_string(), "alice".to_string(), 2,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), other_tx)).unwrap();
        let (session, mut rx) = chat_session(false);
        let borrowed = lease_on(&core, &bob, session.clone());
        let cancels_seen = Arc::new(AtomicUsize::new(0));
        let acker = {
            let core = core.clone();
            let bob_id = bob.id.clone();
            let cancels_seen = cancels_seen.clone();
            tokio::spawn(async move {
                while let Some(frame) = bob_cmd.recv().await {
                    if let ServerFrame::Cancel { id } = frame {
                        cancels_seen.fetch_add(1, Ordering::Relaxed);
                        core.route(&bob_id, WorkerFrame::Cancelled { id }).await;
                    }
                }
            })
        };
        let recall = |core: Arc<RelayCore>, lease: Arc<Lease>| tokio::spawn(async move {
            if let Some(reissue) = core.kill(&lease).await {
                reissue.await.expect("reissue task");
            }
        });
        let (first, second) = tokio::join!(
            recall(core.clone(), borrowed.clone()),
            recall(core.clone(), borrowed.clone()));
        first.expect("first recall");
        second.expect("second recall");
        acker.abort();
        assert_eq!(cancels_seen.load(Ordering::Relaxed), 1, "the victim is cancelled once");
        let moved = std::iter::from_fn(|| rx.try_recv().ok())
            .filter(|item| matches!(item, Downstream::Moved(_)))
            .count();
        assert_eq!(moved, 1, "the caller is moved once");
        assert_eq!(core.lock().counters.reissued, 1, "the request is reissued once");
        assert_eq!(other.busy(), 1, "the request runs on one worker, not two");
    }
}

#[cfg(test)]
mod reaper_tests {
    use super::*;
    use super::stats_features_tests::{chat_session, fixture};

    const IDLE: Duration = Duration::from_millis(200);

    fn worker_with_rx(core: &Arc<RelayCore>)
        -> (Arc<WorkerState>, mpsc::UnboundedReceiver<ServerFrame>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            "w1".to_string(), "alice".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        (worker, rx)
    }

    /// A lease on `worker` that has sent its headers and one content chunk,
    /// so the client has seen bytes and the lease can no longer fail over.
    async fn streaming_lease(core: &Arc<RelayCore>, worker: &Arc<WorkerState>)
        -> (Arc<Lease>, mpsc::Receiver<Downstream>) {
        let (session, rx) = chat_session(false);
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, worker, Allocation::None, None, &mut c, None)
        };
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        chunk(core, worker, &lease).await;
        (lease, rx)
    }

    async fn chunk(core: &Arc<RelayCore>, worker: &WorkerState, lease: &Lease) {
        core.route(&worker.id, WorkerFrame::Chunk {
            id: lease.id.clone(), data: STANDARD.encode(b"data: x\n\n") }).await;
    }

    fn failed(rx: &mut mpsc::Receiver<Downstream>) -> Option<RelayError> {
        std::iter::from_fn(|| rx.try_recv().ok()).find_map(|item| match item {
            Downstream::Failed(err) => Some(err),
            _ => None,
        })
    }

    /// A long answer that keeps streaming outlives the idle limit: the
    /// reaper measures silence, not total age. Before, a healthy job was
    /// cut off once it had run for LEASE_REAP, however busy it was.
    #[tokio::test]
    async fn a_lease_that_keeps_streaming_is_not_reaped() {
        let core = fixture("reap-streaming");
        let (worker, _cmd) = worker_with_rx(&core);
        let (lease, mut rx) = streaming_lease(&core, &worker).await;
        for _ in 0..12 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            chunk(&core, &worker, &lease).await;
            core.reap(IDLE, LEASE_MAX).await;
        }
        assert!(lease.started.elapsed() > IDLE * 2, "the job ran well past the idle limit");
        assert!(core.lock().jobs.contains_key(&lease.id), "the streaming job is kept");
        assert!(!lease.abandoned.load(Ordering::Relaxed));
        assert!(failed(&mut rx).is_none(), "the client gets no error");
    }

    /// A worker that goes silent mid-answer is reaped once it has been
    /// quiet for the idle limit: the client gets a 504, the worker a Cancel.
    #[tokio::test]
    async fn a_silent_lease_is_reaped() {
        let core = fixture("reap-silent");
        let (worker, mut cmd) = worker_with_rx(&core);
        let (lease, mut rx) = streaming_lease(&core, &worker).await;
        core.reap(IDLE, LEASE_MAX).await;
        assert!(!lease.abandoned.load(Ordering::Relaxed), "not silent long enough yet");
        tokio::time::sleep(IDLE + Duration::from_millis(100)).await;
        core.reap(IDLE, LEASE_MAX).await;
        assert!(lease.abandoned.load(Ordering::Relaxed), "the silent job is given up");
        assert_eq!(failed(&mut rx).map(|err| err.status), Some(504));
        let cancelled = std::iter::from_fn(|| cmd.try_recv().ok())
            .any(|frame| matches!(frame, ServerFrame::Cancel { ref id } if *id == lease.id));
        assert!(cancelled, "the worker is told to stop");
        core.route(&worker.id, WorkerFrame::Cancelled { id: lease.id.clone() }).await;
        assert!(!core.lock().jobs.contains_key(&lease.id), "the slot is free again");
    }

    /// A job that never stops streaming is still reaped at the age cap.
    #[tokio::test]
    async fn a_lease_past_the_age_cap_is_reaped_even_while_streaming() {
        let core = fixture("reap-age");
        let (worker, _cmd) = worker_with_rx(&core);
        let (lease, mut rx) = streaming_lease(&core, &worker).await;
        tokio::time::sleep(Duration::from_millis(60)).await;
        chunk(&core, &worker, &lease).await;
        core.reap(LEASE_REAP, Duration::from_millis(50)).await;
        assert!(lease.abandoned.load(Ordering::Relaxed), "the endless job is given up");
        assert_eq!(failed(&mut rx).map(|err| err.status), Some(504));
    }
}

#[cfg(test)]
mod probe_tests {
    use super::*;
    use super::stats_features_tests::fixture;

    /// A worker serving model "m" whose command channel the test can read.
    fn worker_with_rx(core: &Arc<RelayCore>) -> (Arc<WorkerState>, mpsc::UnboundedReceiver<ServerFrame>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            "w1".to_string(), "alice".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        (worker, rx)
    }

    /// The id of the next probe job the hub sends the worker.
    async fn next_probe(cmd: &mut mpsc::UnboundedReceiver<ServerFrame>) -> Option<String> {
        loop {
            match tokio::time::timeout(Duration::from_secs(1), cmd.recv()).await {
                Ok(Some(ServerFrame::Job { id, .. })) => return Some(id),
                Ok(Some(_)) => {}
                _ => return None,
            }
        }
    }

    /// The id of the next probe job, waiting as long as it takes.
    async fn next_probe_after(cmd: &mut mpsc::UnboundedReceiver<ServerFrame>) -> Option<String> {
        while let Some(frame) = cmd.recv().await {
            if let ServerFrame::Job { id, .. } = frame {
                return Some(id);
            }
        }
        None
    }

    /// The worker answers a probe with `status` and `body`, then End.
    async fn answer(core: &Arc<RelayCore>, worker: &WorkerState, id: &str, status: u16, body: &str) {
        core.route(&worker.id, WorkerFrame::Headers {
            id: id.to_string(), status, content_type: "application/json".to_string() }).await;
        if !body.is_empty() {
            core.route(&worker.id, WorkerFrame::Chunk {
                id: id.to_string(), data: STANDARD.encode(body) }).await;
        }
        core.route(&worker.id, WorkerFrame::End { id: id.to_string() }).await;
    }

    fn vision(worker: &WorkerState) -> Option<bool> {
        worker.vision.lock().unwrap().get("m").copied()
    }

    /// The live OOM worker answered every request with a 400 naming a CUDA
    /// out-of-memory. Its probe must not record "no vision": that answer
    /// says nothing about the model, and recording it locked image requests
    /// out of the machine after it recovered.
    #[tokio::test]
    async fn a_probe_the_backend_could_not_answer_records_nothing() {
        let oom = r#"{"error":{"type":"invalid_request_error","message":"cudaMemGetInfo: out of memory"}}"#;
        for (status, body) in [(503, "loading model"), (500, ""), (429, ""), (400, oom)] {
            let core = fixture(&format!("probe-unknown-{status}"));
            let (worker, mut cmd) = worker_with_rx(&core);
            core.discover_vision(&worker, false);
            let id = next_probe(&mut cmd).await.expect("a probe is sent");
            answer(&core, &worker, &id, status, body).await;
            assert_eq!(vision(&worker), None, "a {status} probe answer leaves the model unknown");
            assert!(!core.lock().jobs.contains_key(&id), "the probe's slot is free again");

            core.discover_vision(&worker, false);
            assert!(next_probe(&mut cmd).await.is_some(), "an unknown model is probed again");
        }
    }

    /// A probe is the hub's own request, so its answer never judges the
    /// worker: a text-only model's clean 400 and an OOM 400 both leave the
    /// strike count alone (a 2xx does not clear it either).
    #[tokio::test]
    async fn a_probe_answer_never_strikes_or_clears_strikes() {
        let oom = r#"{"error":{"type":"invalid_request_error","message":"cudaMemGetInfo: out of memory"}}"#;
        let text_only = r#"{"error":{"type":"invalid_request_error","message":"model does not support image inputs"}}"#;
        for (status, body) in [(400, text_only), (400, oom), (500, ""), (200, "{}")] {
            let core = fixture(&format!("probe-strike-{status}-{}", body.len()));
            let (worker, mut cmd) = worker_with_rx(&core);
            core.note_failure(&worker, "test");
            core.discover_vision(&worker, false);
            let id = next_probe(&mut cmd).await.expect("a probe is sent");
            answer(&core, &worker, &id, status, body).await;
            assert_eq!(worker.failures.load(Ordering::Relaxed), 1, "{status} {body}");
            assert_eq!(worker.hang_failures.load(Ordering::Relaxed), 0, "{status} {body}");
        }
    }

    /// A 503 while the model loads, then the backend's real answer.
    #[tokio::test]
    async fn a_retried_probe_records_the_real_answer() {
        let core = fixture("probe-retry");
        let (worker, mut cmd) = worker_with_rx(&core);
        core.discover_vision(&worker, false);
        let id = next_probe(&mut cmd).await.unwrap();
        answer(&core, &worker, &id, 503, "").await;
        assert_eq!(vision(&worker), None);

        core.discover_vision(&worker, false);
        let id = next_probe(&mut cmd).await.unwrap();
        answer(&core, &worker, &id, 400,
            r#"{"error":{"message":"this model does not support image inputs"}}"#).await;
        assert_eq!(vision(&worker), Some(false), "a clean 400 means no vision");

        core.discover_vision(&worker, false);
        assert!(next_probe(&mut cmd).await.is_none(), "a known model is not probed again");
    }

    /// Only the statuses a backend uses to refuse a request it cannot
    /// handle mean "no images". A 401 or 403 (a backend whose key is set
    /// wrong) refuses every request, text too, so it says nothing about
    /// vision and must not mark the model text-only.
    #[tokio::test]
    async fn only_a_clean_rejection_records_no_vision() {
        for (status, expected) in [(400, Some(false)), (404, Some(false)), (415, Some(false)),
                                   (422, Some(false)), (401, None), (403, None), (409, None)] {
            let core = fixture(&format!("probe-reject-{status}"));
            let (worker, mut cmd) = worker_with_rx(&core);
            core.discover_vision(&worker, false);
            let id = next_probe(&mut cmd).await.expect("a probe is sent");
            answer(&core, &worker, &id, status, r#"{"error":{"message":"no"}}"#).await;
            assert_eq!(vision(&worker), expected, "a {status} probe answer");
            assert!(!core.lock().jobs.contains_key(&id), "the probe's slot is free again");
        }
    }

    /// The finding as it happened: the probe sent at registration gets a
    /// 503 while the backend loads, and the background retry, with no
    /// click and no reconnect, later records the real answer.
    #[tokio::test(start_paused = true)]
    async fn the_vision_retry_recovers_a_probe_that_got_503() {
        let core = fixture("probe-retry-timer");
        let (worker, mut cmd) = worker_with_rx(&core);
        tokio::spawn(core.clone().vision_task());
        core.discover_vision(&worker, false);
        let id = next_probe(&mut cmd).await.expect("registration probes");
        answer(&core, &worker, &id, 503, "loading model").await;
        assert_eq!(vision(&worker), None, "a 503 leaves the model unknown");

        let retry = tokio::time::timeout(VISION_RETRY + Duration::from_secs(1), next_probe_after(&mut cmd));
        let id = retry.await.expect("the retry probes within VISION_RETRY").expect("a probe");
        answer(&core, &worker, &id, 200, r#"{"choices":[]}"#).await;
        assert_eq!(vision(&worker), Some(true), "the retried probe records vision");
    }

    /// A model that never answers its probe (it never fits in memory) is
    /// retried less and less often: 60s, then 120s, 240s, ... Before, it
    /// was probed every minute forever, and on a backend that loads models
    /// on demand each probe evicted the model serving real traffic.
    #[tokio::test(start_paused = true)]
    async fn the_vision_retry_backs_off_for_a_model_that_never_answers() {
        let core = fixture("probe-backoff");
        let (worker, mut cmd) = worker_with_rx(&core);
        tokio::spawn(core.clone().vision_task());
        core.discover_vision(&worker, false);
        let started = tokio::time::Instant::now();
        let mut sent = Vec::new();
        while started.elapsed() < Duration::from_secs(15 * 60) {
            let left = Duration::from_secs(15 * 60).saturating_sub(started.elapsed());
            let Ok(Some(id)) = tokio::time::timeout(left, next_probe_after(&mut cmd)).await
                else { break };
            sent.push(started.elapsed().as_secs());
            answer(&core, &worker, &id, 503, "loading model").await;
        }
        // Registration at 0, then retries near 60, 180, 420 and 900 seconds.
        assert!(sent.len() <= 5, "probes at {sent:?}");
        assert!(sent.len() >= 4, "it is still retried: {sent:?}");
        assert_eq!(vision(&worker), None);
    }

    /// The background retry leaves a worker with jobs running alone.
    #[tokio::test(start_paused = true)]
    async fn the_vision_retry_skips_a_busy_worker() {
        let core = fixture("probe-busy");
        let (worker, mut cmd) = worker_with_rx(&core);
        worker.job_count.fetch_add(1, Ordering::Relaxed);
        tokio::spawn(core.clone().vision_task());
        let probe = tokio::time::timeout(VISION_RETRY * 3, next_probe_after(&mut cmd)).await;
        assert!(probe.is_err(), "no probe while the worker is busy");
        worker.job_count.fetch_sub(1, Ordering::Relaxed);
        let probe = tokio::time::timeout(VISION_RETRY * 2, next_probe_after(&mut cmd)).await;
        assert!(matches!(probe, Ok(Some(_))), "probed once it is idle");
    }

    /// A probe that ends with no answer (an Error frame, or its lease
    /// dropped by the reaper) leaves the model unknown and free to probe.
    #[tokio::test]
    async fn a_probe_with_no_answer_can_be_asked_again() {
        let core = fixture("probe-no-answer");
        let (worker, mut cmd) = worker_with_rx(&core);
        core.discover_vision(&worker, false);
        let id = next_probe(&mut cmd).await.unwrap();
        core.route(&worker.id, WorkerFrame::Error { id: id.clone(), reason: None, reply: None }).await;
        assert_eq!(vision(&worker), None);

        core.discover_vision(&worker, false);
        let id = next_probe(&mut cmd).await.expect("probed again after an Error frame");
        let lease = core.lock().jobs.get(&id).cloned().unwrap();
        core.abandon(&lease);
        core.route(&worker.id, WorkerFrame::Cancelled { id: id.clone() }).await;
        assert!(!core.lock().jobs.contains_key(&id), "the probe's slot is free again");
        core.discover_vision(&worker, false);
        assert!(next_probe(&mut cmd).await.is_some(), "probed again after the lease was dropped");
        assert_eq!(vision(&worker), None);
    }

    /// A backend that never answers the probe: at PROBE the drain loop
    /// frees the slot, records nothing, and the model can be probed again.
    #[tokio::test(start_paused = true)]
    async fn a_probe_that_times_out_can_be_asked_again() {
        let core = fixture("probe-timeout");
        let (worker, mut cmd) = worker_with_rx(&core);
        core.discover_vision(&worker, false);
        let id = next_probe(&mut cmd).await.unwrap();
        tokio::time::sleep(PROBE + Duration::from_secs(1)).await;
        assert!(!core.lock().jobs.contains_key(&id), "the timed-out probe's slot is free");
        assert_eq!(vision(&worker), None);
        core.discover_vision(&worker, false);
        assert!(next_probe(&mut cmd).await.is_some(), "probed again after the timeout");
    }

    /// W8: every advertised model got its own probe at once, so a worker
    /// with 20 pulled models drew 20 image chats on each reconnect, and
    /// the backend swapped models in and out of VRAM while real requests
    /// waited. Probes now run a few at a time.
    #[tokio::test]
    async fn vision_probes_run_a_few_at_a_time() {
        let core = fixture("probe-few");
        let models: Vec<String> = (0..6).map(|n| format!("m{n}")).collect();
        let (tx, mut cmd) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            "w1".to_string(), "alice".to_string(), 1,
            models.clone(), HashMap::new(), HashMap::new(), tx)).unwrap();
        core.discover_vision(&worker, false);
        let mut sent = Vec::new();
        while let Some(id) = next_probe(&mut cmd).await {
            sent.push(id);
        }
        assert_eq!(sent.len(), VISION_PROBES_AT_ONCE, "only a few probes are in flight");

        let mut answered = 0;
        while let Some(id) = sent.pop() {
            answer(&core, &worker, &id, 200, r#"{"choices":[]}"#).await;
            answered += 1;
            if let Some(next) = next_probe(&mut cmd).await {
                sent.push(next);
            }
        }
        assert_eq!(answered, models.len(), "every model is probed in the end");
        let known = worker.vision.lock().unwrap().len();
        assert_eq!(known, models.len());
    }

    #[tokio::test]
    async fn a_probe_answered_200_records_vision() {
        let core = fixture("probe-200");
        let (worker, mut cmd) = worker_with_rx(&core);
        core.discover_vision(&worker, false);
        let id = next_probe(&mut cmd).await.unwrap();
        answer(&core, &worker, &id, 200, r#"{"choices":[]}"#).await;
        assert_eq!(vision(&worker), Some(true));
        assert!(!core.lock().jobs.contains_key(&id), "the probe's slot is free again");
    }

    /// The background retry probes models with no answer yet, and only them.
    #[tokio::test]
    async fn the_vision_retry_probes_unknown_models_only() {
        let core = fixture("probe-ticker");
        let (worker, mut cmd) = worker_with_rx(&core);
        core.discover_all_vision(false);
        let id = next_probe(&mut cmd).await.expect("an unknown model is probed");
        answer(&core, &worker, &id, 200, "").await;
        assert_eq!(vision(&worker), Some(true));
        core.discover_all_vision(false);
        assert!(next_probe(&mut cmd).await.is_none(), "a known model is left alone");
    }
}

#[cfg(test)]
mod share_tests {
    use super::*;

    #[test]
    fn a_member_at_a_whole_share_is_not_under_it() {
        // Scores 1:2 on 9 slots. In floats this share is 3.0000000000000004.
        let score = 71838178614.55016_f64;
        let share = score / (score + 2.0 * score) * 9.0;
        assert!(!below_share(3, share), "at 3 of a share of 3: {share}");
        assert!(below_share(2, share));
        let share = 2.0 * score / (score + 2.0 * score) * 9.0;
        assert!(!below_share(6, share), "at 6 of a share of 6: {share}");
        assert!(below_share(5, share));
    }
}

#[cfg(test)]
mod queue_tests {
    use super::*;
    use super::stats_features_tests::{attach_worker, chat_session, fixture};

    /// A core whose only worker is already busy, so every new chat
    /// request has to queue.
    async fn busy_core(tag: &str) -> (TestCore, Arc<Lease>) {
        let core = fixture(tag);
        attach_worker(&core, "alice", "w1");
        let (session, _rx) = chat_session(false);
        let busy = core.reserve(session, false, Duration::from_millis(100), None).await.unwrap();
        (core, busy)
    }

    /// Queue `n` requests that would wait a long time, and return once
    /// every one of them is counted as waiting.
    async fn queue_requests(core: &Arc<RelayCore>, n: usize) -> Vec<tokio::task::JoinHandle<()>> {
        let target = core.waiting.load(Ordering::Relaxed) + n;
        let tasks: Vec<_> = (0..n).map(|_| {
            let core = core.clone();
            tokio::spawn(async move {
                let (session, _rx) = chat_session(false);
                let _ = core.reserve(session, false, Duration::from_secs(60), None).await;
            })
        }).collect();
        for _ in 0..1000 {
            if core.waiting.load(Ordering::Relaxed) == target { break; }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(core.waiting.load(Ordering::Relaxed), target, "every request is queued");
        tasks
    }

    /// Drop queued requests the way a client disconnect drops the handler
    /// future, and wait for the drops to finish.
    async fn abort_all(tasks: Vec<tokio::task::JoinHandle<()>>) {
        for task in &tasks { task.abort(); }
        for task in tasks {
            assert!(task.await.unwrap_err().is_cancelled());
        }
    }

    #[tokio::test]
    async fn a_queued_request_dropped_by_its_client_leaves_the_queue() {
        let (core, _busy) = busy_core("queue-drop").await;
        abort_all(queue_requests(&core, 5).await).await;
        assert_eq!(core.waiting.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn many_dropped_requests_do_not_fill_the_queue() {
        let (core, _busy) = busy_core("queue-full").await;
        for _ in 0..3 {
            abort_all(queue_requests(&core, MAX_WAITING / 2 + 1).await).await;
        }
        let (session, _rx) = chat_session(false);
        let err = core.reserve(session, false, Duration::from_millis(20), None).await.unwrap_err();
        assert_eq!(err.code, "workers_busy", "a fresh request waits, it is not refused as queue_full");
        assert_eq!(core.waiting.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_timed_out_request_leaves_the_queue_once() {
        let (core, _busy) = busy_core("queue-timeout").await;
        let (session, _rx) = chat_session(false);
        let err = core.reserve(session, false, Duration::from_millis(20), None).await.unwrap_err();
        assert_eq!(err.code, "workers_busy");
        assert_eq!(core.waiting.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn a_woken_request_leaves_the_queue_once() {
        let (core, busy) = busy_core("queue-wake").await;
        let core2 = core.clone();
        let waiter = tokio::spawn(async move {
            let (session, _rx) = chat_session(false);
            core2.reserve(session, false, Duration::from_secs(5), None).await
        });
        for _ in 0..1000 {
            if core.waiting.load(Ordering::Relaxed) == 1 { break; }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(core.waiting.load(Ordering::Relaxed), 1);
        {
            let mut c = core.lock();
            core.drop_lease(&busy, &mut c);
        }
        waiter.await.unwrap().expect("the freed slot goes to the waiter");
        assert_eq!(core.waiting.load(Ordering::Relaxed), 0);
    }
}

#[cfg(test)]
mod pinned_tests {
    use super::*;
    use super::stats_features_tests::{attach_worker, fixture};

    /// A chat request from alice pinned to `worker`, as the dashboard chat
    /// popup sends it.
    fn pinned_to(worker: &WorkerState) -> Arc<Session> {
        let (session, _rx) = Session::with_pin(
            Some(worker.id.clone()), Some("alice".to_string()), None, 0, "fast".to_string(),
            None, false, "m".to_string(), serde_json::json!({"max_tokens": 100}),
            JobKind::Chat, false);
        session
    }

    /// Fill `worker`'s only slot with a job from `caller`.
    fn occupy(core: &Arc<RelayCore>, worker: &Arc<WorkerState>, caller: &str) -> Arc<Lease> {
        let (session, _rx) = Session::with_pin(
            None, Some(caller.to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), serde_json::json!({"max_tokens": 100}), JobKind::Chat, false);
        let mut c = core.lock();
        core.lease_locked(session, worker, Allocation::None, None, &mut c, None)
    }

    fn jobs_on(core: &Arc<RelayCore>, worker: &WorkerState) -> usize {
        core.lock().jobs.values().filter(|job| job.worker == worker.id).count()
    }

    /// A pinned request whose worker is busy waits for that worker. Before,
    /// it fell through to normal routing and took a free slot elsewhere, so
    /// the dashboard chat popup ran on the wrong machine.
    #[tokio::test]
    async fn a_pinned_request_does_not_spill_to_a_free_network_worker() {
        let core = fixture("pinned-spill-rest");
        let a = attach_worker(&core, "bob", "a");
        let b = attach_worker(&core, "carol", "b");
        occupy(&core, &a, "dave");
        let err = core.reserve(pinned_to(&a), true, Duration::from_millis(50), None)
            .await.unwrap_err();
        assert_eq!(err.code, "workers_busy");
        assert_eq!(jobs_on(&core, &b), 0, "the free worker b was not used");
    }

    /// The same holds when the free worker is the caller's own machine.
    #[tokio::test]
    async fn a_pinned_request_does_not_spill_to_the_callers_own_worker() {
        let core = fixture("pinned-spill-own");
        let a = attach_worker(&core, "bob", "a");
        let b = attach_worker(&core, "alice", "b");
        occupy(&core, &a, "dave");
        let err = core.reserve(pinned_to(&a), true, Duration::from_millis(50), None)
            .await.unwrap_err();
        assert_eq!(err.code, "workers_busy");
        assert_eq!(jobs_on(&core, &b), 0, "alice's own free worker b was not used");
    }

    /// A pinned request never preempts a job on another worker, even one
    /// the caller owns and could recall.
    #[tokio::test]
    async fn a_pinned_request_does_not_preempt_another_worker() {
        let core = fixture("pinned-no-preempt");
        let a = attach_worker(&core, "bob", "a");
        let b = attach_worker(&core, "alice", "b");
        occupy(&core, &a, "dave");
        let borrowed = occupy(&core, &b, "carol");
        let err = core.reserve(pinned_to(&a), true, Duration::from_millis(50), None)
            .await.unwrap_err();
        assert_eq!(err.code, "workers_busy");
        assert!(!borrowed.preempted.load(Ordering::Relaxed), "carol's job on b was left alone");
    }

    /// Once the pinned worker frees its slot, the waiting request gets it.
    #[tokio::test]
    async fn a_pinned_request_gets_its_worker_when_the_slot_frees() {
        let core = fixture("pinned-wait-then-lease");
        let a = attach_worker(&core, "bob", "a");
        attach_worker(&core, "carol", "b");
        let busy = occupy(&core, &a, "dave");
        let waiter = {
            let core = core.clone();
            let session = pinned_to(&a);
            tokio::spawn(async move {
                core.reserve(session, true, Duration::from_secs(5), None).await
            })
        };
        for _ in 0..1000 {
            if core.waiting.load(Ordering::Relaxed) == 1 { break; }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(core.waiting.load(Ordering::Relaxed), 1, "the pinned request queues");
        {
            let mut c = core.lock();
            core.drop_lease(&busy, &mut c);
        }
        let lease = waiter.await.unwrap().expect("the freed slot goes to the pinned request");
        assert_eq!(lease.worker, a.id);
    }
}

#[cfg(test)]
mod benchmark_tests {
    use super::*;
    use super::stats_features_tests::fixture;

    /// Attach a one-slot worker serving "m" and keep its command receiver,
    /// so a test can see which Job frames the hub sends it.
    fn worker_with_rx(core: &Arc<RelayCore>, name: &str)
        -> (Arc<WorkerState>, mpsc::UnboundedReceiver<ServerFrame>) {
        worker_serving(core, name, &["m"])
    }

    /// Attach a one-slot worker serving `models`, in that order.
    fn worker_serving(core: &Arc<RelayCore>, name: &str, models: &[&str])
        -> (Arc<WorkerState>, mpsc::UnboundedReceiver<ServerFrame>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            name.to_string(), "alice".to_string(), 1,
            models.iter().map(|model| model.to_string()).collect(),
            HashMap::new(), HashMap::new(), tx)).unwrap();
        (worker, rx)
    }

    /// The id and model of the next Job frame the hub sends, if one comes.
    async fn next_job(rx: &mut mpsc::UnboundedReceiver<ServerFrame>) -> Option<(String, String)> {
        loop {
            match tokio::time::timeout(Duration::from_secs(1), rx.recv()).await {
                Ok(Some(ServerFrame::Job { id, body })) => {
                    let model = body["model"].as_str().unwrap_or_default().to_string();
                    return Some((id, model));
                }
                Ok(Some(_)) => {}
                _ => return None,
            }
        }
    }

    /// The id of the one Job frame waiting on `rx`, if there is one.
    fn job_id(rx: &mut mpsc::UnboundedReceiver<ServerFrame>) -> Option<String> {
        let mut found = None;
        while let Ok(frame) = rx.try_recv() {
            if let ServerFrame::Job { id, .. } = frame {
                assert!(found.is_none(), "at most one Job frame");
                found = Some(id);
            }
        }
        found
    }

    /// A benchmark measures the worker that just registered. Before, it
    /// went to whichever worker ranked first, so with a-first and b-second
    /// on the same model, registering b-second benchmarked a-first.
    #[tokio::test]
    async fn the_benchmark_goes_to_the_registering_worker() {
        let core = fixture("bench-pin");
        let (a, mut a_cmd) = worker_with_rx(&core, "a-first");
        let (b, mut b_cmd) = worker_with_rx(&core, "b-second");
        core.start_benchmark(&b).await;
        assert_eq!(job_id(&mut a_cmd), None, "a-first was not benchmarked");
        let id = job_id(&mut b_cmd).expect("b-second got the benchmark");
        core.route(&b.id, WorkerFrame::Headers {
            id: id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        core.route(&b.id, WorkerFrame::Stats {
            id: id.clone(), tokens: 40, seconds: 1.0,
            prompt_tokens: None, cached_tokens: None, ttft_secs: None }).await;
        core.route(&b.id, WorkerFrame::End { id }).await;
        assert!(b.benchmark_tok_s() > 0.0, "b-second's benchmark is recorded");
        assert_eq!(a.benchmark_tok_s(), 0.0, "a-first's benchmark is untouched");
    }

    /// A clean registration benchmark clears routing strikes, the clear
    /// path main had (there it cleared every strike).
    #[tokio::test]
    async fn a_clean_benchmark_clears_routing_strikes() {
        let core = fixture("bench-clears-strikes");
        let (w, mut cmd) = worker_with_rx(&core, "w1");
        w.add_rank_strike(epoch() as u64);
        core.start_benchmark(&w).await;
        let id = job_id(&mut cmd).expect("benchmarked");
        core.route(&w.id, WorkerFrame::Headers {
            id: id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        core.route(&w.id, WorkerFrame::Stats {
            id: id.clone(), tokens: 40, seconds: 1.0,
            prompt_tokens: None, cached_tokens: None, ttft_secs: None }).await;
        core.route(&w.id, WorkerFrame::End { id }).await;
        assert_eq!(w.ranking_strikes(epoch() as u64), 0);
    }

    /// When the registering worker is busy the benchmark is skipped, not
    /// sent to another worker that serves the same model.
    #[tokio::test(start_paused = true)]
    async fn a_busy_registering_worker_is_not_benchmarked_elsewhere() {
        let core = fixture("bench-pin-busy");
        let (_a, mut a_cmd) = worker_with_rx(&core, "a-first");
        let (b, mut b_cmd) = worker_with_rx(&core, "b-second");
        let (session, _rx) = super::stats_features_tests::chat_session(false);
        {
            let mut c = core.lock();
            core.lease_locked(session, &b, Allocation::None, None, &mut c, None);
        }
        core.start_benchmark(&b).await;
        assert_eq!(job_id(&mut a_cmd), None, "a-first was not benchmarked");
        assert_eq!(job_id(&mut b_cmd), None, "busy b-second was not sent a job");
        assert_eq!(core.lock().jobs.len(), 1, "no benchmark lease is left behind");
    }

    /// W8: the benchmark went to the first advertised model only. When
    /// that model refuses a chat request (an embedding model an old worker
    /// still advertises), the machine's speed was never measured. The next
    /// model is tried instead.
    #[tokio::test]
    async fn a_model_that_refuses_the_benchmark_hands_it_to_the_next_one() {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let core = fixture("bench-next-model");
        let (worker, mut cmd) = worker_serving(&core, "w", &["all-minilm", "qwen3"]);
        core.start_benchmark(&worker).await;
        let (id, model) = next_job(&mut cmd).await.expect("the first model is benchmarked");
        assert_eq!(model, "all-minilm");
        core.route(&worker.id, WorkerFrame::Headers {
            id: id.clone(), status: 400, content_type: "application/json".to_string() }).await;
        core.route(&worker.id, WorkerFrame::Chunk { id: id.clone(),
            data: STANDARD.encode(r#"{"error":"\"all-minilm\" does not support chat"}"#) }).await;
        core.route(&worker.id, WorkerFrame::End { id }).await;

        let (id, model) = next_job(&mut cmd).await.expect("the next model is benchmarked");
        assert_eq!(model, "qwen3");
        core.route(&worker.id, WorkerFrame::Headers {
            id: id.clone(), status: 200, content_type: "text/event-stream".to_string() }).await;
        core.route(&worker.id, WorkerFrame::Stats {
            id: id.clone(), tokens: 40, seconds: 1.0,
            prompt_tokens: None, cached_tokens: None, ttft_secs: None }).await;
        core.route(&worker.id, WorkerFrame::End { id }).await;
        assert!(worker.benchmark_tok_s() > 0.0, "the speed is measured on qwen3");
        assert!(next_job(&mut cmd).await.is_none(), "one good benchmark is enough");
    }

    /// A benchmark the model refused with a 4xx measured nothing, so it is
    /// no evidence the worker is healthy: its strikes stay. Before, any End
    /// after Headers cleared them, so a struck worker that refused the
    /// benchmark looked healthy again.
    #[tokio::test]
    async fn a_refused_benchmark_does_not_clear_strikes() {
        let core = fixture("bench-400-strikes");
        let (worker, mut cmd) = worker_serving(&core, "w", &["all-minilm"]);
        core.note_failure(&worker, "test");
        core.start_benchmark(&worker).await;
        let (id, _) = next_job(&mut cmd).await.expect("benchmarked");
        core.route(&worker.id, WorkerFrame::Headers {
            id: id.clone(), status: 400, content_type: "application/json".to_string() }).await;
        core.route(&worker.id, WorkerFrame::Chunk { id: id.clone(),
            data: STANDARD.encode(r#"{"error":"\"all-minilm\" does not support chat"}"#) }).await;
        core.route(&worker.id, WorkerFrame::End { id }).await;
        assert!(next_job(&mut cmd).await.is_none(), "no other model to try");
        assert_eq!(worker.failures.load(Ordering::Relaxed), 1, "a refusal is not a success");
        assert_eq!(worker.benchmark_tok_s(), 0.0, "nothing was measured");
    }

    /// A worker fault (out of memory) is not the model's fault: the
    /// benchmark stops rather than strike the machine once per model.
    #[tokio::test]
    async fn a_worker_fault_ends_the_benchmark() {
        let core = fixture("bench-fault");
        let (worker, mut cmd) = worker_serving(&core, "w", &["a", "b", "c"]);
        core.start_benchmark(&worker).await;
        let (id, _) = next_job(&mut cmd).await.expect("benchmarked");
        core.route(&worker.id, WorkerFrame::Error {
            id, reason: Some("backend_oom".to_string()), reply: None }).await;
        assert!(next_job(&mut cmd).await.is_none(), "no other model is tried");
        assert!(core.lock().jobs.is_empty(), "no benchmark lease is left behind");
    }
}

#[cfg(test)]
mod worker_loop_tests {
    use super::*;
    use super::stats_features_tests::{chat_session, fixture};

    fn worker_with_rx(core: &Arc<RelayCore>, name: &str, slots: u32)
        -> (Arc<WorkerState>, mpsc::UnboundedReceiver<ServerFrame>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            name.to_string(), "alice".to_string(), slots,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        (worker, rx)
    }

    fn lease_on(core: &Arc<RelayCore>, worker: &Arc<WorkerState>, session: Arc<Session>)
        -> Arc<Lease> {
        let mut c = core.lock();
        core.lease_locked(session, worker, Allocation::None, None, &mut c, None)
    }

    /// A failover must not block the worker's frame loop. handle_worker
    /// routes one frame at a time, so before, an Error frame whose failover
    /// waited REISSUE_WAIT (8s) for a slot on a full network held up every
    /// other frame from that worker. A Cancel ack for its second lease then
    /// went unread, wait_release gave up after 5s, and a healthy worker was
    /// torn down with all its leases.
    #[tokio::test]
    async fn a_failover_does_not_block_the_worker_frame_loop() {
        let core = fixture("loop-failover");
        let (w1, mut w1_cmd) = worker_with_rx(&core, "w1", 2);
        let (w2, _w2_cmd) = worker_with_rx(&core, "w2", 1);
        // The rest of the network is full, so a reissue has to wait.
        let (s_full, _r_full) = chat_session(false);
        let full = lease_on(&core, &w2, s_full);
        let (s_a, mut rx_a) = chat_session(false);
        let a = lease_on(&core, &w1, s_a);
        let (s_b, _rx_b) = chat_session(false);
        let b = lease_on(&core, &w1, s_b);
        // w1's socket: one loop routes its frames in order, as
        // handle_worker does, and w1 acknowledges every Cancel on it.
        let (frames, mut frames_rx) = mpsc::unbounded_channel::<WorkerFrame>();
        let frame_loop = {
            let core = core.clone();
            let w1_id = w1.id.clone();
            tokio::spawn(async move {
                while let Some(frame) = frames_rx.recv().await {
                    core.route(&w1_id, frame).await;
                }
            })
        };
        let acker = {
            let frames = frames.clone();
            tokio::spawn(async move {
                while let Some(frame) = w1_cmd.recv().await {
                    if let ServerFrame::Cancel { id } = frame {
                        let _ = frames.send(WorkerFrame::Cancelled { id });
                    }
                }
            })
        };
        frames.send(WorkerFrame::Error { id: a.id.clone(), reason: None, reply: None }).unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        let started = Instant::now();
        let released = core.cancel_for_preempt(&b).await;
        let elapsed = started.elapsed();
        assert!(released, "w1 acknowledged the cancel for its other lease");
        assert!(elapsed < Duration::from_secs(1), "the ack waited {elapsed:?} behind a failover");
        assert!(core.lock().workers.contains_key(&w1.id), "the healthy worker stays registered");
        // The failover still runs: once a slot frees, A moves onto it.
        {
            let mut c = core.lock();
            core.drop_lease(&full, &mut c);
        }
        core.changed.notify_waiters();
        let moved = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                match rx_a.recv().await {
                    Some(Downstream::Moved(next)) => return next,
                    Some(_) => continue,
                    None => panic!("A's channel closed without a replacement"),
                }
            }
        }).await.expect("A is reissued");
        assert_eq!(moved.worker, w2.id);
        frame_loop.abort();
        acker.abort();
    }
}

#[cfg(test)]
mod reconnect_tests {
    use super::*;
    use super::stats_features_tests::{attach_worker, fixture};
    use futures::FutureExt;

    /// True when the hub asked this connection to prove it is still alive.
    fn asked_to_prove_alive(worker: &WorkerState) -> bool {
        worker.liveness_check.notified().now_or_never().is_some()
    }

    /// A worker that reconnects after a network drop or sleep can leave its
    /// old connection registered as a ghost with free slots until the 75s
    /// ping stall closes it. A new registration under the same name and
    /// owner must ask that older connection to answer a ping right away,
    /// and only that one: other owners and other names are left alone.
    #[test]
    fn a_reconnect_asks_the_older_connection_to_prove_it_is_alive() {
        let core = fixture("reconnect-liveness");
        let old = attach_worker(&core, "alice", "w1");
        let other_owner = attach_worker(&core, "bob", "w1");
        let other_name = attach_worker(&core, "alice", "w2");
        let new = attach_worker(&core, "alice", "w1");

        assert!(asked_to_prove_alive(&old));
        assert!(!asked_to_prove_alive(&other_owner));
        assert!(!asked_to_prove_alive(&other_name));
        assert!(!asked_to_prove_alive(&new));
        // Nothing is dropped yet: two live machines may share a name, so
        // only a connection that fails to answer is closed.
        assert_eq!(core.lock().workers.len(), 4);
        assert_eq!(new.generation.load(Ordering::Relaxed),
                   old.generation.load(Ordering::Relaxed) + 1);
    }

    /// State is keyed by owner and name, which is why each machine needs its
    /// own default name: a reconnect under the same name inherits the
    /// suspension and pause, while a second machine of the same owner under
    /// a different name starts clean.
    #[test]
    fn only_the_same_name_inherits_suspension_and_pause() {
        let core = fixture("reconnect-names");
        let bad = attach_worker(&core, "alice", "gpu-box");
        bad.suspended_until.store(epoch() as u64 + 600, Ordering::Relaxed);
        bad.failures.store(3, Ordering::Relaxed);
        bad.paused.store(true, Ordering::Relaxed);

        let other_machine = attach_worker(&core, "alice", "laptop");
        assert_eq!(other_machine.suspended_until.load(Ordering::Relaxed), 0);
        assert_eq!(other_machine.failures.load(Ordering::Relaxed), 0);
        assert!(!other_machine.paused.load(Ordering::Relaxed));

        let reconnect = attach_worker(&core, "alice", "gpu-box");
        assert_eq!(reconnect.suspended_until.load(Ordering::Relaxed),
                   bad.suspended_until.load(Ordering::Relaxed));
        assert_eq!(reconnect.failures.load(Ordering::Relaxed), 3);
        assert!(reconnect.paused.load(Ordering::Relaxed));
    }
}

/// The worker's prefix-cache record after a whole request goes through
/// route(): Headers, Chunks, End.
#[cfg(test)]
mod record_tests {
    use super::*;
    use super::stats_features_tests::fixture;

    fn session_with_messages(stream: bool) -> (Arc<Session>, mpsc::Receiver<Downstream>) {
        Session::with_pin(
            None, Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(),
            serde_json::json!({"stream": stream, "messages": [{"role": "user", "content": "hi"}]}),
            JobKind::Chat, false)
    }

    /// Run one request to completion on a fresh worker and say whether the
    /// worker kept a cache record afterwards.
    async fn record_kept_after(tag: &str, stream: bool, content_type: &str, body: &[u8]) -> bool {
        let core = fixture(tag);
        let (tx, _cmd) = mpsc::unbounded_channel();
        let worker = core.attach(WorkerState::new(
            "w1".to_string(), "alice".to_string(), 1,
            vec!["m".to_string()], HashMap::new(), HashMap::new(), tx)).unwrap();
        let (session, _rx) = session_with_messages(stream);
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c, None)
        };
        core.route(&worker.id, WorkerFrame::Headers {
            id: lease.id.clone(), status: 200, content_type: content_type.to_string() }).await;
        core.route(&worker.id, WorkerFrame::Chunk {
            id: lease.id.clone(), data: STANDARD.encode(body) }).await;
        core.route(&worker.id, WorkerFrame::End { id: lease.id.clone() }).await;
        worker.record.lock().unwrap().is_some()
    }

    /// A streaming answer that ends with the usage-only chunk the worker
    /// asks for keeps its record, so the next turn is routed back here.
    #[tokio::test]
    async fn a_stream_with_a_usage_tail_keeps_the_record() {
        let line = |value: serde_json::Value| format!("data: {value}\n\n");
        let mut body = String::new();
        body.push_str(&line(serde_json::json!({"choices": [{"delta": {"content": "Hello"}}]})));
        body.push_str(&line(serde_json::json!({"choices": [{"delta": {}, "finish_reason": "stop"}]})));
        body.push_str(&line(serde_json::json!({"choices": [],
            "usage": {"prompt_tokens": 5, "completion_tokens": 1, "total_tokens": 6}})));
        body.push_str("data: [DONE]\n\n");
        assert!(record_kept_after("record-usage-tail", true, "text/event-stream", body.as_bytes()).await);
    }

    /// A plain JSON answer is parsed as JSON even when its text contains
    /// "data:" (here inside "metadata:"). Before, that text made the hub
    /// treat it as a stream, fail to assemble it, and clear the record.
    #[tokio::test]
    async fn a_json_answer_mentioning_data_keeps_the_record() {
        let body = serde_json::json!({"choices": [{"finish_reason": "stop",
            "message": {"role": "assistant", "content": "Read the metadata: it lists the size."}}]});
        assert!(record_kept_after("record-json-data", false, "application/json",
            body.to_string().as_bytes()).await);
    }
}

#[cfg(test)]
mod rank_tests {
    use super::*;
    use super::stats_features_tests::{attach_worker, fixture};
    use crate::routing::MATCH_CALLS;
    use serde_json::json;

    /// Give `worker` a record of the first `len` messages of `conversation`,
    /// in `caller`'s scope, dispatched `age` seconds ago.
    fn warm(worker: &WorkerState, caller: &str, conversation: &[serde_json::Value], len: usize, age: f64) {
        *worker.record.lock().unwrap() = Some(WorkerRecord::new(
            (Some(caller.to_string()), "m".to_string()),
            conversation[..len].to_vec(), None, epoch() - age));
    }

    /// Ranking runs the prefix match once per worker, not once per
    /// comparison, and still orders by score (highest first), then least
    /// recently dispatched, then name. Before, the sort comparator re-ran
    /// the full prefix match for both sides of every comparison, all under
    /// the core lock.
    #[tokio::test]
    async fn reserve_matches_each_worker_once_and_keeps_the_order() {
        let core = fixture("rank-once");
        let conversation: Vec<serde_json::Value> = (0..4)
            .map(|i| json!({"role": "user", "content": format!("message {i}")}))
            .collect();
        let names = ["w-a", "w-b", "w-c", "w-d", "w-e", "w-f", "w-h"];
        let workers: HashMap<&str, Arc<WorkerState>> = names.iter()
            .map(|name| (*name, attach_worker(&core, "alice", name)))
            .collect();
        warm(&workers["w-a"], "alice", &conversation, 3, 50.0);
        warm(&workers["w-b"], "alice", &conversation, 3, 100.0);
        warm(&workers["w-c"], "alice", &conversation, 1, 10.0);
        warm(&workers["w-d"], "alice", &conversation, 1, 10.0);
        warm(&workers["w-f"], "alice", &conversation, 4, 5.0);
        // Another caller's record scores zero; w-e has no record at all.
        warm(&workers["w-h"], "carol", &conversation, 4, 200.0);
        let in_scope = 5;

        let mut order = Vec::new();
        let mut leases = Vec::new();
        for attempt in 0..names.len() {
            let (session, _rx) = Session::with_pin(
                None, Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
                "m".to_string(), json!({"messages": conversation}), JobKind::Chat, false);
            MATCH_CALLS.with(|calls| calls.set(0));
            let lease = core.reserve(session, false, Duration::from_millis(100), None)
                .await.expect("a free worker");
            if attempt == 0 {
                assert_eq!(MATCH_CALLS.with(|calls| calls.get()), in_scope,
                    "one prefix match per in-scope worker");
            }
            order.push(core.lock().workers[&lease.worker].name.clone());
            leases.push(lease);
        }
        assert_eq!(order, ["w-f", "w-b", "w-a", "w-c", "w-d", "w-e", "w-h"]);
    }

    /// dispatch() reads the worker's record (a prefix match) and copies the
    /// request body, both of which can be large. Neither needs the core
    /// lock, so dispatch must not hold it while it does them. Here the
    /// record lock is held so dispatch stalls on it; the core must stay
    /// free for everyone else meanwhile.
    #[test]
    fn dispatch_does_not_hold_the_core_lock_while_it_reads_the_record() {
        let core = fixture("dispatch-unlocked");
        let worker = attach_worker(&core, "alice", "w1");
        let messages = vec![json!({"role": "user", "content": "hello"})];
        warm(&worker, "alice", &messages, 1, 5.0);
        let (session, _rx) = Session::with_pin(
            None, Some("alice".to_string()), None, 0, "fast".to_string(), None, false,
            "m".to_string(), json!({"messages": messages}), JobKind::Chat, false);
        let lease = {
            let mut c = core.lock();
            core.lease_locked(session, &worker, Allocation::None, None, &mut c, None)
        };
        let record = worker.record.lock().unwrap();
        let dispatcher = {
            let (core, lease) = (core.clone(), lease.clone());
            std::thread::spawn(move || core.dispatch(&lease).is_ok())
        };
        std::thread::sleep(Duration::from_millis(200));
        let core_free = core.inner.try_lock().is_ok();
        drop(record);
        // The worker's command receiver is gone, so the send itself fails;
        // only the lock scope matters here.
        let _ = dispatcher.join();
        assert!(core_free, "the core lock is free while dispatch waits on the record");
        assert_eq!(lease.warm_score.load(Ordering::Relaxed), 1, "the warm score is still measured");
    }
}

#[cfg(test)]
mod client_number_tests {
    use super::*;
    use super::stats_features_tests::{attach_worker, fixture};

    #[test]
    fn client_numbers_stay_bounded_and_status_lists_only_live_ones() {
        let core = fixture("clients-bounded");
        let worker = attach_worker(&core, "alice", "w1");
        for i in 0..10_000 {
            core.client_number(&format!("key-{i}"));
        }
        let last = core.client_number("key-9999");
        worker.last_client.store(last, Ordering::Relaxed);
        assert!(core.lock().clients.len() <= MAX_CLIENT_KEYS,
                "the cache-key map is bounded");
        let status = core.status();
        let map = status["client_map"].as_array().unwrap();
        assert_eq!(map.len(), 1, "status lists only the keys workers show");
        assert_eq!(map[0]["client"].as_u64(), Some(u64::from(last)));
        assert_eq!(map[0]["key"].as_str(), Some("key-9999"));
    }

    #[test]
    fn a_key_in_use_keeps_its_number_while_old_ones_are_dropped() {
        let core = fixture("clients-lru");
        let kept = core.client_number("busy-conversation");
        let first_idle = core.client_number("idle-conversation");
        for i in 0..(2 * MAX_CLIENT_KEYS) {
            core.client_number(&format!("key-{i}"));
            if i % 100 == 0 {
                assert_eq!(core.client_number("busy-conversation"), kept);
            }
        }
        assert_eq!(core.client_number("busy-conversation"), kept,
                   "a key seen recently keeps its dashboard number");
        assert_ne!(core.client_number("idle-conversation"), first_idle,
                   "a key not seen for a long time was dropped and renumbered");
        assert!(core.lock().clients.len() <= MAX_CLIENT_KEYS);
    }

    #[test]
    fn worker_checks_answer_without_the_status_payload() {
        let core = fixture("clients-worker-checks");
        for i in 0..5_000 {
            core.client_number(&format!("key-{i}"));
        }
        let mine = attach_worker(&core, "alice", "w1");
        let theirs = attach_worker(&core, "bob", "w2");
        assert!(core.has_worker(&mine.id));
        assert!(core.has_worker(&theirs.id));
        assert!(!core.has_worker("no-such-worker"));
        assert!(core.has_unpaused_worker_for("alice"));
        assert!(!core.has_unpaused_worker_for("carol"));
        mine.paused.store(true, Ordering::Relaxed);
        assert!(!core.has_unpaused_worker_for("alice"),
                "a paused worker is not the owner's own capacity");
        assert!(core.has_worker(&mine.id), "a paused worker is still connected");
    }

    /// The checks the chat path used before `has_worker` and
    /// `has_unpaused_worker_for`: scan the dashboard status payload.
    fn status_has_worker(core: &RelayCore, id: &str) -> bool {
        core.status()["workers"].as_array().unwrap().iter()
            .any(|w| w["id"].as_str() == Some(id))
    }

    fn status_has_unpaused_worker_for(core: &RelayCore, owner: &str) -> bool {
        core.status()["workers"].as_array().unwrap().iter()
            .any(|w| w["owner"].as_str() == Some(owner) && !w["paused"].as_bool().unwrap_or(false))
    }

    #[test]
    fn worker_checks_agree_with_the_status_payload() {
        let core = fixture("clients-worker-checks-agree");
        let plain = attach_worker(&core, "alice", "plain");
        let paused = attach_worker(&core, "bob", "paused");
        let suspended = attach_worker(&core, "carol", "suspended");
        let closing = attach_worker(&core, "dave", "closing");
        let paused_and_up = attach_worker(&core, "erin", "paused-one");
        attach_worker(&core, "erin", "running-one");
        paused.paused.store(true, Ordering::Relaxed);
        paused_and_up.paused.store(true, Ordering::Relaxed);
        suspended.suspended_until.store(epoch() as u64 + 600, Ordering::Relaxed);
        closing.closing.store(true, Ordering::Relaxed);

        for id in [plain.id.as_str(), paused.id.as_str(), suspended.id.as_str(),
                   closing.id.as_str(), paused_and_up.id.as_str(), "no-such-worker"] {
            assert_eq!(core.has_worker(id), status_has_worker(&core, id), "worker {id}");
        }
        for owner in ["alice", "bob", "carol", "dave", "erin", "nobody"] {
            assert_eq!(core.has_unpaused_worker_for(owner),
                       status_has_unpaused_worker_for(&core, owner), "owner {owner}");
        }
        assert!(!core.has_unpaused_worker_for("bob"), "a paused worker is not own capacity");
        assert!(core.has_unpaused_worker_for("carol"), "a suspended worker is still own capacity");
        assert!(core.has_unpaused_worker_for("erin"), "one running worker is enough");
    }

    #[test]
    fn worker_checks_stay_cheap_with_many_workers() {
        let core = fixture("clients-worker-checks-cheap");
        let workers: Vec<_> = (0..50)
            .map(|i| attach_worker(&core, &format!("owner-{i}"), &format!("w{i}")))
            .collect();
        let last = &workers.last().unwrap().id;
        let checks = 1_000;

        let started = Instant::now();
        for _ in 0..checks {
            assert!(core.has_worker(last));
            assert!(!core.has_unpaused_worker_for("nobody"));
        }
        let cheap = started.elapsed();

        let started = Instant::now();
        for _ in 0..checks {
            assert!(status_has_worker(&core, last));
            assert!(!status_has_unpaused_worker_for(&core, "nobody"));
        }
        let via_status = started.elapsed();

        assert!(cheap < Duration::from_millis(200),
                "{checks} admission checks over 50 workers took {cheap:?}");
        assert!(cheap < via_status,
                "the direct checks ({cheap:?}) must beat building the status ({via_status:?})");
    }
}
