use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, Notify};

use base64::{engine::general_purpose::STANDARD, Engine as _};

use crate::protocol::{
    BENCHMARK_TOKENS, CACHE_KEYS, CHUNK_SIZE, OWNER_SAMPLES, RelayError, SPEED_FASTEST, ServerFrame,
    WorkerFrame,
};
use crate::usage::UsageStore;

pub const WAIT: Duration = Duration::from_secs(20);
pub const REISSUE_WAIT: Duration = Duration::from_secs(8);
pub const JOB: Duration = Duration::from_secs(300);
pub const BENCHMARK: Duration = Duration::from_secs(90);
pub const MAX_WAITING: usize = 128;
pub const MAX_WORKERS: usize = 128;
pub const CHANNEL_CAPACITY: usize = 64;
pub const MAX_SPEED: f64 = 100_000.0;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TerminalKind {
    End,
    Error,
    Cancelled,
}

enum Choice {
    Lease(Arc<Lease>),
    Preempt(Arc<Lease>),
    Wait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobKind {
    Chat,
    Benchmark,
}

#[derive(Debug)]
pub enum Downstream {
    Headers { status: u16, content_type: String },
    Chunk(Vec<u8>),
    End,
    Moved,
    Failed(RelayError),
}

pub struct Session {
    pub caller: Option<String>,
    pub key_id: Option<String>,
    pub min_context: u64,
    pub preference: String,
    pub cache_key: Option<String>,
    pub model: String,
    pub body: serde_json::Value,
    pub kind: JobKind,
    pub tx: mpsc::Sender<Downstream>,
    pub response_started: AtomicBool,
}

impl Session {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        caller: Option<String>,
        key_id: Option<String>,
        min_context: u64,
        preference: String,
        cache_key: Option<String>,
        model: String,
        body: serde_json::Value,
        kind: JobKind,
    ) -> (Arc<Self>, mpsc::Receiver<Downstream>) {
        let (tx, rx) = mpsc::channel(CHANNEL_CAPACITY);
        let session = Arc::new(Self {
            caller,
            key_id,
            min_context,
            preference,
            cache_key,
            model,
            body,
            kind,
            tx,
            response_started: AtomicBool::new(false),
        });
        (session, rx)
    }
}

pub struct Lease {
    pub id: String,
    pub worker: String,
    pub session: Arc<Session>,
    pub kind: JobKind,
    pub started: Instant,
    pub abandoned: AtomicBool,
    pub preempted: AtomicBool,
    pub has_headers: AtomicBool,
}

impl Lease {
    pub fn new(session: Arc<Session>, worker: String) -> Self {
        Self {
            id: uuid::Uuid::new_v4().to_string(),
            worker,
            kind: session.kind,
            session,
            started: Instant::now(),
            abandoned: AtomicBool::new(false),
            preempted: AtomicBool::new(false),
            has_headers: AtomicBool::new(false),
        }
    }
}

#[derive(Default)]
pub struct Speed {
    pub benchmark: Option<f64>,
    pub samples: VecDeque<f64>,
}

impl Speed {
    fn record(&mut self, kind: JobKind, value: f64) {
        if !value.is_finite() || value <= 0.0 || value > MAX_SPEED {
            return;
        }
        match kind {
            JobKind::Benchmark => self.benchmark = Some(value),
            JobKind::Chat => {
                self.samples.push_back(value);
                while self.samples.len() > OWNER_SAMPLES {
                    self.samples.pop_front();
                }
            }
        }
    }
}

pub struct WorkerState {
    pub id: String,
    pub name: String,
    pub owner: String,
    pub slots: u32,
    pub models: Vec<String>,
    pub contexts: HashMap<String, u64>,
    pub connected_at: f64,
    pub last_assigned: AtomicU64,
    pub cmd: mpsc::UnboundedSender<ServerFrame>,
    pub closing: AtomicBool,
    pub job_count: AtomicUsize,
    speed: Mutex<Speed>,
}

impl WorkerState {
    pub fn new(name: String, owner: String, slots: u32, models: Vec<String>,
               contexts: HashMap<String, u64>, cmd: mpsc::UnboundedSender<ServerFrame>) -> Self {
        Self {
            id: String::new(),
            name,
            owner,
            slots,
            models,
            contexts,
            connected_at: epoch(),
            last_assigned: AtomicU64::new(0),
            cmd,
            closing: AtomicBool::new(false),
            job_count: AtomicUsize::new(0),
            speed: Mutex::new(Speed::default()),
        }
    }

    fn busy(&self) -> usize {
        self.job_count.load(Ordering::Relaxed)
    }

    fn free(&self) -> bool {
        self.busy() < self.slots as usize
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

    fn effective_speed(&self) -> f64 {
        let guard = self.speed.lock().unwrap_or_else(|e| e.into_inner());
        if guard.samples.is_empty() {
            guard.benchmark.unwrap_or(0.0)
        } else {
            guard.samples.iter().sum::<f64>() / guard.samples.len() as f64
        }
    }

    fn record(&self, kind: JobKind, value: f64) {
        let mut guard = self.speed.lock().unwrap_or_else(|e| e.into_inner());
        guard.record(kind, value);
    }
}

#[derive(Clone, Debug)]
pub struct Activity {
    pub timestamp: f64,
    pub model: String,
    pub preference: String,
    pub caller: Option<String>,
    pub status: u16,
    pub worker: String,
    pub ms: u64,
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

#[derive(Default)]
struct Core {
    workers: HashMap<String, Arc<WorkerState>>,
    jobs: HashMap<String, Arc<Lease>>,
    sticky: VecDeque<(String, String)>,
    turn: u64,
    counters: Counters,
    activity: VecDeque<Activity>,
}

fn epoch() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or_default()
}

pub fn human_context(value: u64) -> String {
    if value >= 1024 * 1024 && value % (1024 * 1024) == 0 {
        format!("{}M", value / (1024 * 1024))
    } else if value >= 1024 && value % 1024 == 0 {
        format!("{}K", value / 1024)
    } else {
        value.to_string()
    }
}

pub struct RelayCore {
    inner: Mutex<Core>,
    pub waiting: AtomicUsize,
    usage: Arc<UsageStore>,
    changed: Notify,
}

impl RelayCore {
    pub fn new(usage: Arc<UsageStore>) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Core::default()),
            waiting: AtomicUsize::new(0),
            usage,
            changed: Notify::new(),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Core> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn attach(&self, mut worker: WorkerState) -> Result<Arc<WorkerState>, RelayError> {
        let mut core = self.lock();
        if core.workers.len() >= MAX_WORKERS {
            return Err(RelayError::new(503, "relay_full", "The relay already has the maximum number of workers."));
        }
        worker.id = uuid::Uuid::new_v4().to_string();
        let worker = Arc::new(worker);
        core.workers.insert(worker.id.clone(), worker.clone());
        self.changed.notify_waiters();
        Ok(worker)
    }

    fn lease_locked(&self, session: Arc<Session>, worker: &Arc<WorkerState>, core: &mut Core) -> Arc<Lease> {
        core.turn += 1;
        worker.last_assigned.store(core.turn, Ordering::Relaxed);
        let lease = Arc::new(Lease::new(session, worker.id.clone()));
        core.jobs.insert(lease.id.clone(), lease.clone());
        worker.job_count.fetch_add(1, Ordering::Relaxed);
        if let Some(key) = lease.session.cache_key.clone() {
            core.sticky.retain(|(k, _)| k != &key);
            core.sticky.push_front((key, worker.id.clone()));
            while core.sticky.len() > CACHE_KEYS {
                core.sticky.pop_back();
            }
        }
        self.changed.notify_waiters();
        lease
    }

    fn drop_lease(&self, lease: &Arc<Lease>, core: &mut Core) {
        if core.jobs.remove(&lease.id).is_some() {
            if let Some(worker) = core.workers.get(&lease.worker) {
                worker.job_count.fetch_sub(1, Ordering::Relaxed);
            }
            self.changed.notify_waiters();
        }
    }

    pub fn close_worker(&self, worker: &Arc<WorkerState>) {
        worker.closing.store(true, Ordering::Relaxed);
        let mut core = self.lock();
        core.workers.remove(&worker.id);
        core.sticky.retain(|(_, id)| id != &worker.id);
        let doomed: Vec<Arc<Lease>> = core.jobs.values()
            .filter(|lease| lease.worker == worker.id)
            .cloned()
            .collect();
        for lease in doomed {
            self.drop_lease(&lease, &mut core);
            lease.abandoned.store(true, Ordering::Relaxed);
            let _ = lease.session.tx.try_send(Downstream::Failed(RelayError::new(
                502, "worker_disconnected", "The worker disconnected.")));
        }
        self.changed.notify_waiters();
    }

    pub fn record_stats(&self, lease: &Arc<Lease>, tokens: u64, seconds: f64,
                        prompt: Option<u64>, cached: Option<u64>) {
        if tokens > 0 && seconds.is_finite() && seconds > 0.0 && seconds <= JOB.as_secs_f64() {
            let worker = {
                let core = self.lock();
                core.workers.get(&lease.worker).cloned()
            };
            if let Some(worker) = worker {
                let value = tokens as f64 / seconds;
                worker.record(lease.kind, value);
                if lease.kind == JobKind::Benchmark && value.is_finite() && value > 0.0 && value <= MAX_SPEED {
                    let mut core = self.lock();
                    core.counters.benchmarks += 1;
                }
            }
        }
        if tokens > 0 || prompt.is_some() {
            if let Some(key_id) = lease.session.key_id.as_deref() {
                self.usage.record(key_id, prompt, tokens, cached);
            }
        }
    }

    pub fn abandon(self: &Arc<Self>, lease: &Arc<Lease>) {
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

    pub async fn reserve(&self, session: Arc<Session>, allow_preempt: bool, wait: Duration,
                         exclude: Option<String>) -> Result<Arc<Lease>, RelayError> {
        let deadline = tokio::time::Instant::now() + wait;
        loop {
            let fut = self.changed.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            let choice = {
                let mut core = self.lock();
                let eligible: Vec<Arc<WorkerState>> = core.workers.values()
                    .filter(|w| !w.closing.load(Ordering::Relaxed)
                        && w.models.iter().any(|m| m == &session.model)
                        && (session.min_context == 0
                            || w.contexts.get(&session.model).copied().unwrap_or(0)
                                >= session.min_context)
                        && exclude.as_deref().map(|e| e != w.id.as_str()).unwrap_or(true))
                    .cloned()
                    .collect();
                if eligible.is_empty() {
                    return Err(if session.min_context > 0 {
                        RelayError::new(503, "no_worker_sized",
                            format!("No connected worker serves {} with at least {} context.",
                                session.model, human_context(session.min_context)))
                    } else {
                        RelayError::new(503, "no_worker",
                            format!("No connected worker serves the model {}.", session.model))
                    });
                }
                let sticky_id: Option<String> = session.cache_key.as_ref().and_then(|key|
                    core.sticky.iter().find(|(k, _)| k == key).map(|(_, wid)| wid.clone()));
                let mut own: Vec<Arc<WorkerState>> = Vec::new();
                let mut rest: Vec<Arc<WorkerState>> = Vec::new();
                for worker in &eligible {
                    let mine = session.caller.as_deref()
                        .map(|caller| caller == worker.owner.as_str())
                        .unwrap_or(false);
                    if mine {
                        own.push(worker.clone());
                    } else {
                        rest.push(worker.clone());
                    }
                }
                let fastest = session.preference != crate::protocol::SPEED_SLOWEST;
                let rank = |w: &WorkerState| -> (bool, f64, f64, u64, String) {
                    let sticky_miss = sticky_id.as_deref().map(|id| w.id != id).unwrap_or(false);
                    let speed = w.effective_speed();
                    let sign = if fastest { -1.0 } else { 1.0 };
                    (sticky_miss, sign * speed, w.busy() as f64 / w.slots.max(1) as f64,
                     w.last_assigned.load(Ordering::Relaxed), w.name.clone())
                };
                let key_cmp = |a: &(bool, f64, f64, u64, String), b: &(bool, f64, f64, u64, String)| {
                    a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)).then(a.2.total_cmp(&b.2))
                        .then(a.3.cmp(&b.3)).then(a.4.cmp(&b.4))
                };
                own.sort_by(|a, b| key_cmp(&rank(a), &rank(b)));
                rest.sort_by(|a, b| key_cmp(&rank(a), &rank(b)));
                if let Some(worker) = own.iter().find(|w| w.free()) {
                    return Ok(self.lease_locked(session.clone(), worker, &mut core));
                }
                let victim: Option<Arc<Lease>> = if allow_preempt {
                    let mut found = None;
                    for worker in own.iter() {
                        let borrowed: Vec<Arc<Lease>> = core.jobs.values()
                            .filter(|job| job.worker == worker.id
                                && job.kind == JobKind::Chat
                                && !job.preempted.load(Ordering::Relaxed)
                                && !job.abandoned.load(Ordering::Relaxed)
                                && job.session.caller.as_deref() != Some(worker.owner.as_str()))
                            .cloned()
                            .collect();
                        if let Some(job) = borrowed.into_iter()
                            .min_by_key(|job| (job.session.caller.is_some(), std::cmp::Reverse(job.started)))
                        {
                            found = Some(job);
                            break;
                        }
                    }
                    found
                } else {
                    None
                };
                if let Some(job) = victim {
                    Choice::Preempt(job)
                } else if let Some(worker) = rest.iter().find(|w| w.free()) {
                    Choice::Lease(self.lease_locked(session.clone(), worker, &mut core))
                } else {
                    if self.waiting.fetch_add(1, Ordering::Relaxed) >= MAX_WAITING {
                        self.waiting.fetch_sub(1, Ordering::Relaxed);
                        return Err(RelayError::new(503, "queue_full", "The relay request queue is full."));
                    }
                    Choice::Wait
                }
            };
            match choice {
                Choice::Lease(job) => return Ok(job),
                Choice::Preempt(job) => {
                    self.kill(&job).await;
                }
                Choice::Wait => {
                    let outcome = tokio::time::timeout_at(deadline, fut).await;
                    self.waiting.fetch_sub(1, Ordering::Relaxed);
                    if outcome.is_err() {
                        return Err(RelayError::new(503, "workers_busy", "All matching worker slots are busy."));
                    }
                }
            }
        }
    }

    fn fail_session(&self, session: &Arc<Session>, error: RelayError) {
        let _ = session.tx.try_send(Downstream::Failed(error));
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

    pub async fn kill(&self, lease: &Arc<Lease>) {
        lease.preempted.store(true, Ordering::Relaxed);
        lease.abandoned.store(true, Ordering::Relaxed);
        let session = lease.session.clone();
        let clean = !session.response_started.load(Ordering::Relaxed);
        let worker = {
            let core = self.lock();
            core.workers.get(&lease.worker).cloned()
        };
        if let Some(worker) = &worker {
            let _ = worker.cmd.send(ServerFrame::Cancel { id: lease.id.clone() });
        }
        if !self.wait_release(lease).await {
            if let Some(worker) = worker {
                self.close_worker(&worker);
            }
            return;
        }
        {
            let mut core = self.lock();
            core.counters.preempts += 1;
        }
        let _ = session.tx.try_send(Downstream::Moved);
        if !clean {
            self.fail_session(&session, RelayError::new(503, "preempted",
                "The machine owner recalled this machine and its response had already begun."));
            return;
        }
        match Box::pin(self.reserve(session.clone(), false, REISSUE_WAIT,
                                    Some(lease.worker.clone()))).await {
            Ok(job) => {
                {
                    let mut core = self.lock();
                    core.counters.reissued += 1;
                }
                let command = {
                    let core = self.lock();
                    core.workers.get(&job.worker).map(|w| w.cmd.clone())
                };
                match command {
                    Some(cmd) => {
                        let _ = cmd.send(ServerFrame::Job { id: job.id.clone(), body: session.body.clone() });
                    }
                    None => self.fail_session(&session, RelayError::new(502, "worker_disconnected",
                        "The replacement worker disconnected.")),
                }
            }
            Err(_) => self.fail_session(&session, RelayError::new(503, "preempted",
                "Preempted by the machine's owner and no other worker slot became free.")),
        }
    }

    fn lookup(&self, worker_id: &str, lease_id: &str) -> Option<Arc<Lease>> {
        let core = self.lock();
        core.jobs.get(lease_id)
            .filter(|lease| lease.worker == worker_id && !lease.abandoned.load(Ordering::Relaxed))
            .cloned()
    }

    async fn forward(&self, lease: &Arc<Lease>, item: Downstream) {
        if matches!(item, Downstream::Headers { .. } | Downstream::Chunk(_)) {
            lease.session.response_started.store(true, Ordering::Relaxed);
        }
        let outcome = tokio::time::timeout(Duration::from_secs(2), lease.session.tx.send(item)).await;
        if outcome.is_err() {
            lease.abandoned.store(true, Ordering::Relaxed);
        }
    }

    pub fn backend_failed(&self) -> RelayError {
        RelayError::new(502, "backend_error",
            "The worker could not complete the local model request.")
    }

    pub fn dispatch(&self, lease: &Arc<Lease>) -> Result<(), RelayError> {
        let core = self.lock();
        match core.workers.get(&lease.worker) {
            Some(worker) => worker.cmd
                .send(ServerFrame::Job { id: lease.id.clone(), body: lease.session.body.clone() })
                .map_err(|_| RelayError::new(502, "worker_disconnected", "The worker disconnected.")),
            None => Err(RelayError::new(502, "worker_disconnected", "The worker disconnected.")),
        }
    }

    async fn route_terminal(&self, worker_id: &str, id: &str, kind: TerminalKind) {
        let (lease, has_headers, abandoned) = {
            let core = self.lock();
            match core.jobs.get(id).filter(|lease| lease.worker == worker_id) {
                Some(lease) => (lease.clone(), lease.has_headers.load(Ordering::Relaxed),
                               lease.abandoned.load(Ordering::Relaxed)),
                None => return,
            }
        };
        if !abandoned && kind != TerminalKind::Error {
            let item = if kind == TerminalKind::End && has_headers {
                Downstream::End
            } else {
                Downstream::Failed(self.backend_failed())
            };
            self.forward(&lease, item).await;
        }
        let mut core = self.lock();
        self.drop_lease(&lease, &mut core);
    }

    pub async fn route(self: &Arc<Self>, worker_id: &str, frame: WorkerFrame) {
        match frame {
            WorkerFrame::Register { .. } => {}
            WorkerFrame::Stats { id, tokens, seconds, prompt_tokens, cached_tokens } => {
                if let Some(lease) = self.lookup(worker_id, &id) {
                    self.record_stats(&lease, tokens, seconds, prompt_tokens, cached_tokens);
                }
            }
            WorkerFrame::Headers { id, status, content_type } => {
                let Some(lease) = self.lookup(worker_id, &id) else { return };
                lease.has_headers.store(true, Ordering::Relaxed);
                let media = content_type.split(';').next().unwrap_or("")
                    .trim().to_ascii_lowercase();
                let status = status.clamp(100, 599);
                self.forward(&lease, Downstream::Headers { status, content_type: media }).await;
            }
            WorkerFrame::Chunk { id, data } => {
                let Some(lease) = self.lookup(worker_id, &id) else { return };
                match STANDARD.decode(data.as_bytes()) {
                    Ok(bytes) if !bytes.is_empty() && bytes.len() <= CHUNK_SIZE => {
                        self.forward(&lease, Downstream::Chunk(bytes)).await;
                    }
                    _ => {
                        self.fail_session(&lease.session,
                            RelayError::new(502, "bad_chunk", "The worker sent an invalid chunk."));
                        self.abandon(&lease);
                    }
                }
            }
            WorkerFrame::End { id } => self.route_terminal(worker_id, &id, TerminalKind::End).await,
            WorkerFrame::Error { id } => self.route_terminal(worker_id, &id, TerminalKind::Error).await,
            WorkerFrame::Cancelled { id } => self.route_terminal(worker_id, &id, TerminalKind::Cancelled).await,
        }
    }

    pub async fn start_benchmark(self: &Arc<Self>, worker: &Arc<WorkerState>) {
        let Some(model) = worker.models.first().cloned() else { return };
        let body = serde_json::json!({
            "model": model,
            "messages": [{"role": "user", "content": "Reply with exactly one word: ok."}],
            "max_tokens": BENCHMARK_TOKENS,
            "stream": true,
            "temperature": 0,
        });
        let (session, mut rx) = Session::new(
            None, None, 0, SPEED_FASTEST.to_string(), None, model, body, JobKind::Benchmark);
        let lease = match self.reserve(session, false, Duration::from_secs(2), None).await {
            Ok(lease) => lease,
            Err(_) => return,
        };
        let command = {
            let core = self.lock();
            core.workers.get(&lease.worker).map(|worker| worker.cmd.clone())
        };
        let Some(command) = command else {
            self.abandon(&lease);
            return;
        };
        let body = lease.session.body.clone();
        let _ = command.send(ServerFrame::Job { id: lease.id.clone(), body });
        let core = self.clone();
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + BENCHMARK;
            loop {
                match tokio::time::timeout_at(deadline, rx.recv()).await {
                    Ok(Some(Downstream::End)) | Ok(Some(Downstream::Failed(_))) | Err(_) | Ok(None) => break,
                    Ok(Some(_)) => {}
                }
            }
            core.abandon(&lease);
        });
    }

    pub fn record_completion(&self, entry: Activity, status: u16) {
        let mut core = self.lock();
        core.counters.requests += 1;
        if (200..300).contains(&status) {
            core.counters.succeeded += 1;
        } else {
            core.counters.failed += 1;
        }
        core.activity.push_front(entry);
        while core.activity.len() > 24 {
            core.activity.pop_back();
        }
    }

    pub fn models_with_context(&self, min_context: u64) -> Vec<(String, u64)> {
        let core = self.lock();
        let mut contexts: HashMap<String, u64> = HashMap::new();
        for worker in core.workers.values() {
            for model in &worker.models {
                let known = worker.contexts.get(model).copied().unwrap_or(0);
                let entry = contexts.entry(model.clone()).or_insert(0);
                *entry = (*entry).max(known);
            }
        }
        let mut pairs: Vec<(String, u64)> = contexts.into_iter()
            .filter(|(_, best)| min_context == 0 || *best >= min_context)
            .collect();
        pairs.sort();
        pairs
    }

    pub fn status(&self) -> serde_json::Value {
        let core = self.lock();
        let mut workers: Vec<&Arc<WorkerState>> = core.workers.values().collect();
        workers.sort_by(|a, b| a.name.cmp(&b.name));
        let worker_json: Vec<serde_json::Value> = workers.iter().map(|worker| {
            let (benchmark, average, samples) = worker.speed_view();
            serde_json::json!({
                "id": worker.id, "name": worker.name, "owner": worker.owner,
                "models": worker.models, "slots": worker.slots, "busy": worker.busy(),
                "since": worker.connected_at, "benchmark": benchmark,
                "average": average, "samples": samples,
            })
        }).collect();
        let activity: Vec<serde_json::Value> = core.activity.iter().map(|entry| serde_json::json!({
            "timestamp": entry.timestamp, "model": entry.model, "preference": entry.preference,
            "caller": entry.caller, "status": entry.status, "worker": entry.worker, "ms": entry.ms,
        })).collect();
        serde_json::json!({
            "workers": worker_json,
            "counts": {
                "requests": core.counters.requests, "succeeded": core.counters.succeeded,
                "failed": core.counters.failed, "preempts": core.counters.preempts,
                "reissued": core.counters.reissued, "benchmarks": core.counters.benchmarks,
            },
            "waiting": self.waiting.load(Ordering::Relaxed),
            "cache_entries": core.sticky.len(),
            "activity": activity,
        })
    }
}