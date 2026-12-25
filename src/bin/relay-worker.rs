use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use clap::Parser;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite;
use tokio_tungstenite::{connect_async_with_config, tungstenite::Message};

use relay::protocol::{
    parse_context_size, ErrorReply, ServerFrame, WorkerFrame, CHUNK_SIZE, MAX_CONTEXT, MAX_SLOTS,
    MAX_WS_MESSAGE,
};
use relay::scheduling::is_worker_fault;

#[derive(Parser)]
#[command(name = "relay-worker", version, about = "Attach a local model machine to a model relay")]
struct Cli {
    /// Relay URL: wss:// (or ws:// for a loopback address); a root path is
    /// completed to /worker automatically
    #[arg(long, default_value = "ws://127.0.0.1:8395/worker")]
    server: String,
    /// Owner name this worker registers under
    #[arg(long)]
    owner: String,
    /// Owner password; falls back to RELAY_OWNER_PASSWORD
    #[arg(long)]
    token: Option<String>,
    /// OpenAI-compatible backend base URL
    #[arg(long, default_value = "http://127.0.0.1:11434/v1")]
    backend: String,
    /// Friendly machine name shown on the dashboard (default: the host name)
    #[arg(long)]
    name: Option<String>,
    /// Maximum concurrent jobs
    #[arg(long, default_value_t = 1)]
    slots: u32,
    /// Models to advertise; when omitted, the backend's chat models are
    /// detected (embedding and reranking models are left out)
    #[arg(long, value_delimiter = ',')]
    models: Vec<String>,
    /// Declare a context window as NAME=SIZE (e.g. qwen4=1m or my-model=262144);
    /// k/m suffixes are binary (262k = 262144). Overrides auto-detection.
    #[arg(long, value_delimiter = ',')]
    context: Vec<String>,
    /// Optional manual override: NAME marks the model vision-capable, or
    /// NAME=off forces text-only. Normally omitted — the relay discovers
    /// vision support by probing the backend itself.
    #[arg(long, value_delimiter = ',')]
    vision: Vec<String>,
    /// Disable self-update polling (also: RELAY_WORKER_AUTOUPDATE=0)
    #[arg(long)]
    no_auto_update: bool,
    /// Minutes between worker-release manifest checks (default 60; env
    /// RELAY_WORKER_UPDATE_INTERVAL_MINUTES)
    #[arg(long)]
    update_interval_minutes: Option<u64>,
}

fn valid_server(server: &str) -> bool {
    let rest = if let Some(rest) = server.strip_prefix("wss://") {
        rest
    } else if let Some(rest) = server.strip_prefix("ws://") {
        rest
    } else {
        return false;
    };
    let mut host = rest.split(['/', '?']).next().unwrap_or("");
    host = host.rsplit('@').next().unwrap_or(host);
    host = match host.strip_prefix('[') {
        Some(bracketed) => bracketed.split(']').next().unwrap_or(host),
        None => host.split(':').next().unwrap_or(host),
    };
    server.starts_with("wss://") || matches!(host, "127.0.0.1" | "localhost" | "::1")
}

/// Maps a relay base URL to the worker endpoint: a root or empty path becomes
/// `/worker`; explicit paths are left untouched.
fn worker_endpoint(server: &str) -> Result<String> {
    let mut url = url::Url::parse(server)
        .map_err(|err| anyhow::anyhow!("cannot parse --server {server:?}: {err}"))?;
    if url.path() == "/" || url.path().is_empty() {
        url.set_path("/worker");
    }
    Ok(url.to_string())
}

/// The hub rejects worker names longer than this.
const MAX_NAME_CHARS: usize = 64;

/// The worker's name when --name is not given.
fn default_hostname() -> String {
    resolve_hostname(|key| std::env::var(key).ok(), os_hostname, machine_id)
}

/// Picks a default worker name, first usable source wins: the COMPUTERNAME
/// and HOSTNAME environment variables, then the operating system's host
/// name, then "worker-" plus a short hash of the machine id. Neither
/// variable is set on macOS or under systemd or launchd, and the hub keys a
/// worker by owner and name, so a bare "worker" on two machines would merge
/// them into one entry that shares suspension and pause.
fn resolve_hostname(env: impl Fn(&str) -> Option<String>,
                    os_hostname: impl FnOnce() -> Option<String>,
                    machine_id: impl FnOnce() -> Option<String>) -> String {
    for key in ["COMPUTERNAME", "HOSTNAME"] {
        if let Some(name) = env(key).as_deref().and_then(clean_hostname) {
            return name;
        }
    }
    if let Some(name) = os_hostname().as_deref().and_then(clean_hostname) {
        return name;
    }
    match machine_id().map(|id| id.trim().to_string()).filter(|id| !id.is_empty()) {
        Some(id) => {
            use sha2::{Digest, Sha256};
            format!("worker-{}", &hex::encode(Sha256::digest(id.as_bytes()))[..8])
        }
        None => "worker".to_string(),
    }
}

/// Lowercases and trims a host name, drops the mDNS ".local" suffix, and
/// cuts it to the hub's length limit. Empty and "localhost" names say
/// nothing about the machine, so they count as missing.
fn clean_hostname(raw: &str) -> Option<String> {
    let name = raw.trim().trim_end_matches('.').to_lowercase();
    let name = name.strip_suffix(".local").unwrap_or(&name);
    if name.is_empty() || name == "localhost" || name == "localhost.localdomain" {
        return None;
    }
    Some(name.chars().take(MAX_NAME_CHARS).collect())
}

/// Trimmed stdout of a command, or None when it fails or prints nothing.
fn command_output(program: &str, args: &[&str]) -> Option<String> {
    let output = std::process::Command::new(program).args(args)
        .stderr(std::process::Stdio::null()).output().ok()?;
    let text = String::from_utf8(output.stdout).ok()?;
    let text = text.trim();
    (output.status.success() && !text.is_empty()).then(|| text.to_string())
}

fn read_trimmed(path: &str) -> Option<String> {
    let text = std::fs::read_to_string(path).ok()?;
    let text = text.trim();
    (!text.is_empty()).then(|| text.to_string())
}

/// The operating system's host name: the `hostname` command, then the Linux
/// files that hold it, then `uname -n`.
fn os_hostname() -> Option<String> {
    command_output("hostname", &[])
        .or_else(|| read_trimmed("/etc/hostname"))
        .or_else(|| read_trimmed("/proc/sys/kernel/hostname"))
        .or_else(|| command_output("uname", &["-n"]))
}

/// A stable per-machine id: systemd's machine id on Linux, the platform
/// UUID on macOS.
fn machine_id() -> Option<String> {
    read_trimmed("/etc/machine-id")
        .or_else(|| read_trimmed("/var/lib/dbus/machine-id"))
        .or_else(|| {
            let ioreg = command_output("ioreg", &["-rd1", "-c", "IOPlatformExpertDevice"])?;
            let line = ioreg.lines().find(|line| line.contains("IOPlatformUUID"))?;
            line.split('"').nth(3).map(str::to_string)
        })
}

async fn detect_models(client: &reqwest::Client, backend: &str) -> Result<Vec<String>> {
    let url = format!("{}/models", backend.trim_end_matches('/'));
    let response = client.get(&url).send().await
        .with_context(|| format!("backend not reachable at {url}"))?;
    let status = response.status();
    if !status.is_success() {
        bail!("backend answered {url} with HTTP {status}; check that --backend ends in /v1");
    }
    let value: Value = response.json().await
        .with_context(|| format!("backend {url} did not answer with JSON"))?;
    let mut models = Vec::new();
    if let Some(list) = value.get("data").and_then(Value::as_array) {
        for entry in list {
            if let Some(id) = entry.get("id").and_then(Value::as_str) {
                models.push(id.to_string());
            }
        }
    }
    models.sort();
    models.dedup();
    // The hub sends chat requests only. An embedding model it was told
    // about gets the registration benchmark and a vision probe it can only
    // refuse, so keep the models that can chat.
    let checks = models.iter().map(|model| can_chat(client, backend, model));
    let chat = futures::future::join_all(checks).await;
    let (keep, skipped): (Vec<_>, Vec<_>) = models.into_iter().zip(chat)
        .partition(|(_, chat)| *chat);
    if !skipped.is_empty() {
        let names: Vec<_> = skipped.into_iter().map(|(model, _)| model).collect();
        tracing::debug!("not advertising {}: they cannot chat", names.join(", "));
    }
    Ok(keep.into_iter().map(|(model, _)| model).collect())
}

/// Whether the backend answers GET /models within `limit`. Any HTTP
/// status counts: it only has to show the server is still there, and a
/// backend started with --models may not list models at all.
async fn backend_answers(client: &reqwest::Client, backend: &str, limit: Duration) -> bool {
    let url = format!("{}/models", backend.trim_end_matches('/'));
    client.get(&url).timeout(limit).send().await.is_ok()
}

/// The backend's root URL: `backend` without a trailing /v1.
fn backend_root(backend: &str) -> &str {
    let root = backend.trim_end_matches('/');
    root.strip_suffix("/v1").unwrap_or(root)
}

/// Name fragments of models that embed or rerank text and cannot chat.
const NON_CHAT_NAMES: [&str; 4] = ["embed", "bge", "minilm", "rerank"];

/// Whether `model` can answer a chat request. Ollama says so in the
/// capabilities of /api/show ("completion"); for a backend that does not
/// (an older Ollama, llama-server, LM Studio), embedding and reranking
/// models are known by their names.
async fn can_chat(client: &reqwest::Client, backend: &str, model: &str) -> bool {
    match ollama_capabilities(client, backend, model).await {
        Some(capabilities) => capabilities.iter().any(|c| c == "completion"),
        None => {
            let name = model.to_lowercase();
            !NON_CHAT_NAMES.iter().any(|fragment| name.contains(fragment))
        }
    }
}

/// The capabilities Ollama lists for `model` in /api/show, or None when
/// the backend does not list any.
async fn ollama_capabilities(client: &reqwest::Client, backend: &str,
                             model: &str) -> Option<Vec<String>> {
    let response = client.post(format!("{}/api/show", backend_root(backend)))
        .json(&serde_json::json!({"model": model}))
        .send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    let show: Value = response.json().await.ok()?;
    let list: Vec<String> = show.get("capabilities")?.as_array()?.iter()
        .filter_map(Value::as_str).map(str::to_string).collect();
    (!list.is_empty()).then_some(list)
}

async fn detect_props_context(client: &reqwest::Client, backend: &str,
                              model: &str) -> Option<u64> {
    let root = backend_root(backend);
    let mut url = url::Url::parse(&format!("{root}/props")).ok()?;
    url.query_pairs_mut().append_pair("model", model);
    let response = client.get(url.as_str()).send().await.ok()?;
    let value: Value = response.json().await.ok()?;
    let tokens = value.get("n_ctx").and_then(Value::as_u64).or_else(|| value
        .get("default_generation_settings")
        .and_then(|settings| settings.get("n_ctx"))
        .and_then(Value::as_u64))?;
    if tokens > 0 && tokens <= MAX_CONTEXT {
        Some(tokens)
    } else {
        None
    }
}

/// The context window Ollama assumes when nothing sets num_ctx. Ollama
/// runs a model at num_ctx and silently cuts a longer prompt, so the
/// trained maximum in /api/show (131072 for llama3.1) must not be
/// advertised in its place.
const OLLAMA_DEFAULT_CONTEXT: u64 = 4096;

/// The window Ollama runs `model` at: num_ctx from the Modelfile
/// parameters, then the window of the loaded copy in /api/ps, then
/// Ollama's default. None when the backend is not Ollama.
async fn detect_ollama_context(client: &reqwest::Client, backend: &str,
                               model: &str) -> Option<u64> {
    let root = backend_root(backend);
    let response = client.post(format!("{root}/api/show"))
        .json(&serde_json::json!({"model": model}))
        .send().await.ok()?;
    if !response.status().is_success() {
        return None;
    }
    let show: Value = response.json().await.ok()?;
    if !show.get("model_info").is_some_and(Value::is_object) {
        return None;
    }
    let configured = match ollama_num_ctx(&show) {
        Some(tokens) => Some(tokens),
        None => ollama_loaded_context(client, root, model).await,
    };
    let tokens = configured.unwrap_or_else(|| {
        tracing::warn!("Ollama does not say the context window for {model}; assuming its \
            default of {OLLAMA_DEFAULT_CONTEXT} tokens. Set num_ctx in the Modelfile or \
            pass --context {model}=SIZE");
        OLLAMA_DEFAULT_CONTEXT
    });
    // Ollama cuts num_ctx down to the trained maximum.
    let tokens = match ollama_trained_context(&show) {
        Some(trained) => tokens.min(trained),
        None => tokens,
    };
    (tokens > 0 && tokens <= MAX_CONTEXT).then_some(tokens)
}

/// num_ctx from the "parameters" text of /api/show, one "name value"
/// pair per line.
fn ollama_num_ctx(show: &Value) -> Option<u64> {
    let parameters = show.get("parameters")?.as_str()?;
    parameters.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        (parts.next()? == "num_ctx").then(|| parts.next()?.parse().ok()).flatten()
    })
}

/// The largest "*.context_length" in model_info: the trained maximum.
fn ollama_trained_context(show: &Value) -> Option<u64> {
    show.get("model_info")?.as_object()?.iter()
        .filter(|(key, _)| key.ends_with(".context_length"))
        .filter_map(|(_, value)| value.as_u64())
        .max()
}

/// The window of `model` if Ollama has it loaded. This reflects
/// OLLAMA_CONTEXT_LENGTH, which the worker cannot read otherwise.
async fn ollama_loaded_context(client: &reqwest::Client, root: &str,
                               model: &str) -> Option<u64> {
    let response = client.get(format!("{root}/api/ps")).send().await.ok()?;
    let value: Value = response.json().await.ok()?;
    ollama_ps_context(&value, model)
}

fn ollama_ps_context(ps: &Value, model: &str) -> Option<u64> {
    let bare = |name: &str| name.strip_suffix(":latest").unwrap_or(name).to_string();
    let wanted = bare(model);
    ps.get("models")?.as_array()?.iter()
        .find(|entry| ["name", "model"].iter().any(|key| {
            entry.get(*key).and_then(Value::as_str).is_some_and(|name| bare(name) == wanted)
        }))
        .and_then(|entry| entry.get("context_length"))
        .and_then(Value::as_u64)
        .filter(|tokens| *tokens > 0)
}

/// rustls 0.23.48 deprecated ring's provider only because ring has no
/// post-quantum key exchange. It still works and is what the worker has
/// always used, so keep it on purpose here rather than switch every worker's
/// TLS to aws-lc-rs as a side effect of a dependency bump.
#[allow(deprecated)]
fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

#[tokio::main]
async fn main() -> Result<()> {
    // rustls auto-selects a process-wide crypto provider only when exactly
    // one is linked. The worker binary links both aws-lc-rs (via reqwest)
    // and ring (via lettre), so install ring explicitly, the provider
    // lettre already uses for mail, before any TLS is touched.
    ring_provider()
        .install_default()
        .map_err(|e| anyhow::anyhow!("install rustls crypto provider: {e:?}"))?;
    // Parse first: the auto-updater smoke-tests a staged build by running it
    // with --version, and that must exit here, before anything below (such
    // as promoting a staged update) touches the install.
    let cli = Cli::parse();
    if !valid_server(&cli.server) {
        bail!("--server must be a wss:// URL, or ws:// to a loopback address");
    }
    let endpoint = worker_endpoint(&cli.server)?;
    let password = cli.token.clone()
        .or_else(|| std::env::var("RELAY_OWNER_PASSWORD").ok())
        .filter(|value| !value.trim().is_empty())
        .context("provide --token or set RELAY_OWNER_PASSWORD")?;
    let name = cli.name.clone().unwrap_or_else(default_hostname);
    let (slots, clamped) = clamp_slots(cli.slots);

    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env()
            .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")))
        .init();
    if clamped {
        tracing::warn!("--slots {} is outside 1..={MAX_SLOTS}; using {slots}", cli.slots);
    }

    // If an earlier update launched us from a staged `<exe>.new` copy
    // (Windows path — a running .exe cannot be replaced in place), move the
    // staged binary into its canonical location now.
    if let Ok(current) = std::env::current_exe()
        && let Some(promoted) = relay::autoupdate::promote_pending_update(&current)
    {
        tracing::info!("promoted staged update into {}", promoted.display());
    }

    let client = reqwest::Client::builder()
        // Hard limits so a wedged local backend cannot hold a job forever:
        // - 10s to connect: a dead/unreachable backend still fails fast.
        // - read timeout raised 60s -> 300s to MATCH the relay's JOB budget:
        //   a large fresh prefill legitimately produces a long silent window
        //   (no body bytes at all when non-streaming, no first token while
        //   streaming). A healthy-but-long query must not be killed at 60s
        //   and reported to the relay as a worker failure. The overall cap
        //   is still 300s — enforced jointly by this client, by the relay's
        //   per-request budget, and the caller gets a clean 504 at the cap.
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(300))
        .build()
        .context("cannot build the HTTP client")?;

    // In-flight job counter shared with the auto-update task: updates are
    // only applied when no job is running.
    let busy = relay::autoupdate::BusyCounter::new();
    if relay::autoupdate::autoupdate_enabled(cli.no_auto_update) {
        let env_interval = std::env::var(relay::autoupdate::ENV_INTERVAL_MINUTES).ok();
        let minutes = relay::autoupdate::resolve_interval_minutes(
            cli.update_interval_minutes, env_interval.as_deref());
        match (relay::autoupdate::manifest_url(&cli.server), std::env::current_exe()) {
            (Some(manifest_url), Ok(exe)) => {
                let cfg = relay::autoupdate::UpdateConfig {
                    manifest_url,
                    interval: Duration::from_secs(minutes.saturating_mul(60)),
                    // Stage against the CANONICAL install path, not whatever
                    // file this process was launched from, so a process left
                    // running from `<exe>.new` (a failed promotion) does not
                    // stack suffixes. The running path keeps the next build
                    // from being staged over the running file.
                    exe: relay::autoupdate::canonical_exe(&exe),
                    running_exe: exe,
                    args: std::env::args_os().skip(1).collect(),
                    current_version: env!("CARGO_PKG_VERSION").to_string(),
                };
                tracing::info!(
                    "auto-update enabled: polling {} every {minutes} min (current version {})",
                    cfg.manifest_url, cfg.current_version
                );
                tokio::spawn(relay::autoupdate::update_loop(client.clone(), cfg, busy.clone()));
            }
            (None, _) => tracing::warn!("auto-update enabled but no manifest URL for --server; updates disabled"),
            (_, Err(err)) => tracing::warn!("auto-update enabled but cannot resolve the executable path ({err}); updates disabled"),
        }
    } else {
        tracing::info!("worker auto-update disabled");
    }
    let detector = Arc::new(Detector::from_cli(&cli, client.clone()));
    let models = detector.wait_for_models().await;
    let mut advert = detector.advert(models, &HashMap::new(), true).await;
    detector.log_advert(&advert);

    let mut backoff = Duration::from_secs(1);
    loop {
        let started = Instant::now();
        let pause = match run_connection(&endpoint, &cli, &password, &name, slots, &advert,
                                         &detector, &busy).await {
            Ok(Ended::BackendChanged) => {
                backoff = Duration::from_secs(1);
                None
            }
            Ok(Ended::BackendDown) => {
                detector.wait_for_backend().await;
                backoff = Duration::from_secs(1);
                None
            }
            Ok(Ended::Dropped) => {
                backoff = backoff_after_drop(backoff, started.elapsed());
                tracing::warn!("disconnected from the relay; reconnecting in about {}s",
                               backoff.as_secs());
                Some(backoff)
            }
            Err(err) => match err.downcast_ref::<Rejected>() {
                Some(rejected) => {
                    match rejected.hint() {
                        Some(hint) => tracing::error!("{rejected} ({hint})"),
                        None => tracing::error!("{rejected}"),
                    }
                    if rejected.is_permanent() {
                        backoff = MAX_BACKOFF;
                    }
                    Some(backoff)
                }
                None => {
                    tracing::warn!("relay connection failed: {err:#}");
                    Some(backoff)
                }
            },
        };
        if let Some(pause) = pause {
            tokio::time::sleep(jittered(pause, random_roll())).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
        // Every (re)connect registers what the backend serves now, so a
        // model pulled or swapped while the relay was away is not missed.
        let next = detector.refresh(&advert, true).await;
        if next != advert {
            detector.log_advert(&next);
            advert = next;
        }
    }
}

/// --slots held to 1..=MAX_SLOTS, and whether it had to be changed.
fn clamp_slots(requested: u32) -> (u32, bool) {
    let slots = requested.clamp(1, MAX_SLOTS);
    (slots, slots != requested)
}

/// What the worker registers with the hub.
#[derive(Clone, Debug, PartialEq)]
struct Advert {
    models: Vec<String>,
    contexts: HashMap<String, u64>,
    vision: HashMap<String, bool>,
}

fn log_advert(advert: &Advert) {
    tracing::info!("advertising {} model(s): {}", advert.models.len(), advert.models.join(", "));
    for model in &advert.models {
        match advert.contexts.get(model) {
            Some(value) => tracing::info!("context window for {model}: {value} tokens"),
            None => tracing::warn!(
                "no context window found for {model}; context-tier routes will not serve it"),
        }
    }
}

/// A model name as a loose match sees it: Ollama treats "qwen4" and
/// "qwen4:latest" as the same model, and owners do not always type the
/// case the backend reports.
fn loose_name(name: &str) -> String {
    let lower = name.trim().to_lowercase();
    match lower.strip_suffix(":latest") {
        Some(base) => base.to_string(),
        None => lower,
    }
}

/// Matches --context or --vision overrides to the advertised `models`.
/// An exact name wins; otherwise a name matches when it differs only in
/// case or a ":latest" tag. Returns the overrides keyed by the advertised
/// name, and the override names that matched no model, sorted.
fn resolve_overrides<T: Copy>(overrides: &HashMap<String, T>, models: &[String])
                              -> (HashMap<String, T>, Vec<String>) {
    let mut names: Vec<&String> = overrides.keys().collect();
    names.sort();
    let mut resolved = HashMap::new();
    let mut used = std::collections::HashSet::new();
    for model in models {
        let found = overrides.get_key_value(model).or_else(|| {
            let wanted = loose_name(model);
            names.iter().find(|name| loose_name(name) == wanted)
                .map(|name| (*name, &overrides[*name]))
        });
        if let Some((name, value)) = found {
            resolved.insert(model.clone(), *value);
            used.insert(name);
        }
    }
    let unmatched = names.into_iter().filter(|name| !used.contains(name)).cloned().collect();
    (resolved, unmatched)
}

/// Finds the models and context windows to advertise: the --models,
/// --context and --vision flags first, the backend for the rest.
struct Detector {
    client: reqwest::Client,
    backend: String,
    /// --models; empty means ask the backend.
    models: Vec<String>,
    /// --context, which wins over detection.
    contexts: HashMap<String, u64>,
    /// --vision overrides. Vision is otherwise discovered by the relay,
    /// which probes the backend through this worker's job channel.
    vision: HashMap<String, bool>,
}

impl Detector {
    fn from_cli(cli: &Cli, client: reqwest::Client) -> Self {
        let mut contexts = HashMap::new();
        for entry in &cli.context {
            match entry.split_once('=') {
                Some((model, size)) => match parse_context_size(size) {
                    Some(value) => {
                        contexts.insert(model.trim().to_string(), value);
                    }
                    None => tracing::warn!("ignoring --context {entry:?}: cannot parse the size"),
                },
                None => tracing::warn!("ignoring --context {entry:?}: expected NAME=SIZE"),
            }
        }
        let mut vision = HashMap::new();
        for entry in &cli.vision {
            match entry.split_once('=') {
                Some((model, flag)) => {
                    let capable = !matches!(flag.trim().to_ascii_lowercase().as_str(),
                        "off" | "false" | "no" | "0" | "text");
                    vision.insert(model.trim().to_string(), capable);
                }
                None => {
                    vision.insert(entry.trim().to_string(), true);
                }
            }
        }
        Detector { client, backend: cli.backend.clone(), models: cli.models.clone(),
                   contexts, vision }
    }

    /// The models to start with. Without --models this waits for the
    /// backend: a worker that starts at boot is often up before Ollama or
    /// llama-server, and it used to exit at once and stay offline.
    async fn wait_for_models(&self) -> Vec<String> {
        if !self.models.is_empty() {
            return self.models.clone();
        }
        let mut backoff = Duration::from_secs(1);
        loop {
            match detect_models(&self.client, &self.backend).await {
                Ok(models) if !models.is_empty() => return models,
                Ok(_) => tracing::warn!(
                    "the backend at {} lists no chat models yet; retrying in {}s (or pass --models)",
                    self.backend, backoff.as_secs()),
                Err(err) => tracing::warn!("{err:#}; retrying in {}s", backoff.as_secs()),
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(Duration::from_secs(30));
        }
    }

    /// The advert for `models`. A context window from --context wins; one
    /// in `known` is kept unless `recheck` asks the backend again, and is
    /// also the fallback when the backend does not answer.
    async fn advert(&self, models: Vec<String>, known: &HashMap<String, u64>,
                    recheck: bool) -> Advert {
        let (pinned, _) = resolve_overrides(&self.contexts, &models);
        let mut contexts = HashMap::new();
        for model in &models {
            let value = match (pinned.get(model), known.get(model)) {
                (Some(value), _) => Some(*value),
                (None, Some(value)) if !recheck => Some(*value),
                (None, previous) => match detect_props_context(&self.client, &self.backend, model).await {
                    Some(value) => Some(value),
                    None => detect_ollama_context(&self.client, &self.backend, model).await
                        .or(previous.copied()),
                },
            };
            if let Some(value) = value {
                contexts.insert(model.clone(), value);
            }
        }
        let (vision, _) = resolve_overrides(&self.vision, &models);
        Advert { models, contexts, vision }
    }

    /// One warning for each --context or --vision entry that names none
    /// of `models`, so a typo or a wrong tag does not vanish silently.
    fn unmatched(&self, models: &[String]) -> Vec<String> {
        let listed = models.join(", ");
        let (_, contexts) = resolve_overrides(&self.contexts, models);
        let (_, vision) = resolve_overrides(&self.vision, models);
        let flagged = contexts.into_iter().map(|name| ("context", name))
            .chain(vision.into_iter().map(|name| ("vision", name)));
        flagged.map(|(flag, name)| format!("--{flag} {name} matches no advertised model; models are: {listed}"))
            .collect()
    }

    fn log_advert(&self, advert: &Advert) {
        log_advert(advert);
        for warning in self.unmatched(&advert.models) {
            tracing::warn!("{warning}");
        }
    }

    /// The advert as the backend stands now. When the backend cannot be
    /// asked, the current models are kept: a blip must not drop them.
    async fn refresh(&self, current: &Advert, recheck: bool) -> Advert {
        let models = if !self.models.is_empty() {
            self.models.clone()
        } else {
            match detect_models(&self.client, &self.backend).await {
                Ok(models) if !models.is_empty() => models,
                Ok(_) => {
                    tracing::warn!("the backend at {} lists no chat models; keeping {}",
                        self.backend, current.models.join(", "));
                    current.models.clone()
                }
                Err(err) => {
                    tracing::warn!("{err:#}; keeping {}", current.models.join(", "));
                    current.models.clone()
                }
            }
        };
        self.advert(models, &current.contexts, recheck).await
    }

    /// Waits until the backend answers /models again, after the health
    /// check took this worker out of the pool.
    async fn wait_for_backend(&self) {
        let mut backoff = Duration::from_secs(1);
        while !backend_answers(&self.client, &self.backend, PROBE_LIMIT).await {
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
        tracing::info!("the backend at {} answers again; reconnecting", self.backend);
    }
}

/// Seconds between checks of the backend's model list while connected.
/// Env `RELAY_WORKER_MODEL_REFRESH_SECS`; 0 turns the check off. Unset or
/// unparseable values fall back to 300.
fn model_refresh_secs() -> u64 {
    parse_secs(std::env::var("RELAY_WORKER_MODEL_REFRESH_SECS").ok().as_deref(), 300)
}

/// Checks the backend every `every` and tells the connection, once, when
/// what it would advertise differs from `advert`. It runs apart from the
/// socket loop so a slow backend never holds up job frames or pings.
async fn watch_backend(detector: Arc<Detector>, advert: Advert, every: Duration,
                       changed: mpsc::Sender<()>) {
    loop {
        tokio::time::sleep(every).await;
        if detector.refresh(&advert, false).await != advert {
            let _ = changed.send(()).await;
            return;
        }
    }
}

/// Seconds between checks that the backend still answers while
/// connected. Env `RELAY_WORKER_BACKEND_CHECK_SECS`; 0 turns the check
/// off. Unset or unparseable values fall back to 30.
fn backend_check_secs() -> u64 {
    parse_secs(std::env::var("RELAY_WORKER_BACKEND_CHECK_SECS").ok().as_deref(), 30)
}

/// Health checks in a row the backend may miss before the worker leaves
/// the pool. One miss can be a blip; two mean the backend is hung.
const HEALTH_MISSES: u32 = 2;

/// Checks every `every` that the backend still answers /models, and tells
/// the connection, once, when it has missed HEALTH_MISSES checks in a row.
/// A check waits at most PROBE_LIMIT, and never longer than `every`.
///
/// No check runs while a job is in flight (`busy`). A backend that serves
/// one request at a time (single-threaded HTTP servers, some MLX and
/// Python servers) cannot answer /models while it generates, so the check
/// used to take the worker out of the pool and cut off the very answer it
/// was streaming, for any job longer than about two check periods. A job
/// has its own read timeout, and its silence check asks /models anyway.
async fn watch_health(client: reqwest::Client, backend: String, every: Duration,
                      busy: Arc<relay::autoupdate::BusyCounter>, down: mpsc::Sender<()>) {
    let limit = every.min(PROBE_LIMIT);
    let mut misses = 0;
    loop {
        tokio::time::sleep(every).await;
        if busy.load() > 0 {
            misses = 0;
            continue;
        }
        if backend_answers(&client, &backend, limit).await {
            misses = 0;
            continue;
        }
        misses += 1;
        tracing::warn!("the backend at {backend} did not answer /models within {:.1}s \
                        ({misses} of {HEALTH_MISSES})", limit.as_secs_f64());
        if misses >= HEALTH_MISSES {
            let _ = down.send(()).await;
            return;
        }
    }
}

/// Why a relay connection ended without an error.
enum Ended {
    /// The relay closed it, went silent, or a send failed.
    Dropped,
    /// The backend's models changed; reconnect at once to register them.
    BackendChanged,
    /// The backend stopped answering; reconnect once it answers again.
    BackendDown,
}

/// The longest pause between attempts to reach the relay.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// A session at least this long counts as healthy, so the next drop
/// starts the backoff again from one second.
const STABLE_SESSION: Duration = Duration::from_secs(30);

/// The pause before reconnecting after the relay dropped a session that
/// lasted `session`. A short session keeps the current backoff, so a hub
/// that closes sessions right after registering is not reconnected to
/// every second.
fn backoff_after_drop(backoff: Duration, session: Duration) -> Duration {
    if session >= STABLE_SESSION {
        Duration::from_secs(1)
    } else {
        backoff
    }
}

/// `delay` plus 0 to 25% of it, picked by `roll` in [0, 1], so workers
/// that lost the same hub do not all come back in the same second.
fn jittered(delay: Duration, roll: f64) -> Duration {
    delay.mul_f64(1.0 + 0.25 * roll.clamp(0.0, 1.0))
}

/// A random number in [0, 1), from the 53 random low bits of a v4 UUID.
fn random_roll() -> f64 {
    const BITS: u32 = 53;
    let (_, low) = uuid::Uuid::new_v4().as_u64_pair();
    (low & ((1 << BITS) - 1)) as f64 / (1u64 << BITS) as f64
}

/// How long the worker waits for the hub to answer its registration.
const REGISTER_TIMEOUT: Duration = Duration::from_secs(20);

/// The hub refused the registration with `{"error":{"code","message"}}`.
#[derive(Debug)]
struct Rejected {
    code: String,
    message: String,
}

impl Rejected {
    /// Reads a hub error frame, or None when the text is something else.
    fn parse(text: &str) -> Option<Self> {
        let value: Value = serde_json::from_str(text).ok()?;
        let error = value.get("error")?;
        let field = |key| error.get(key).and_then(Value::as_str).unwrap_or_default().to_string();
        Some(Self { code: field("code"), message: field("message") })
    }

    /// A setup mistake that a quick retry will not fix. Only a full relay
    /// can clear by itself.
    fn is_permanent(&self) -> bool {
        self.code != "relay_full"
    }

    /// What the owner should change, for the common mistakes.
    fn hint(&self) -> Option<&'static str> {
        match self.code.as_str() {
            "forbidden" => Some("check that --owner is the owner name the API key belongs to"),
            "bad_protocol" => Some("this relay-worker does not match the hub's version; update it"),
            "bad_name" => Some("pass a shorter --name"),
            _ => None,
        }
    }
}

impl std::fmt::Display for Rejected {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "relay rejected registration: {}: {}", self.code, self.message)
    }
}

impl std::error::Error for Rejected {}

/// Waits up to `wait` for the hub to confirm the registration and returns
/// the worker id. A refusal comes back as a [`Rejected`] error.
async fn await_registration<S>(ws: &mut S, wait: Duration) -> Result<String>
where S: futures::Stream<Item = Result<Message, tungstenite::Error>> + Unpin {
    let confirmed = async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Text(text))) => {
                    if let Ok(ServerFrame::Registered { id }) = serde_json::from_str::<ServerFrame>(&text) {
                        return Ok(id);
                    }
                    if let Some(rejected) = Rejected::parse(&text) {
                        return Err(rejected.into());
                    }
                }
                Some(Ok(Message::Close(_))) | None => {
                    bail!("the relay closed the connection before confirming registration");
                }
                Some(Ok(_)) => {}
                Some(Err(err)) => return Err(err.into()),
            }
        }
    };
    tokio::time::timeout(wait, confirmed).await.unwrap_or_else(|_| {
        bail!("the relay did not confirm registration within {}s", wait.as_secs())
    })
}

#[allow(clippy::too_many_arguments)]
async fn run_connection(endpoint: &str, cli: &Cli, password: &str, name: &str, slots: u32,
                        advert: &Advert, detector: &Arc<Detector>,
                        busy: &Arc<relay::autoupdate::BusyCounter>) -> Result<Ended> {
    let mut request = endpoint.into_client_request()?;
    request.headers_mut().insert("Authorization",
        HeaderValue::from_str(&format!("Bearer {password}"))?);
    let ws_config = WebSocketConfig::default()
        .max_message_size(Some(MAX_WS_MESSAGE))
        .max_frame_size(Some(MAX_WS_MESSAGE));
    let (mut ws, _response) = connect_async_with_config(request, Some(ws_config), false)
        .await.context("WebSocket handshake failed")?;

    let register = WorkerFrame::Register {
        protocol: relay::protocol::PROTOCOL,
        owner: cli.owner.clone(),
        name: name.to_string(),
        slots,
        models: advert.models.clone(),
        contexts: advert.contexts.clone(),
        vision: advert.vision.clone(),
        version: Some(env!("CARGO_PKG_VERSION").to_string()),
    };
    if ws.send(Message::text(serde_json::to_string(&register)?)).await.is_err() {
        bail!("could not send the registration frame");
    }

    let worker_id = await_registration(&mut ws, REGISTER_TIMEOUT).await?;
    tracing::info!("registered worker {worker_id} as {name} ({slots} slot(s))");
    // This build has now proven it works, so the next update may replace
    // the rollback copy with it.
    if let Ok(exe) = std::env::current_exe() {
        let exe = relay::autoupdate::canonical_exe(&exe);
        if relay::autoupdate::confirm_installed(&exe) {
            tracing::info!("update confirmed: {} registered with the relay", exe.display());
        }
    }

    let (frame_tx, mut frame_rx) = mpsc::unbounded_channel::<WorkerFrame>();
    let mut jobs: HashMap<String, JoinHandle<()>> = HashMap::new();
    let mut outbox: Vec<WorkerFrame> = Vec::new();
    let mut closed = false;
    let mut pings = tokio::time::interval(Duration::from_secs(25));
    let mut last_seen = Instant::now();
    let (changed_tx, mut changed_rx) = mpsc::channel(1);
    let refresh_secs = model_refresh_secs();
    let watcher = (refresh_secs > 0).then(|| tokio::spawn(watch_backend(
        detector.clone(), advert.clone(), Duration::from_secs(refresh_secs), changed_tx)));
    let (down_tx, mut down_rx) = mpsc::channel(1);
    let check_secs = backend_check_secs();
    let health = (check_secs > 0).then(|| tokio::spawn(watch_health(
        detector.client.clone(), cli.backend.clone(), Duration::from_secs(check_secs),
        busy.clone(), down_tx)));
    let mut backend_changed = false;
    let mut backend_down = false;
    while !closed {
        jobs.retain(|_, handle| !handle.is_finished());
        // Close for re-registration only when idle and every queued frame
        // of the last job has gone out, so no job is cut short.
        if backend_changed && jobs.is_empty() && frame_rx.is_empty() {
            break;
        }
        tokio::select! {
            Some(()) = changed_rx.recv(), if !backend_changed => {
                tracing::info!("the backend's models changed; re-registering once idle");
                backend_changed = true;
            }
            Some(()) = down_rx.recv() => {
                tracing::warn!("the backend at {} stopped answering; leaving the relay until it is back",
                               cli.backend);
                backend_down = true;
                closed = true;
            }
            incoming = ws.next() => {
                match incoming {
                    Some(Ok(Message::Text(text))) => {
                        last_seen = Instant::now();
                        match serde_json::from_str::<ServerFrame>(&text) {
                            Ok(ServerFrame::Job { id, body }) => {
                                let job_id = id.clone();
                                let tx = frame_tx.clone();
                                // Hold a busy guard for the lifetime of the
                                // job (dropped on completion or abort) so the
                                // auto-updater knows when the worker is idle.
                                // While an update installs, the job waits.
                                let busy = busy.clone();
                                let backend = cli.backend.clone();
                                let job_client = detector.client.clone();
                                let handle = tokio::spawn(async move {
                                    let _guard = busy.enter().await;
                                    proxy_job(id, body, backend, job_client, tx).await;
                                });
                                jobs.insert(job_id, handle);
                            }
                            Ok(ServerFrame::Cancel { id }) => {
                                if let Some(handle) = jobs.remove(&id) {
                                    handle.abort();
                                }
                                outbox.push(WorkerFrame::Cancelled { id });
                            }
                            Ok(ServerFrame::Registered { .. }) | Err(_) => {}
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        last_seen = Instant::now();
                        if ws.send(Message::Pong(payload)).await.is_err() {
                            closed = true;
                        }
                    }
                    Some(Ok(Message::Pong(_))) | Some(Ok(Message::Binary(_))) => {
                        last_seen = Instant::now();
                    }
                    Some(Ok(Message::Close(_))) | None | Some(Err(_)) => closed = true,
                    Some(Ok(_)) => {
                        last_seen = Instant::now();
                    }
                }
            }
            frame = frame_rx.recv() => {
                if let Some(frame) = frame {
                    outbox.push(frame);
                }
            }
            _ = pings.tick() => {
                if last_seen.elapsed() >= Duration::from_secs(75) {
                    tracing::warn!("the relay went silent; dropping the connection");
                    closed = true;
                } else if ws.send(Message::Ping(Default::default())).await.is_err() {
                    closed = true;
                }
            }
        }
        if closed {
            break;
        }
        for frame in outbox.drain(..) {
            match serde_json::to_string(&frame) {
                Ok(text) => {
                    if ws.send(Message::text(text)).await.is_err() {
                        closed = true;
                        break;
                    }
                }
                Err(_) => {
                    closed = true;
                    break;
                }
            }
        }
    }
    for task in [watcher, health].into_iter().flatten() {
        task.abort();
    }
    for (_, handle) in jobs.drain() {
        handle.abort();
    }
    if backend_down {
        let _ = ws.close(None).await;
        return Ok(Ended::BackendDown);
    }
    Ok(if closed { Ended::Dropped } else { Ended::BackendChanged })
}

/// Post-first-token decode idle limit in seconds: once the first
/// content-bearing delta has arrived, decoding is continuous (>=10 tok/s
/// fleet-wide), so silence longer than this means the backend is wedged
/// mid-generation. Env `RELAY_WORKER_DECODE_IDLE_SECS`, parsed as u64
/// seconds; 0 disables the detector. Unset or unparseable values fall
/// back to the default of 60.
fn decode_idle_secs() -> u64 {
    parse_decode_idle_secs(std::env::var("RELAY_WORKER_DECODE_IDLE_SECS").ok().as_deref())
}

/// Pure parser behind `decode_idle_secs` so the fallback rules are testable
/// without touching process-global env.
fn parse_decode_idle_secs(raw: Option<&str>) -> u64 {
    parse_secs(raw, 60)
}

/// A whole number of seconds from an environment variable, or `default`
/// when it is unset, blank or not a number.
fn parse_secs(raw: Option<&str>, default: u64) -> u64 {
    match raw.map(str::trim).filter(|value| !value.is_empty()) {
        Some(value) => value.parse().unwrap_or(default),
        None => default,
    }
}

async fn proxy_job(id: String, body: Value, backend: String, client: reqwest::Client,
                   tx: mpsc::UnboundedSender<WorkerFrame>) {
    let url = format!("{}/chat/completions", backend.trim_end_matches('/'));
    let streaming = body.get("stream").and_then(Value::as_bool).unwrap_or(false);
    let mut body = body;
    // The worker needs usage to measure the job, so it asks for it on every
    // stream. A client that did not ask gets the stream without the extra
    // usage-only chunk, as the OpenAI API would send it.
    let mut usage_tail = None;
    if streaming && body.get("stream_options").is_none() {
        body["stream_options"] = serde_json::json!({"include_usage": true});
        usage_tail = Some(UsageTailFilter::default());
    }
    let model = body.get("model").and_then(Value::as_str).unwrap_or("?").to_string();
    let job = JobLog { id: &id, model: &model, url: &url, backend: &backend, client: &client };
    tracing::debug!("job {id} started: model {model}, stream {streaming}, backend {url}");
    let started = Instant::now();
    let response = match client.post(&url).json(&body).send().await {
        Ok(response) => response,
        Err(e) => {
            let reason = if e.is_timeout() { job.silence_reason().await } else { "connect" };
            job.fail(&tx, reason, error_chain(&e));
            return;
        }
    };
    let status = response.status().as_u16();
    let content_type = response.headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("application/json")
        .split(';').next().unwrap_or("application/json")
        .trim().to_string();
    if status >= 400 {
        forward_error_reply(&job, status, content_type, response, &tx).await;
        return;
    }
    let _ = tx.send(WorkerFrame::Headers { id: id.clone(), status, content_type });

    let mut usage = StreamUsage::default();
    let mut tokens: u64 = 0;
    // Time-to-first-token for the prefill-speed measurement: elapsed when the
    // first chunk carrying output arrives (content, reasoning or tool-call
    // text; see delta_tokens). Role-only/empty deltas and the usage tail
    // count zero tokens, so they are skipped naturally.
    let mut ttft: Option<f64> = None;
    if streaming {
        let mut stream = response.bytes_stream();
        let mut buffer = String::new();
        // Post-first-token stall detector: silence BEFORE the first
        // content-bearing delta is legal prefill (large prompts take
        // minutes), so the idle timeout only arms once `added > 0` has
        // been observed (the same condition that records ttft). After
        // that, no bytes for `decode_idle` seconds means the backend is
        // wedged mid-generation — fail fast with reason "stall" so the
        // relay can fail the job over to another worker. reqwest's
        // 300s client-level read timeout remains the outer cap.
        let decode_idle = decode_idle_secs();
        let mut decoding = false;
        loop {
            let next = if decoding && decode_idle > 0 {
                match tokio::time::timeout(
                    Duration::from_secs(decode_idle),
                    stream.next(),
                ).await {
                    Ok(next) => next,
                    Err(_) => {
                        job.fail(&tx, "stall",
                                 format!("no bytes for {decode_idle}s mid-generation"));
                        return;
                    }
                }
            } else {
                stream.next().await
            };
            let Some(chunk) = next else { break; };
            let chunk = match chunk {
                Ok(chunk) => chunk,
                Err(e) => {
                    job.fail(&tx, job.read_failure(&e).await, error_chain(&e));
                    return;
                }
            };
            if chunk.is_empty() {
                continue;
            }
            let added = count_deltas(&mut buffer, &chunk, &mut usage);
            if added > 0 {
                if ttft.is_none() {
                    ttft = Some(started.elapsed().as_secs_f64());
                }
                decoding = true;
            }
            tokens += added;
            match usage_tail.as_mut() {
                Some(filter) => send_chunks(&id, &filter.push(&chunk), &tx),
                None => send_chunks(&id, &chunk, &tx),
            }
        }
        if let Some(filter) = usage_tail.as_mut() {
            send_chunks(&id, &filter.finish(), &tx);
        }
    } else {
        match response.text().await {
            Ok(text) => {
                if let Ok(value) = serde_json::from_str::<Value>(&text)
                    && let Some(report) = value.get("usage")
                {
                    harvest_usage(report, &mut usage);
                }
                tokens = usage.completion.unwrap_or(0);
                send_chunks(&id, text.as_bytes(), &tx);
            }
            Err(e) => {
                job.fail(&tx, job.read_failure(&e).await, error_chain(&e));
                return;
            }
        }
    }
    if usage.completion.is_some() {
        tokens = usage.completion.unwrap_or(tokens);
    }
    let seconds = started.elapsed().as_secs_f64();
    tracing::info!("job {id} completed: HTTP {status}, model {model}, {tokens} tokens in {seconds:.1}s");
    if tokens > 0 || usage.prompt.is_some() {
        // Prefill measurement: only meaningful when the job streamed and the
        // first content token landed strictly before the request completed.
        let ttft_secs = if streaming { ttft.filter(|t| *t < seconds) } else { None };
        let _ = tx.send(WorkerFrame::Stats {
            id: id.clone(),
            tokens,
            seconds,
            prompt_tokens: usage.prompt,
            cached_tokens: usage.cached,
            ttft_secs,
        });
    }
    let _ = tx.send(WorkerFrame::End { id });
}

/// Names a job in the worker's log, so a failure line says which job,
/// model and backend it was. Without it a crashed backend left the console
/// silent while the hub counted strikes.
struct JobLog<'a> {
    id: &'a str,
    model: &'a str,
    url: &'a str,
    /// The backend base URL and client, to check on it after a timeout.
    backend: &'a str,
    client: &'a reqwest::Client,
}

impl JobLog<'_> {
    /// Logs why the job failed on the backend's side, then sends the Error
    /// frame the hub strikes this worker on.
    fn fail(&self, tx: &mpsc::UnboundedSender<WorkerFrame>, reason: &str,
            cause: impl std::fmt::Display) {
        self.fail_with(tx, reason, cause, None);
    }

    /// Like `fail`, with the backend's own error reply on the frame, so a
    /// hub that cannot move the job to another worker still gives the
    /// caller the real status and message.
    fn fail_with(&self, tx: &mpsc::UnboundedSender<WorkerFrame>, reason: &str,
                 cause: impl std::fmt::Display, reply: Option<ErrorReply>) {
        let JobLog { id, model, url, .. } = self;
        tracing::warn!("job {id} failed ({reason}): model {model}, backend {url}: {cause}");
        let _ = tx.send(WorkerFrame::Error {
            id: id.to_string(), reason: Some(reason.to_string()), reply });
    }

    /// The Error reason for a backend reply that broke off while being read.
    async fn read_failure(&self, error: &reqwest::Error) -> &'static str {
        if error.is_timeout() { self.silence_reason().await } else { "stall" }
    }

    /// The Error reason for a backend that sent nothing until the read
    /// timeout. The hub forgives a "timeout" as a long prefill, so that is
    /// sent only while the backend still answers /models. A backend that
    /// does not is wedged (a hung GPU or driver), and "stall" strikes it.
    async fn silence_reason(&self) -> &'static str {
        if backend_answers(self.client, self.backend, PROBE_LIMIT).await {
            "timeout"
        } else {
            tracing::warn!("job {}: the backend at {} does not answer /models either", self.id,
                           self.backend);
            "stall"
        }
    }
}

/// How long a backend has to answer the /models health check.
const PROBE_LIMIT: Duration = Duration::from_secs(5);

/// An error and each of its causes, joined by ": ". A reqwest error on its
/// own only says "error sending request"; the cause says the port refused
/// or the connection reset.
fn error_chain(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        text.push_str(": ");
        text.push_str(&next.to_string());
        cause = next.source();
    }
    text
}

/// How much of a backend error body the worker reads before it decides
/// whether the backend failed or the request was bad. Error bodies are
/// small; anything past this is forwarded without being looked at.
const ERROR_PEEK: usize = 8 * 1024;

/// Handles a backend reply with an HTTP error status. A backend failure
/// (see backend_failure) becomes an Error frame with no Headers, so every
/// hub, old ones included, strikes this worker and fails the job over. A
/// caller error (bad request, context too long, unknown model) reaches the
/// client verbatim: Headers, the body, End.
async fn forward_error_reply(job: &JobLog<'_>, status: u16, content_type: String,
                             response: reqwest::Response,
                             tx: &mpsc::UnboundedSender<WorkerFrame>) {
    let mut stream = response.bytes_stream();
    let mut head = Vec::new();
    let mut read_error = None;
    while head.len() < ERROR_PEEK {
        match stream.next().await {
            Some(Ok(chunk)) => head.extend_from_slice(&chunk),
            Some(Err(e)) => {
                read_error = Some(e);
                break;
            }
            None => break,
        }
    }
    let text = String::from_utf8_lossy(&head);
    let preview: String = text.chars().take(300).collect();
    if let Some(reason) = backend_failure(status, &head) {
        let reply = ErrorReply { status, content_type, body: text.into_owned() };
        job.fail_with(tx, reason, format!("HTTP {status}: {preview}"), Some(reply));
        return;
    }
    if let Some(e) = read_error {
        job.fail(tx, job.read_failure(&e).await, format!("HTTP {status}: {}", error_chain(&e)));
        return;
    }
    let JobLog { id, model, .. } = job;
    tracing::warn!("job {id}: backend returned HTTP {status} for model {model}, \
                    passed to the client: {preview}");
    let _ = tx.send(WorkerFrame::Headers { id: id.to_string(), status, content_type });
    send_chunks(id, &head, tx);
    while let Some(chunk) = stream.next().await {
        match chunk {
            Ok(chunk) => send_chunks(id, &chunk, tx),
            Err(e) => {
                job.fail(tx, job.read_failure(&e).await, error_chain(&e));
                return;
            }
        }
    }
    let _ = tx.send(WorkerFrame::End { id: id.to_string() });
}

/// The Error reason for a backend error reply that is certainly the
/// backend's fault, or None to pass the reply on as it is. The hub's own
/// rule (is_worker_fault) decides, so both sides agree: 408, 429, 502,
/// 503, 504, or any error that names a resource failure. llama.cpp
/// reports a CUDA out-of-memory as a 400 invalid_request_error, so the
/// body matters. A plain 500 may be the request's fault (llama-server
/// sends one for a bad chat template), so it goes to the hub as it is,
/// and a current hub judges it there.
fn backend_failure(status: u16, body: &[u8]) -> Option<&'static str> {
    if !is_worker_fault(status, body) {
        return None;
    }
    let text = String::from_utf8_lossy(body).to_ascii_lowercase();
    let oom = ["out of memory", "malloc", "alloc"].iter().any(|marker| text.contains(marker));
    Some(if oom { "backend_oom" } else { "backend_status" })
}

/// Forwards response bytes as Chunk frames of at most CHUNK_SIZE bytes, the
/// largest piece the hub promises to accept. Streamed and non-streamed
/// replies both go through here: a long non-streaming answer sent as one
/// frame was refused by hubs up to 0.8.7 as a bad chunk.
fn send_chunks(id: &str, bytes: &[u8], tx: &mpsc::UnboundedSender<WorkerFrame>) {
    for piece in bytes.chunks(CHUNK_SIZE) {
        let _ = tx.send(WorkerFrame::Chunk { id: id.to_string(), data: STANDARD.encode(piece) });
    }
}

/// Drops the usage-only chunk (`choices: []`) from an SSE stream, for a
/// client that never asked for usage. Bytes pass through by whole lines, so
/// a chunk split across reads is still recognised; the blank line ending a
/// dropped event goes with it.
#[derive(Default)]
struct UsageTailFilter {
    pending: Vec<u8>,
    dropped_event: bool,
}

impl UsageTailFilter {
    /// Returns the complete lines of `chunk` (plus what was pending) that
    /// should reach the client, keeping any trailing partial line.
    fn push(&mut self, chunk: &[u8]) -> Vec<u8> {
        self.pending.extend_from_slice(chunk);
        let Some(last_newline) = self.pending.iter().rposition(|&b| b == b'\n') else {
            return Vec::new();
        };
        let rest = self.pending.split_off(last_newline + 1);
        let complete = std::mem::replace(&mut self.pending, rest);
        let mut out = Vec::with_capacity(complete.len());
        for line in complete.split_inclusive(|&b| b == b'\n') {
            let text = String::from_utf8_lossy(line);
            let text = text.trim_end_matches(['\r', '\n']);
            if self.dropped_event && text.is_empty() {
                self.dropped_event = false;
                continue;
            }
            self.dropped_event = is_usage_only(text);
            if !self.dropped_event {
                out.extend_from_slice(line);
            }
        }
        out
    }

    /// The rest of the stream once the backend is done.
    fn finish(&mut self) -> Vec<u8> {
        let rest = std::mem::take(&mut self.pending);
        let text = String::from_utf8_lossy(&rest);
        if is_usage_only(text.trim_end_matches('\r')) { Vec::new() } else { rest }
    }
}

/// True for an SSE data line whose chunk has an empty choices array.
fn is_usage_only(line: &str) -> bool {
    let Some(payload) = line.strip_prefix("data:").map(str::trim) else {
        return false;
    };
    serde_json::from_str::<Value>(payload).ok()
        .and_then(|value| value.get("choices").and_then(Value::as_array).map(Vec::is_empty))
        .unwrap_or(false)
}

#[derive(Default)]
struct StreamUsage {
    completion: Option<u64>,
    prompt: Option<u64>,
    cached: Option<u64>,
}

fn harvest_usage(report: &Value, usage: &mut StreamUsage) {
    usage.completion = report.get("completion_tokens").and_then(Value::as_u64).or(usage.completion);
    usage.prompt = report.get("prompt_tokens").and_then(Value::as_u64).or(usage.prompt);
    usage.cached = report.get("prompt_tokens_details")
        .and_then(|details| details.get("cached_tokens"))
        .and_then(Value::as_u64)
        .or(usage.cached);
}

fn count_deltas(buffer: &mut String, chunk: &[u8], usage: &mut StreamUsage) -> u64 {
    buffer.push_str(&String::from_utf8_lossy(chunk));
    let mut count = 0u64;
    let mut start = 0;
    for (idx, ch) in buffer.char_indices() {
        if ch == '\n' {
            count += delta_tokens(&buffer[start..idx], usage);
            start = idx + 1;
        }
    }
    let rest = buffer[start..].to_string();
    *buffer = rest;
    count
}

fn delta_tokens(line: &str, usage: &mut StreamUsage) -> u64 {
    let line = line.trim_end_matches('\r');
    let Some(payload) = line.strip_prefix("data:").map(str::trim) else {
        return 0;
    };
    if payload.is_empty() || payload == "[DONE]" {
        return 0;
    }
    let Ok(value) = serde_json::from_str::<Value>(payload) else {
        return 0;
    };
    if let Some(report) = value.get("usage") {
        harvest_usage(report, usage);
    }
    let Some(choices) = value.get("choices").and_then(Value::as_array) else {
        return 0;
    };
    let mut count = 0u64;
    for choice in choices {
        let Some(delta) = choice.get("delta") else {
            continue;
        };
        // Thinking models (strata) stream reasoning tokens FIRST, in
        // `delta.reasoning_content`, before any `delta.content` answer
        // token. Counting only `content` made the worker's time-to-first-
        // token swallow the whole thinking phase and left "generation
        // time" as the short answer tail — while usage.completion_tokens
        // still included the thinking tokens, so the derived decode speed
        // was wildly inflated (502 tok/s on a ~25-100 tok/s box, Doug,
        // Dec 22 2026). Reasoning deltas count as first/output tokens too.
        for key in ["content", "reasoning_content", "reasoning"] {
            let Some(content) = delta.get(key) else {
                continue;
            };
            match content {
                Value::String(text) if !text.is_empty() => count += 1,
                Value::Array(parts) => {
                    count += parts.iter()
                        .filter(|part| part.get("text").and_then(Value::as_str).is_some_and(|t| !t.is_empty()))
                        .count() as u64;
                }
                _ => {}
            }
        }
        // An agent turn may stream nothing but tool calls. Each entry that
        // carries a name or argument text is output, so ttft is recorded
        // and the decode stall detector arms for these turns too.
        if let Some(calls) = delta.get("tool_calls").and_then(Value::as_array) {
            count += calls.iter().filter(|call| tool_call_has_text(call)).count() as u64;
        }
    }
    count
}

fn tool_call_has_text(call: &Value) -> bool {
    let Some(function) = call.get("function") else {
        return false;
    };
    ["name", "arguments"].iter().any(|key| {
        function.get(*key).and_then(Value::as_str).is_some_and(|text| !text.is_empty())
    })
}

#[cfg(test)]
mod tests {
    use super::{await_registration, backend_answers, backoff_after_drop, clean_hostname,
                delta_tokens, detect_models, error_chain, jittered, parse_decode_idle_secs,
                proxy_job, random_roll, resolve_overrides, clamp_slots, MAX_BACKOFF, MAX_SLOTS,
                os_hostname, resolve_hostname, valid_server, worker_endpoint, Advert, Detector, Rejected,
                StreamUsage, UsageTailFilter, watch_health};
    use std::time::{Duration, Instant};
    use tokio_tungstenite::tungstenite::{self, Message};
    use std::collections::HashMap;
    use relay::protocol::WorkerFrame;
    use tokio::sync::mpsc;

    /// Runs one job against a fake backend that answers every request with
    /// `status` and `body`, and returns the frames the worker sent.
    async fn frames_for(status: u16, body: &str) -> Vec<WorkerFrame> {
        use axum::{http::StatusCode, routing::post, Router};
        let body = body.to_string();
        let app = Router::new().route("/v1/chat/completions", post(move || async move {
            (StatusCode::from_u16(status).unwrap(),
             [("content-type", "application/json")], body)
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (tx, mut rx) = mpsc::unbounded_channel();
        let job = serde_json::json!({"model": "m", "messages": []});
        proxy_job("j1".into(), job, backend, reqwest::Client::new(), tx).await;
        let mut frames = Vec::new();
        while let Ok(frame) = rx.try_recv() {
            frames.push(frame);
        }
        frames
    }

    /// Resolves a name from a fake environment, OS host name and machine id.
    fn name_from(env: &[(&str, &str)], os: Option<&str>, id: Option<&str>) -> String {
        resolve_hostname(
            |key| env.iter().find(|(k, _)| *k == key).map(|(_, v)| v.to_string()),
            || os.map(str::to_string),
            || id.map(str::to_string))
    }

    /// The frames a hub sends during registration, as the worker reads them.
    fn hub_says(texts: &[&str]) -> impl futures::Stream<Item = Result<Message, tungstenite::Error>> + Unpin {
        let frames: Vec<_> = texts.iter().map(|text| Ok(Message::text(text.to_string()))).collect();
        futures::stream::iter(frames)
    }

    #[tokio::test]
    async fn registration_returns_the_worker_id() {
        let mut hub = hub_says(&[r#"{"type":"registered","id":"w-7"}"#]);
        let id = await_registration(&mut hub, Duration::from_secs(20)).await.unwrap();
        assert_eq!(id, "w-7");
    }

    /// W5: a rejected registration was dropped silently, so the owner only
    /// saw "connection reset" forever with no hint of the wrong owner name.
    #[tokio::test]
    async fn a_rejected_registration_reports_the_hubs_code_and_message() {
        let mut hub = hub_says(&[r#"{"error":{"message":"This worker is not registered to that owner.","type":"invalid_request_error","code":"forbidden"}}"#]);
        let err = await_registration(&mut hub, Duration::from_secs(20)).await.unwrap_err();
        let text = format!("{err:#}");
        assert!(text.contains("forbidden"), "{text}");
        assert!(text.contains("This worker is not registered to that owner."), "{text}");
        let rejected = err.downcast_ref::<Rejected>().expect("a typed rejection");
        assert!(rejected.is_permanent());
        assert!(rejected.hint().is_some_and(|hint| hint.contains("--owner")));
    }

    #[tokio::test]
    async fn a_full_relay_is_worth_retrying_soon() {
        let mut hub = hub_says(&[r#"{"error":{"message":"The relay already has the maximum number of workers.","type":"server_error","code":"relay_full"}}"#]);
        let err = await_registration(&mut hub, Duration::from_secs(20)).await.unwrap_err();
        assert!(!err.downcast_ref::<Rejected>().unwrap().is_permanent());
    }

    /// W5: a hub that accepted the socket and never answered hung the
    /// worker forever.
    #[tokio::test(start_paused = true)]
    async fn a_silent_hub_times_out() {
        let mut hub = futures::stream::pending::<Result<Message, tungstenite::Error>>();
        let err = await_registration(&mut hub, Duration::from_secs(20)).await.unwrap_err();
        assert!(format!("{err:#}").contains("20s"), "{err:#}");
    }

    #[test]
    fn default_name_prefers_computername_then_hostname() {
        let both = [("COMPUTERNAME", "DESKTOP-A"), ("HOSTNAME", "box-b")];
        assert_eq!(name_from(&both, Some("os-c"), Some("id")), "desktop-a");
        assert_eq!(name_from(&[("HOSTNAME", "Box-B")], Some("os-c"), Some("id")), "box-b");
        // A blank variable counts as unset.
        assert_eq!(name_from(&[("COMPUTERNAME", "  ")], Some("os-c"), None), "os-c");
    }

    #[test]
    fn default_name_uses_os_hostname_when_no_variable_is_set() {
        assert_eq!(name_from(&[], Some("Aarons-MacBook-Pro.local\n"), Some("id")),
                   "aarons-macbook-pro");
        assert_eq!(name_from(&[], Some("gpu-box"), None), "gpu-box");
    }

    #[test]
    fn default_name_falls_back_to_a_stable_machine_suffix() {
        let first = name_from(&[], None, Some("4c4c4544-0042-3510-8051-b2c04f4e3332"));
        assert!(first.starts_with("worker-") && first.len() == "worker-".len() + 8, "{first}");
        assert_eq!(first, name_from(&[], Some("localhost"), Some("4c4c4544-0042-3510-8051-b2c04f4e3332")));
        assert_ne!(first, name_from(&[], None, Some("another-machine")));
        assert_eq!(name_from(&[], None, None), "worker");
    }

    /// ST-12: HOSTNAME is a shell variable that is not exported on Linux or
    /// macOS, so the real lookup is what names those machines. It must find
    /// a name on the machine running the tests, not fall through to "worker".
    #[test]
    fn os_hostname_finds_this_machines_name() {
        let name = os_hostname().expect("the OS host name");
        assert!(!name.trim().is_empty());
    }

    #[test]
    fn clean_hostname_fits_the_hub_name_limit() {
        let long = "a".repeat(100);
        assert_eq!(clean_hostname(&long).unwrap().chars().count(), 64);
        assert_eq!(clean_hostname("localhost.localdomain"), None);
        assert_eq!(clean_hostname(""), None);
    }

    /// Serves `status` and `body` on /v1/models and returns the backend URL.
    async fn models_backend(status: u16, content_type: &'static str, body: &str) -> String {
        use axum::{http::StatusCode, routing::get, Router};
        let body = body.to_string();
        let app = Router::new().route("/v1/models", get(move || async move {
            (StatusCode::from_u16(status).unwrap(), [("content-type", content_type)], body)
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        backend
    }

    #[tokio::test]
    async fn model_detection_reports_a_failed_status_and_the_url() {
        // W4: the status was ignored. A JSON error body gave an empty list
        // and "no models to advertise"; a plain 404 gave "not valid JSON".
        let cases = [(404, "text/plain", "404 page not found"),
                     (500, "application/json", r#"{"error":"boom"}"#),
                     (401, "application/json", r#"{"error":{"message":"no key"}}"#)];
        for (status, content_type, body) in cases {
            let backend = models_backend(status, content_type, body).await;
            let err = detect_models(&reqwest::Client::new(), &backend).await
                .expect_err("a failed status is an error, not an empty list");
            let text = format!("{err:#}");
            assert!(text.contains(&format!("HTTP {status}")), "{text}");
            assert!(text.contains(&format!("{backend}/models")), "{text}");
        }
        let backend = models_backend(200, "application/json",
            r#"{"data":[{"id":"b"},{"id":"a"},{"id":"b"}]}"#).await;
        assert_eq!(detect_models(&reqwest::Client::new(), &backend).await.unwrap(), ["a", "b"]);
    }

    /// A fake Ollama with `models` on /v1/models; /api/show answers with
    /// the capabilities in `capabilities`, or 404 for a model not in it.
    async fn ollama_models_backend(models: &[&str], capabilities: &[(&str, &[&str])]) -> String {
        use axum::{http::StatusCode, routing::{get, post}, Json, Router};
        let list = serde_json::json!({
            "data": models.iter().map(|id| serde_json::json!({"id": id})).collect::<Vec<_>>(),
        });
        let capabilities: HashMap<String, Vec<String>> = capabilities.iter()
            .map(|(model, caps)| (model.to_string(), caps.iter().map(|c| c.to_string()).collect()))
            .collect();
        let app = Router::new()
            .route("/v1/models", get(move || async move { Json(list) }))
            .route("/api/show", post(move |Json(body): Json<serde_json::Value>| async move {
                let model = body["model"].as_str().unwrap_or_default();
                match capabilities.get(model) {
                    Some(caps) => (StatusCode::OK, Json(serde_json::json!({
                        "model_info": {}, "capabilities": caps }))),
                    None => (StatusCode::NOT_FOUND, Json(serde_json::json!({"error": "not found"}))),
                }
            }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        backend
    }

    #[tokio::test]
    async fn embedding_models_are_not_advertised() {
        // W8: every id on /v1/models was advertised. On Ollama that
        // includes embedding models, and the alphabetically first one
        // (all-minilm) got the hub's registration benchmark, a chat
        // request it can only refuse, so no speed was ever measured.
        let backend = ollama_models_backend(
            &["qwen3:latest", "all-minilm:latest", "bge-m3:latest", "nomic-embed-text:latest",
              "llava:latest"],
            &[("qwen3:latest", &["completion", "tools"]),
              ("all-minilm:latest", &["embedding"]),
              ("bge-m3:latest", &["embedding"]),
              ("nomic-embed-text:latest", &["embedding"]),
              ("llava:latest", &["completion", "vision"])]).await;
        assert_eq!(detect_models(&reqwest::Client::new(), &backend).await.unwrap(),
                   ["llava:latest", "qwen3:latest"]);
    }

    #[tokio::test]
    async fn without_capabilities_embedding_models_are_known_by_name() {
        // An older Ollama, or a backend with no /api/show (LM Studio,
        // llama-server): fall back to the names embedding and reranking
        // models carry.
        let backend = ollama_models_backend(
            &["text-embedding-nomic-embed-text-v1.5", "bge-reranker-v2-m3", "all-MiniLM-L6-v2",
              "qwen3-8b", "jina-reranker-v2"],
            &[]).await;
        assert_eq!(detect_models(&reqwest::Client::new(), &backend).await.unwrap(), ["qwen3-8b"]);
    }

    #[tokio::test]
    async fn a_backend_blip_keeps_the_current_advert() {
        // W4: the worker now re-reads the backend while connected. A backend
        // that is briefly down must not drop the models or context windows
        // it already advertised.
        let port = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap()
            .local_addr().unwrap().port();
        let detector = Detector {
            client: reqwest::Client::new(),
            backend: format!("http://127.0.0.1:{port}/v1"),
            models: Vec::new(),
            contexts: HashMap::new(),
            vision: HashMap::from([("a".to_string(), true), ("gone".to_string(), true)]),
        };
        let current = Advert {
            models: vec!["a".to_string()],
            contexts: HashMap::from([("a".to_string(), 8192)]),
            vision: HashMap::from([("a".to_string(), true)]),
        };
        assert_eq!(detector.refresh(&current, true).await, current);
        assert_eq!(detector.refresh(&current, false).await, current);
    }

    /// A backend whose /v1/models answers 503 "loading" `loading` times,
    /// then lists the models in `lists`, one list per call (the last one
    /// repeats). Returns the backend URL.
    async fn changing_backend(loading: usize, lists: Vec<Vec<&'static str>>) -> String {
        use axum::{http::StatusCode, response::IntoResponse, routing::get, Json, Router};
        use std::sync::{atomic::{AtomicUsize, Ordering}, Arc};
        let calls = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route("/v1/models", get(move || {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            let lists = lists.clone();
            async move {
                if call < loading {
                    return (StatusCode::SERVICE_UNAVAILABLE,
                            Json(serde_json::json!({"error": {"message": "Loading model"}})))
                        .into_response();
                }
                let list = &lists[(call - loading).min(lists.len() - 1)];
                let data: Vec<_> = list.iter().map(|id| serde_json::json!({"id": id})).collect();
                Json(serde_json::json!({"data": data})).into_response()
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        backend
    }

    fn detector_for(backend: String) -> Detector {
        Detector { client: reqwest::Client::new(), backend, models: Vec::new(),
                   contexts: HashMap::new(), vision: HashMap::new() }
    }

    #[tokio::test]
    async fn startup_waits_for_a_backend_that_is_still_loading() {
        // ST-11: a worker started at login before llama-server finished
        // loading exited with one error line. It must retry instead.
        let backend = changing_backend(1, vec![vec!["qwen4"]]).await;
        let models = tokio::time::timeout(Duration::from_secs(10),
                                          detector_for(backend).wait_for_models()).await
            .expect("detection retries until the backend is ready");
        assert_eq!(models, ["qwen4"]);
    }

    #[tokio::test]
    async fn startup_waits_for_a_backend_that_is_not_listening_yet() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let detector = detector_for(format!("http://{addr}/v1"));
        let late = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            use axum::{routing::get, Json, Router};
            let app = Router::new().route("/v1/models", get(|| async {
                Json(serde_json::json!({"data": [{"id": "qwen4"}]}))
            }));
            let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
            axum::serve(listener, app).await.unwrap();
        });
        let models = tokio::time::timeout(Duration::from_secs(10), detector.wait_for_models())
            .await.expect("detection retries until the backend listens");
        assert_eq!(models, ["qwen4"]);
        late.abort();
    }

    #[tokio::test]
    async fn a_reconnect_advertises_the_backend_models_as_they_are_now() {
        // ST-11: models must be detected again on each reconnect, so a model
        // swapped while the relay was away is advertised.
        let backend = changing_backend(0, vec![vec!["old"], vec!["new", "other"]]).await;
        let detector = detector_for(backend);
        let first = detector.advert(detector.wait_for_models().await, &HashMap::new(), true).await;
        assert_eq!(first.models, ["old"]);
        let next = detector.refresh(&first, true).await;
        assert_eq!(next.models, ["new", "other"]);
    }

    /// A fake Ollama: `show` on POST /api/show, `ps` on GET /api/ps, and
    /// no llama.cpp /props. Returns the backend URL.
    async fn ollama_backend(show: serde_json::Value, ps: serde_json::Value) -> String {
        use axum::{routing::{get, post}, Json, Router};
        let app = Router::new()
            .route("/api/show", post(move || async move { Json(show) }))
            .route("/api/ps", get(move || async move { Json(ps) }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        backend
    }

    /// The context window the worker would advertise for `model`.
    async fn ollama_window(backend: String, model: &str,
                           pinned: &[(&str, u64)]) -> Option<u64> {
        let detector = Detector {
            client: reqwest::Client::new(),
            backend,
            models: Vec::new(),
            contexts: pinned.iter().map(|(name, size)| (name.to_string(), *size)).collect(),
            vision: HashMap::new(),
        };
        let advert = detector.advert(vec![model.to_string()], &HashMap::new(), true).await;
        advert.contexts.get(model).copied()
    }

    fn llama31_show(parameters: Option<&str>) -> serde_json::Value {
        let mut show = serde_json::json!({
            "model_info": {"general.architecture": "llama", "llama.context_length": 131072},
        });
        if let Some(parameters) = parameters {
            show["parameters"] = parameters.into();
        }
        show
    }

    #[tokio::test]
    async fn ollama_advertises_num_ctx_not_the_trained_maximum() {
        // W7: the worker advertised model_info's 131072, the trained
        // maximum. Ollama runs the model at num_ctx and silently cuts a
        // longer prompt, so the hub sent 100k-token requests to a worker
        // that only read the first 8k.
        let show = llama31_show(Some("num_ctx                        8192\nstop \"<|eot_id|>\""));
        let backend = ollama_backend(show, serde_json::json!({"models": []})).await;
        assert_eq!(ollama_window(backend, "llama3.1:latest", &[]).await, Some(8192));
    }

    #[tokio::test]
    async fn ollama_without_num_ctx_uses_the_loaded_window_then_the_default() {
        let loaded = serde_json::json!({"models": [
            {"name": "other:latest", "model": "other:latest", "context_length": 65536},
            {"name": "llama3.1:latest", "model": "llama3.1:latest", "context_length": 32768},
        ]});
        let backend = ollama_backend(llama31_show(None), loaded).await;
        assert_eq!(ollama_window(backend.clone(), "llama3.1:latest", &[]).await, Some(32768));
        assert_eq!(ollama_window(backend, "llama3.1", &[]).await, Some(32768),
            "a name without :latest is the same model");

        let backend = ollama_backend(llama31_show(None), serde_json::json!({"models": []})).await;
        assert_eq!(ollama_window(backend, "llama3.1:latest", &[]).await, Some(4096),
            "nothing set: Ollama's default, never the trained 131072");
    }

    #[tokio::test]
    async fn ollama_window_is_capped_at_the_trained_maximum_and_context_wins() {
        let show = serde_json::json!({
            "model_info": {"llama.context_length": 2048},
            "parameters": "num_ctx 8192",
        });
        let backend = ollama_backend(show, serde_json::json!({"models": []})).await;
        assert_eq!(ollama_window(backend.clone(), "small", &[]).await, Some(2048));
        assert_eq!(ollama_window(backend, "small", &[("small", 262144)]).await, Some(262144),
            "--context NAME=SIZE overrides detection");
    }

    #[tokio::test]
    async fn a_backend_without_api_show_gets_no_ollama_window() {
        let backend = models_backend(200, "application/json", r#"{"data":[]}"#).await;
        assert_eq!(ollama_window(backend, "m", &[]).await, None);
    }

    fn only_error(frames: &[WorkerFrame]) -> Option<&str> {
        match frames {
            [WorkerFrame::Error { reason, .. }] => reason.as_deref(),
            _ => None,
        }
    }

    #[tokio::test]
    async fn backend_out_of_memory_is_a_job_error_not_a_reply() {
        // Live bug, Dec 24 2026: llama.cpp reports a CUDA out-of-memory as a
        // 400 invalid_request_error. Passed through as Headers and End, the
        // hub saw a healthy reply and kept routing to the broken machine.
        let oom = r#"{"error":{"type":"invalid_request_error","message":"cudaMemGetInfo: out of memory"}}"#;
        let frames = frames_for(400, oom).await;
        assert_eq!(only_error(&frames), Some("backend_oom"), "{frames:?}");
    }

    #[tokio::test]
    async fn backend_server_errors_are_job_errors() {
        let crashed = r#"{"error":"llama runner process has terminated: cudaMalloc failed"}"#;
        assert_eq!(only_error(&frames_for(500, crashed).await), Some("backend_oom"));
        for (status, body) in [(503, r#"{"error":"loading model"}"#), (502, "{}"),
                               (429, "{}"), (408, "{}")] {
            let frames = frames_for(status, body).await;
            assert_eq!(only_error(&frames), Some("backend_status"), "{status}: {frames:?}");
        }
    }

    /// The Error frame carries the backend's own reply, so a job the hub
    /// cannot move still reaches its caller with the real status and
    /// message instead of a generic 502.
    #[tokio::test]
    async fn a_job_error_carries_the_backends_reply() {
        let oom = r#"{"error":{"type":"invalid_request_error","message":"cudaMemGetInfo: out of memory"}}"#;
        let frames = frames_for(400, oom).await;
        match frames.as_slice() {
            [WorkerFrame::Error { reply: Some(reply), .. }] => {
                assert_eq!(reply.status, 400);
                assert_eq!(reply.body, oom);
                assert!(reply.content_type.contains("json"), "{}", reply.content_type);
            }
            other => panic!("expected one Error frame with the reply: {other:?}"),
        }
    }

    /// A plain 500 can be the request's fault (llama-server answers a bad
    /// chat template with one), and a 501 always is. Both reach the hub as
    /// a reply, as old workers sent them, for the hub to judge.
    #[tokio::test]
    async fn a_plain_500_or_501_passes_through_as_a_reply() {
        let template = r#"{"error":{"code":500,"message":"Conversation roles must alternate user/assistant/user/assistant/...","type":"server_error"}}"#;
        for (status, body) in [(500, template), (500, "{}"), (501, r#"{"error":"not supported"}"#)] {
            let frames = frames_for(status, body).await;
            assert!(only_error(&frames).is_none(), "{status}: {frames:?}");
            assert!(matches!(frames.first(), Some(WorkerFrame::Headers { status: s, .. }) if *s == status),
                "{status}: {frames:?}");
            assert!(matches!(frames.last(), Some(WorkerFrame::End { .. })), "{status}: {frames:?}");
        }
    }

    #[tokio::test]
    async fn caller_errors_still_reach_the_client_verbatim() {
        let body = r#"{"error":{"type":"invalid_request_error","message":"context length exceeded"}}"#;
        let frames = frames_for(400, body).await;
        match frames.as_slice() {
            [WorkerFrame::Headers { status: 400, .. }, chunks @ .., WorkerFrame::End { .. }] => {
                use base64::{engine::general_purpose::STANDARD, Engine as _};
                let sent: Vec<u8> = chunks.iter().flat_map(|frame| match frame {
                    WorkerFrame::Chunk { data, .. } => STANDARD.decode(data).unwrap(),
                    other => panic!("unexpected frame {other:?}"),
                }).collect();
                assert_eq!(sent, body.as_bytes());
            }
            other => panic!("expected Headers, the body and End, got {other:?}"),
        }
    }

    /// Collects what a test logs, so it can check the worker console.
    #[derive(Clone, Default)]
    struct LogBuffer(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for LogBuffer {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Runs `work` and returns its result with every line it logged at
    /// debug and above. The tokio test runtime is single threaded, so a
    /// thread-local subscriber sees the whole job.
    async fn logged<F: std::future::Future>(work: F) -> (F::Output, String) {
        let buffer = LogBuffer::default();
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .with_max_level(tracing::Level::DEBUG)
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let output = work.await;
        drop(guard);
        let log = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        (output, log)
    }

    /// The log line that contains `needle`, or a panic showing the whole log.
    fn line_with<'a>(log: &'a str, needle: &str) -> &'a str {
        log.lines().find(|line| line.contains(needle))
            .unwrap_or_else(|| panic!("no line with {needle:?} in:\n{log}"))
    }

    /// Runs one job against a backend that sends the headers and one chunk,
    /// then drops the connection mid-body.
    async fn frames_for_broken_body(stream: bool) -> Vec<WorkerFrame> {
        use axum::{body::Body, routing::post, Router};
        let app = Router::new().route("/v1/chat/completions", post(|| async {
            let pieces = futures::stream::unfold(0, |step| async move {
                match step {
                    0 => Some((Ok(bytes_of("data: {\"choices\":[]}\n\n")), 1)),
                    1 => {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        Some((Err(std::io::Error::other("backend crashed")), 2))
                    }
                    _ => None,
                }
            });
            ([("content-type", "text/event-stream")], Body::from_stream(pieces))
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (tx, mut rx) = mpsc::unbounded_channel();
        let job = serde_json::json!({"model": "m", "messages": [], "stream": stream});
        proxy_job("j1".into(), job, backend, reqwest::Client::new(), tx).await;
        let mut frames = Vec::new();
        while let Ok(frame) = rx.try_recv() {
            frames.push(frame);
        }
        frames
    }

    fn bytes_of(text: &'static str) -> axum::body::Bytes {
        axum::body::Bytes::from_static(text.as_bytes())
    }

    #[tokio::test]
    async fn an_unreachable_backend_is_logged_with_the_job_and_the_error() {
        // A crashed llama-server: every job fails with "connect" and, before
        // this was logged, the worker console stayed silent.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let backend = format!("http://{}/v1", listener.local_addr().unwrap());
        drop(listener);
        let (tx, mut rx) = mpsc::unbounded_channel();
        let job = serde_json::json!({"model": "qwen", "messages": []});
        let ((), log) = logged(
            proxy_job("j7".into(), job, backend.clone(), reqwest::Client::new(), tx)).await;
        assert!(matches!(rx.try_recv(), Ok(WorkerFrame::Error { reason: Some(r), .. }) if r == "connect"));
        let line = line_with(&log, "job j7 failed");
        assert!(line.contains("WARN"), "{line}");
        assert!(line.contains("connect"), "{line}");
        assert!(line.contains("model qwen"), "{line}");
        assert!(line.contains(&format!("{backend}/chat/completions")), "{line}");
        assert!(line.contains("error sending request"), "{line}");
    }

    #[tokio::test]
    async fn a_backend_that_dies_mid_reply_is_logged() {
        for stream in [true, false] {
            let (frames, log) = logged(frames_for_broken_body(stream)).await;
            assert!(matches!(frames.last(), Some(WorkerFrame::Error { reason: Some(r), .. }) if r == "stall"),
                    "stream {stream}: {frames:?}");
            let line = line_with(&log, "job j1 failed");
            assert!(line.contains("stall"), "stream {stream}: {line}");
            assert!(line.contains("model m"), "stream {stream}: {line}");
        }
    }

    #[tokio::test]
    async fn job_start_and_backend_failures_name_the_model_and_status() {
        let oom = r#"{"error":{"type":"invalid_request_error","message":"cudaMemGetInfo: out of memory"}}"#;
        let (_, log) = logged(frames_for(400, oom)).await;
        let started = line_with(&log, "job j1 started");
        assert!(started.contains("model m"), "{started}");
        assert!(started.contains("stream false"), "{started}");
        let failed = line_with(&log, "job j1 failed");
        assert!(failed.contains("backend_oom"), "{failed}");
        assert!(failed.contains("HTTP 400"), "{failed}");
        assert!(failed.contains("out of memory"), "{failed}");

        let (_, log) = logged(frames_for(400, r#"{"error":"bad request"}"#)).await;
        let passed = line_with(&log, "job j1: backend returned HTTP 400");
        assert!(passed.contains("model m"), "{passed}");
    }

    #[test]
    fn error_chain_shows_every_cause() {
        #[derive(Debug)]
        struct Outer(std::io::Error);
        impl std::fmt::Display for Outer {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("error sending request")
            }
        }
        impl std::error::Error for Outer {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let error = Outer(std::io::Error::other("connection refused"));
        assert_eq!(error_chain(&error), "error sending request: connection refused");
    }

    /// The decoded bytes of every Chunk frame, in order. Panics on a Chunk
    /// the hub would refuse: empty, or over CHUNK_SIZE.
    fn chunk_bytes(frames: &[WorkerFrame]) -> Vec<u8> {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        let mut sent = Vec::new();
        for frame in frames {
            if let WorkerFrame::Chunk { data, .. } = frame {
                let piece = STANDARD.decode(data).unwrap();
                assert!(!piece.is_empty(), "the hub refuses an empty chunk");
                assert!(piece.len() <= relay::protocol::CHUNK_SIZE,
                    "the hub refuses a chunk of {} bytes", piece.len());
                sent.extend_from_slice(&piece);
            }
        }
        sent
    }

    #[tokio::test]
    async fn large_non_streaming_reply_is_split_at_chunk_size() {
        // W2: the whole reply used to go out as one Chunk frame, and the hub
        // refused anything over CHUNK_SIZE with a 502 bad_chunk.
        let body = format!(r#"{{"choices":[{{"message":{{"content":"{}"}}}}]}}"#,
                           "z".repeat(200_000));
        let frames = frames_for(200, &body).await;
        assert!(matches!(frames.first(), Some(WorkerFrame::Headers { status: 200, .. })),
            "{:?}", frames.first());
        assert!(matches!(frames.last(), Some(WorkerFrame::End { .. })), "{:?}", frames.last());
        assert_eq!(chunk_bytes(&frames), body.as_bytes());
    }

    #[tokio::test]
    async fn empty_reply_sends_no_chunk() {
        // W2: an empty body used to go out as one empty Chunk, which the hub
        // also refused. Headers then End is a complete empty reply.
        for status in [200, 400] {
            let frames = frames_for(status, "").await;
            assert!(matches!(frames.as_slice(),
                [WorkerFrame::Headers { status: s, .. }, WorkerFrame::End { .. }] if *s == status),
                "{status}: {frames:?}");
        }
    }

    #[test]
    fn usage_tail_filter_drops_only_the_usage_chunk_even_when_split() {
        let stream = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n\r\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":3}}\r\n\r\n",
            "data: [DONE]\r\n\r\n",
        );
        let expected = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\r\n\r\n",
            "data: [DONE]\r\n\r\n",
        );
        // Every split point, so a line cut across two reads is handled.
        for cut in 0..=stream.len() {
            let mut filter = UsageTailFilter::default();
            let mut out = filter.push(&stream.as_bytes()[..cut]);
            out.extend(filter.push(&stream.as_bytes()[cut..]));
            out.extend(filter.finish());
            assert_eq!(String::from_utf8(out).unwrap(), expected, "cut at {cut}");
        }
        // A stream with no trailing newline is flushed whole at the end.
        let mut filter = UsageTailFilter::default();
        assert!(filter.push(b"data: [DONE]").is_empty());
        assert_eq!(filter.finish(), b"data: [DONE]");
    }

    #[test]
    fn decode_idle_parsing_default_override_disable() {
        // Default 60s when the env var is absent or blank.
        assert_eq!(parse_decode_idle_secs(None), 60);
        assert_eq!(parse_decode_idle_secs(Some("")), 60);
        assert_eq!(parse_decode_idle_secs(Some("   ")), 60);
        // "0" disables the stall detector.
        assert_eq!(parse_decode_idle_secs(Some("0")), 0);
        // Explicit override.
        assert_eq!(parse_decode_idle_secs(Some("90")), 90);
        // Garbage falls back to the default rather than disabling.
        assert_eq!(parse_decode_idle_secs(Some("garbage")), 60);
        assert_eq!(parse_decode_idle_secs(Some("-5")), 60);
    }

    #[test]
    fn reasoning_deltas_count_as_output_tokens() {
        // Thinking models stream reasoning_content before content; it must
        // count, or time-to-first-token lands after the whole thinking
        // phase and the derived decode speed is inflated.
        let mut usage = StreamUsage::default();
        let think = r#"data: {"choices":[{"index":0,"delta":{"reasoning_content":"thinking..."}}]}"#;
        assert_eq!(delta_tokens(think, &mut usage), 1, "reasoning delta counts");
        let answer = r#"data: {"choices":[{"index":0,"delta":{"content":"hi"}}]}"#;
        assert_eq!(delta_tokens(answer, &mut usage), 1, "content delta counts");
        let empty = r#"data: {"choices":[{"index":0,"delta":{"content":""}}]}"#;
        assert_eq!(delta_tokens(empty, &mut usage), 0, "empty delta ignored");
        let done = "data: [DONE]";
        assert_eq!(delta_tokens(done, &mut usage), 0, "[DONE] ignored");
    }

    #[test]
    fn tool_call_deltas_count_as_output_tokens() {
        // An agent turn can stream only tool calls. Those deltas must count,
        // or ttft is never recorded and the decode stall detector never arms.
        let mut usage = StreamUsage::default();
        let args = r#"data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"a\""}}]}}]}"#;
        assert_eq!(delta_tokens(args, &mut usage), 1, "tool-call arguments count");
        let name = r#"data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":""}}]}}]}"#;
        assert_eq!(delta_tokens(name, &mut usage), 1, "tool-call name counts");
        let blank = r#"data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"name":"","arguments":""}}]}}]}"#;
        assert_eq!(delta_tokens(blank, &mut usage), 0, "empty tool call ignored");
        let role = r#"data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}"#;
        assert_eq!(delta_tokens(role, &mut usage), 0, "role-only delta ignored");
    }

    /// Runs one job, with a 300ms read timeout standing in for the real
    /// 300s, against a backend that accepts the request and never answers,
    /// the way a hung GPU driver leaves llama-server. With `alive` the
    /// backend still answers /models (a long prefill); without it the
    /// backend is gone by the time the worker checks.
    async fn frames_for_silent_backend(alive: bool) -> Vec<WorkerFrame> {
        use axum::{routing::{get, post}, Router};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let backend = format!("http://{}/v1", listener.local_addr().unwrap());
        if alive {
            let app = Router::new()
                .route("/v1/chat/completions", post(std::future::pending::<String>))
                .route("/v1/models", get(|| async { "{\"data\":[]}" }));
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        } else {
            // Hold the one connection open without answering, then stop
            // listening so nothing else gets through.
            tokio::spawn(async move {
                let (held, _) = listener.accept().await.unwrap();
                drop(listener);
                tokio::time::sleep(Duration::from_secs(30)).await;
                drop(held);
            });
        }
        let client = reqwest::Client::builder()
            .read_timeout(Duration::from_millis(300)).build().unwrap();
        let (tx, mut rx) = mpsc::unbounded_channel();
        let job = serde_json::json!({"model": "m", "messages": []});
        proxy_job("j1".into(), job, backend, client, tx).await;
        let mut frames = Vec::new();
        while let Ok(frame) = rx.try_recv() {
            frames.push(frame);
        }
        frames
    }

    /// W9: a backend that took the request and then went silent made the
    /// worker report "timeout", which the hub forgives as a long prefill,
    /// so a wedged machine stayed in rotation. The worker now checks the
    /// backend first: still answering is a "timeout", gone is a "stall".
    #[tokio::test]
    async fn a_silent_backend_is_a_stall_unless_it_still_answers() {
        assert_eq!(only_error(&frames_for_silent_backend(true).await), Some("timeout"));
        assert_eq!(only_error(&frames_for_silent_backend(false).await), Some("stall"));
    }

    /// A backend that answers /models with any status is alive; one that
    /// takes the connection and says nothing within the limit is not.
    #[tokio::test]
    async fn backend_answers_needs_a_reply_within_the_limit() {
        use axum::{routing::get, Router};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let alive = format!("http://{}/v1", listener.local_addr().unwrap());
        let app = Router::new().route("/v1/other", get(|| async { "" }));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::new();
        assert!(backend_answers(&client, &alive, Duration::from_secs(2)).await,
                "a 404 is still an answer");

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let hung = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((socket, _)) = listener.accept().await {
                held.push(socket);
            }
        });
        let started = Instant::now();
        assert!(!backend_answers(&client, &hung, Duration::from_millis(200)).await);
        assert!(started.elapsed() < Duration::from_secs(2), "the limit holds");
    }

    /// W9: the health check reports a backend that misses two checks in a
    /// row, and forgives one that misses every other check.
    #[tokio::test]
    async fn watch_health_reports_only_misses_in_a_row() {
        use axum::{routing::get, Router};
        use std::sync::atomic::{AtomicU32, Ordering};
        let every = Duration::from_millis(50);

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let gone = format!("http://{}/v1", listener.local_addr().unwrap());
        drop(listener);
        let (tx, mut rx) = mpsc::channel(1);
        tokio::spawn(watch_health(reqwest::Client::new(), gone, every,
                                  relay::autoupdate::BusyCounter::new(), tx));
        tokio::time::timeout(Duration::from_secs(2), rx.recv()).await
            .expect("a gone backend is reported").expect("one report");

        let calls = std::sync::Arc::new(AtomicU32::new(0));
        let app = Router::new().route("/v1/models", get(move || {
            let call = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if call % 2 == 1 {
                    std::future::pending::<()>().await;
                }
                "{\"data\":[]}"
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let flaky = format!("http://{}/v1", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let (tx, mut rx) = mpsc::channel(1);
        let watch = tokio::spawn(watch_health(reqwest::Client::new(), flaky, every,
                                              relay::autoupdate::BusyCounter::new(), tx));
        assert!(tokio::time::timeout(Duration::from_millis(800), rx.recv()).await.is_err(),
                "single misses are not reported");
        watch.abort();
    }

    /// A backend that serves one request at a time cannot answer /models
    /// while it generates. The health check used to count that as a hung
    /// backend and cut off the answer in flight (live check: the stream
    /// broke at 25s with the check every 5s). While a job runs, the check
    /// now waits; once the worker is idle it runs again.
    #[tokio::test]
    async fn watch_health_waits_while_a_job_is_in_flight() {
        let every = Duration::from_millis(50);
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let gone = format!("http://{}/v1", listener.local_addr().unwrap());
        drop(listener);
        let busy = relay::autoupdate::BusyCounter::new();
        let job = busy.enter().await;
        let (tx, mut rx) = mpsc::channel(1);
        let watch = tokio::spawn(watch_health(reqwest::Client::new(), gone, every,
                                              busy.clone(), tx));
        assert!(tokio::time::timeout(Duration::from_millis(600), rx.recv()).await.is_err(),
                "no report while the job runs");
        drop(job);
        tokio::time::timeout(Duration::from_secs(2), rx.recv()).await
            .expect("reported once the worker is idle").expect("one report");
        watch.abort();
    }

    #[test]
    fn root_urls_map_to_worker_path() {
        assert_eq!(worker_endpoint("ws://127.0.0.1:8395/").unwrap(),
                   "ws://127.0.0.1:8395/worker");
        assert_eq!(worker_endpoint("wss://relay.example.com").unwrap(),
                   "wss://relay.example.com/worker");
    }

    #[test]
    fn explicit_paths_are_kept() {
        assert_eq!(worker_endpoint("wss://relay.example.com/worker").unwrap(),
                   "wss://relay.example.com/worker");
        assert_eq!(worker_endpoint("ws://[::1]:8395/custom").unwrap(),
                   "ws://[::1]:8395/custom");
    }

    #[test]
    fn loopback_ws_and_wss_anywhere_are_valid() {
        assert!(valid_server("ws://127.0.0.1:8395/"));
        assert!(valid_server("ws://[::1]:8395/"));
        assert!(valid_server("wss://relay.example.com/worker"));
        assert!(!valid_server("ws://relay.example.com/"));
        assert!(!valid_server("http://127.0.0.1:8395/"));
    }

    #[test]
    fn the_default_server_is_one_a_local_relay_answers() {
        // ST-11: the default was wss://127.0.0.1:8395/worker, but relayd
        // serves plain HTTP, so a worker started without --server could
        // never connect to a relay on the same machine.
        use clap::Parser;
        let cli = super::Cli::try_parse_from(["relay-worker", "--owner", "me"]).unwrap();
        assert!(cli.server.starts_with("ws://"), "{}", cli.server);
        assert!(valid_server(&cli.server));
        assert_eq!(worker_endpoint(&cli.server).unwrap(), "ws://127.0.0.1:8395/worker");
    }

    /// The pauses a worker takes when the relay keeps dropping sessions
    /// that each last `session`, as the reconnect loop in main computes them.
    fn drop_pauses(session: Duration, drops: usize) -> Vec<u64> {
        let mut backoff = Duration::from_secs(1);
        (0..drops).map(|_| {
            backoff = backoff_after_drop(backoff, session);
            let pause = backoff;
            backoff = (backoff * 2).min(MAX_BACKOFF);
            pause.as_secs()
        }).collect()
    }

    #[test]
    fn short_sessions_keep_doubling_the_reconnect_backoff() {
        // A hub that registers the worker and closes at once must not get
        // a reconnect, a benchmark and probes every second.
        assert_eq!(drop_pauses(Duration::from_secs(2), 7), vec![1, 2, 4, 8, 16, 30, 30]);
        assert_eq!(drop_pauses(Duration::from_millis(29_999), 3), vec![1, 2, 4]);
    }

    #[test]
    fn a_session_of_30s_or_more_resets_the_reconnect_backoff() {
        assert_eq!(drop_pauses(Duration::from_secs(30), 3), vec![1, 1, 1]);
        assert_eq!(backoff_after_drop(MAX_BACKOFF, Duration::from_secs(3600)),
                   Duration::from_secs(1));
        assert_eq!(backoff_after_drop(Duration::from_secs(8), Duration::from_secs(5)),
                   Duration::from_secs(8));
    }

    #[test]
    fn reconnect_jitter_adds_up_to_a_quarter() {
        let delay = Duration::from_secs(8);
        assert_eq!(jittered(delay, 0.0), delay);
        assert_eq!(jittered(delay, 0.5), Duration::from_secs(9));
        assert!(jittered(delay, 0.999_999) < Duration::from_secs(10));
        // Rolls out of range are clamped, never a longer or negative pause.
        assert_eq!(jittered(delay, -1.0), delay);
        assert_eq!(jittered(delay, 7.0), Duration::from_secs(10));
        let rolls: Vec<f64> = (0..200).map(|_| random_roll()).collect();
        assert!(rolls.iter().all(|roll| (0.0..1.0).contains(roll)));
        // Workers that lost the same hub must not all pick the same pause.
        assert!(rolls.iter().any(|roll| (roll - rolls[0]).abs() > 1e-9));
    }

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|name| name.to_string()).collect()
    }

    #[test]
    fn an_override_matches_the_model_without_its_latest_tag() {
        // W14: --context qwen4=1m against a detected "qwen4:latest" was
        // dropped with no message, so the machine never got long-context
        // traffic and nothing said why.
        let overrides = HashMap::from([("qwen4".to_string(), 1_048_576u64)]);
        let (resolved, unmatched) = resolve_overrides(&overrides, &names(&["qwen4:latest"]));
        assert_eq!(resolved, HashMap::from([("qwen4:latest".to_string(), 1_048_576)]));
        assert!(unmatched.is_empty());
        // The other way round, and ignoring case, works too.
        let overrides = HashMap::from([("Qwen4:Latest".to_string(), true)]);
        let (resolved, unmatched) = resolve_overrides(&overrides, &names(&["qwen4"]));
        assert_eq!(resolved, HashMap::from([("qwen4".to_string(), true)]));
        assert!(unmatched.is_empty());
    }

    #[test]
    fn an_exact_override_wins_over_a_loose_one() {
        let overrides = HashMap::from([("qwen4".to_string(), 1u64),
                                       ("qwen4:latest".to_string(), 2u64)]);
        let (resolved, unmatched) =
            resolve_overrides(&overrides, &names(&["qwen4:latest", "qwen4"]));
        assert_eq!(resolved, HashMap::from([("qwen4:latest".to_string(), 2),
                                            ("qwen4".to_string(), 1)]));
        assert!(unmatched.is_empty());
    }

    #[test]
    fn an_override_for_no_advertised_model_is_reported() {
        let overrides = HashMap::from([("nope".to_string(), 5u64), ("qwen4".to_string(), 7)]);
        let (resolved, unmatched) = resolve_overrides(&overrides, &names(&["qwen4"]));
        assert_eq!(resolved, HashMap::from([("qwen4".to_string(), 7)]));
        assert_eq!(unmatched, ["nope"]);
        // A tag other than :latest is a different model, not a loose match.
        let overrides = HashMap::from([("qwen4:7b".to_string(), false)]);
        let (resolved, unmatched) = resolve_overrides(&overrides, &names(&["qwen4:latest"]));
        assert!(resolved.is_empty());
        assert_eq!(unmatched, ["qwen4:7b"]);
    }

    #[tokio::test]
    async fn the_advert_applies_loosely_matched_overrides() {
        // Nothing listens on the backend: the window can only come from
        // the --context override.
        let port = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap()
            .local_addr().unwrap().port();
        let detector = Detector {
            client: reqwest::Client::new(),
            backend: format!("http://127.0.0.1:{port}/v1"),
            models: Vec::new(),
            contexts: HashMap::from([("qwen4".to_string(), 1_048_576)]),
            vision: HashMap::from([("QWEN4".to_string(), true), ("gone".to_string(), true)]),
        };
        let advert = detector.advert(names(&["qwen4:latest"]), &HashMap::new(), true).await;
        assert_eq!(advert.contexts, HashMap::from([("qwen4:latest".to_string(), 1_048_576)]));
        assert_eq!(advert.vision, HashMap::from([("qwen4:latest".to_string(), true)]));
        assert_eq!(detector.unmatched(&advert.models),
                   ["--vision gone matches no advertised model; models are: qwen4:latest"]);
    }

    #[test]
    fn slots_out_of_range_are_clamped_and_reported() {
        // W14: --slots 0 or 99 was clamped with no message.
        assert_eq!(clamp_slots(4), (4, false));
        assert_eq!(clamp_slots(1), (1, false));
        assert_eq!(clamp_slots(MAX_SLOTS), (MAX_SLOTS, false));
        assert_eq!(clamp_slots(0), (1, true));
        assert_eq!(clamp_slots(99), (MAX_SLOTS, true));
    }
}
