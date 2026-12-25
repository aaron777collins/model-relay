use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};

use relay::app::{build_router, AppState, Config};
use relay::keys::KeyRegistry;
use relay::owners::Registry;
use relay::persist::{self, Flush};
use relay::scheduling::RelayCore;
use relay::usage::UsageStore;

fn main() -> Result<()> {
    // Read ./.env before the runtime starts any threads, so the quick start
    // (`cp .env.example .env`, then run relayd) works without a service
    // manager. A variable already in the environment wins.
    let env_file = relay::envfile::load(std::path::Path::new(".env"));
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,relay=debug")),
        )
        .init();
    match env_file {
        Ok(Some(loaded)) => {
            tracing::info!("read {} setting(s) from .env", loaded.set);
            if !loaded.skipped_lines.is_empty() {
                tracing::warn!("ignored .env lines that are not NAME=value: {:?}", loaded.skipped_lines);
            }
        }
        Ok(None) => {}
        Err(err) => tracing::warn!("cannot read .env, using the environment only: {err}"),
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .context("cannot start the async runtime")?;
    let result = runtime.block_on(run());
    // Every store is saved by now. Worker sockets and other tasks still
    // running are dropped rather than waited for.
    runtime.shutdown_timeout(Duration::from_secs(1));
    result
}

/// How long a stopping hub waits for requests in flight to finish.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(10);

async fn run() -> Result<()> {

    let dashboard_password = std::env::var("RELAY_DASHBOARD_PASSWORD")
        .context("RELAY_DASHBOARD_PASSWORD must be set to run the relay")?;
    if dashboard_password.trim().len() < 8 {
        anyhow::bail!("RELAY_DASHBOARD_PASSWORD must be at least 8 characters");
    }
    let api_token = std::env::var("RELAY_API_TOKEN")
        .ok()
        .map(|token| token.trim().to_string())
        .filter(|token| !token.is_empty());
    let owners_file = std::env::var("RELAY_OWNERS_FILE")
        .unwrap_or_else(|_| "data/owners.json".to_string());
    let keys_file = std::env::var("RELAY_KEYS_FILE")
        .unwrap_or_else(|_| "data/keys.json".to_string());
    let usage_file = std::env::var("RELAY_USAGE_FILE")
        .unwrap_or_else(|_| "data/usage.json".to_string());
    let bind = std::env::var("RELAY_BIND")
        .unwrap_or_else(|_| "127.0.0.1:8395".to_string());

    let registry = match Registry::open(&owners_file) {
        Ok(registry) => Arc::new(registry),
        Err(err) => anyhow::bail!("cannot open owners file {owners_file}: {}", err.message()),
    };
    let keys = match KeyRegistry::open(&keys_file) {
        Ok(keys) => Arc::new(keys),
        Err(err) => anyhow::bail!("cannot open keys file {keys_file}: {}", err.message()),
    };
    let usage = match UsageStore::open(&usage_file) {
        Ok(usage) => Arc::new(usage),
        Err(err) => anyhow::bail!("cannot open usage file {usage_file}: {err}"),
    };
    let ledger_file = std::env::var("RELAY_LEDGER_FILE")
        .unwrap_or_else(|_| "data/ledger.json".to_string());
    let ledger = match relay::ledger::LedgerStore::open(&ledger_file) {
        Ok(ledger) => Arc::new(ledger),
        Err(err) => anyhow::bail!("cannot open ledger file {ledger_file}: {err}"),
    };
    // Contribution / exchange system (spec Dec 18 2026): rolling-window exchange
    // ledger, rolling-window availability scores, and abuse-pattern monitor.
    // Kept separate from the legacy permanent-credit ledger above.
    let exchange_file = std::env::var("RELAY_EXCHANGE_FILE")
        .unwrap_or_else(|_| "data/exchange.json".to_string());
    let exchange = match relay::exchange::ExchangeStore::open(&exchange_file) {
        Ok(store) => Arc::new(store),
        Err(err) => anyhow::bail!("cannot open exchange file {exchange_file}: {err}"),
    };
    let availability_file = std::env::var("RELAY_AVAILABILITY_FILE")
        .unwrap_or_else(|_| "data/availability.json".to_string());
    let availability = match relay::availability::AvailabilityStore::open(&availability_file) {
        Ok(store) => Arc::new(store),
        Err(err) => anyhow::bail!("cannot open availability file {availability_file}: {err}"),
    };
    let abuse_file = std::env::var("RELAY_ABUSE_FILE")
        .unwrap_or_else(|_| "data/abuse.json".to_string());
    let abuse = match relay::abuse::AbuseMonitor::open(&abuse_file) {
        Ok(monitor) => Arc::new(monitor),
        Err(err) => anyhow::bail!("cannot open abuse file {abuse_file}: {err}"),
    };
    let worker_state_file = std::env::var("RELAY_WORKER_STATE_FILE")
        .unwrap_or_else(|_| "data/worker-state.json".to_string());
    let worker_state = match relay::worker_state::WorkerStateStore::open(&worker_state_file) {
        Ok(store) => Arc::new(store),
        Err(err) => anyhow::bail!("cannot open worker state file {worker_state_file}: {err}"),
    };
    // These stores change memory only; the savers write them every few
    // seconds off the runtime, and once more when the process is told to
    // stop. Availability is the largest file and changes least, so it is
    // written less often.
    let mut stores: Vec<(&'static str, Arc<dyn Flush>, Duration)> = vec![
        ("usage", usage.clone(), Duration::from_secs(5)),
        ("worker state", worker_state.clone(), Duration::from_secs(5)),
        ("ledger", ledger.clone(), Duration::from_secs(5)),
        ("exchange ledger", exchange.clone(), Duration::from_secs(5)),
        ("abuse monitor", abuse.clone(), Duration::from_secs(5)),
        ("availability", availability.clone(), Duration::from_secs(15)),
        // Lookups save last-used times at most once a minute themselves.
        ("API keys", keys.clone(), Duration::from_secs(60)),
    ];
    // Comms capture + failover (Dec 22 2026). RELAY_COMMS_LOG=0 disables the
    // capture log entirely (entries are still counted in memory by the core,
    // but nobody consumes them). Defaults mirror the ledger's path pattern.
    let comms_enabled = std::env::var("RELAY_COMMS_LOG")
        .unwrap_or_else(|_| "1".to_string())
        .trim() != "0";
    let comms_file = std::env::var("RELAY_COMMS_FILE")
        .unwrap_or_else(|_| "data/comms.json".to_string());
    let comms_keep: usize = std::env::var("RELAY_COMMS_KEEP").ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(500);
    let comms_cap: usize = std::env::var("RELAY_COMMS_CAP").ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(8192);
    let failover_attempts: u32 = std::env::var("RELAY_FAILOVER_ATTEMPTS").ok()
        .and_then(|value| value.trim().parse().ok())
        .filter(|attempts| *attempts <= 10)
        .unwrap_or(2);
    let (comms_tx, mut comms_rx) =
        tokio::sync::mpsc::unbounded_channel::<relay::comms::CommsEntry>();
    let comms = if comms_enabled {
        let store = Arc::new(relay::comms::CommsStore::new(
            comms_keep, comms_cap, Some(std::path::PathBuf::from(&comms_file))));
        match store.load() {
            Ok(count) if count > 0 =>
                tracing::info!("loaded {count} comms log entries from {comms_file}"),
            Ok(_) => {}
            Err(err) => tracing::warn!("ignoring comms log {comms_file}: {err}"),
        }
        // Drain task: one entry per chat lease attempt, from the core to the
        // store; the periodic saver flushes it to disk.
        tokio::spawn({
            let drain = store.clone();
            async move {
                while let Some(entry) = comms_rx.recv().await {
                    drain.record(entry);
                }
            }
        });
        stores.push(("comms log", store.clone(), Duration::from_secs(60)));
        store
    } else {
        // Disabled: the receiver is dropped, so the core's sends are no-ops.
        drop(comms_rx);
        Arc::new(relay::comms::CommsStore::new(0, 0, None))
    };
    for (name, store, every) in &stores {
        persist::spawn_saver(name, store.clone(), *every);
    }
    let core = RelayCore::new(usage.clone(), ledger.clone(), exchange, availability, abuse,
                              worker_state, comms_tx, failover_attempts);
    let releases_dir = std::env::var("RELAY_RELEASES_DIR")
        .unwrap_or_else(|_| "data/releases".to_string());
    let releases = match relay::releases::ReleaseStore::open(&releases_dir) {
        Ok(store) => Arc::new(store),
        Err(err) => anyhow::bail!("cannot open releases directory {releases_dir}: {err}"),
    };
    tracing::info!("worker releases directory: {releases_dir}");
    if let Ok(raw) = std::env::var("RELAY_COOLDOWN_MINUTES") {
        match raw.trim().parse::<u64>() {
            Ok(minutes) => {
                core.cooldown_minutes.store(minutes, std::sync::atomic::Ordering::Relaxed);
                tracing::info!("worker cache-affinity cooldown set to {minutes} minutes");
            }
            Err(err) => tracing::warn!("ignoring invalid RELAY_COOLDOWN_MINUTES {raw:?}: {err}"),
        }
    }
    let admin_owners: Vec<String> = std::env::var("RELAY_ADMIN_OWNERS")
        .unwrap_or_default()
        .split(',')
        .map(|name| name.trim().to_lowercase())
        .filter(|name| !name.is_empty())
        .collect();
    let public_url = relay::app::public_url_from_vars(|name| std::env::var(name).ok());
    tracing::info!("public URL for emailed links and agent instructions: {public_url}");
    let mail = match relay::mail::Mailer::from_env() {
        Ok(Some(mailer)) => {
            tracing::info!("transactional mail enabled (verification + reset emails) via {}", mailer.server());
            Some(mailer)
        }
        Ok(None) => {
            tracing::warn!("RELAY_SMTP_USER/RELAY_SMTP_PASSWORD not set, so verification and reset emails are DISABLED");
            None
        }
        Err(err) => {
            tracing::warn!("{err}, so verification and reset emails are DISABLED");
            None
        }
    };
    let state = AppState::new(
        core,
        registry,
        keys,
        usage,
        ledger,
        releases,
        comms,
        Config { dashboard_password, api_token, admin_owners, public_url },
        mail,
    );

    let listener = tokio::net::TcpListener::bind(&bind).await
        .with_context(|| format!("cannot bind to {bind}"))?;
    tracing::info!("model-relay listening on {bind}");
    // Watch for the signal from the start, so one that comes early is kept.
    let (stop_tx, stop_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        stop_signal().await;
        let _ = stop_tx.send(true);
    });
    let stopping = || {
        let mut stop_rx = stop_rx.clone();
        async move {
            let _ = stop_rx.wait_for(|stop| *stop).await;
        }
    };
    // On a stop signal the server takes no new connections and waits for
    // requests in flight. A worker's websocket does not hold it open, but a
    // long streamed reply could, so the wait is capped.
    let server = axum::serve(listener, build_router(state)).with_graceful_shutdown(stopping());
    let served = tokio::select! {
        served = server => served.context("server error"),
        _ = async { stopping().await; tokio::time::sleep(DRAIN_TIMEOUT).await } => {
            tracing::warn!("requests still running after {}s are cut off", DRAIN_TIMEOUT.as_secs());
            Ok(())
        }
    };
    tracing::info!("stopping: saving every store");
    for (name, store, _) in stores {
        persist::flush_off_runtime(name, store).await;
    }
    served
}

/// Resolves on Ctrl-C, or on SIGTERM where there is one (service managers
/// stop the hub with SIGTERM). A signal that cannot be watched never fires.
async fn stop_signal() {
    let ctrl_c = async {
        if tokio::signal::ctrl_c().await.is_err() {
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        use tokio::signal::unix::{signal, SignalKind};
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                terminate.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
