use std::sync::Arc;

use anyhow::{Context, Result};

use relay::app::{build_router, AppState, Config};
use relay::keys::KeyRegistry;
use relay::owners::Registry;
use relay::scheduling::RelayCore;
use relay::usage::UsageStore;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,relay=debug")),
        )
        .init();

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
    let state = AppState::new(
        RelayCore::new(usage.clone()),
        registry,
        keys,
        usage,
        Config { dashboard_password, api_token },
    );

    let listener = tokio::net::TcpListener::bind(&bind).await
        .with_context(|| format!("cannot bind to {bind}"))?;
    tracing::info!("model-relay listening on {bind}");
    axum::serve(listener, build_router(state)).await.context("server error")?;
    Ok(())
}