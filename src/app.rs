use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;

use axum::routing::{delete, get, post};
use axum::Router;

use crate::keys::{KeyRegistry, KeysError};
use crate::owners::{Owner, Registry, RegistryError};
use crate::protocol::{constant_time_eq, RelayError};
use crate::scheduling::RelayCore;
use crate::usage::UsageStore;

mod api;
mod dashboard;
mod worker;

pub use api::{chat_completions, list_models, healthz};
pub use dashboard::{dashboard_status, dashboard_logout, create_owner, delete_owner,
                    reset_owner_password, dashboard_login, create_key, revoke_key};
pub use worker::worker_upgrade;

pub fn epoch_secs() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64()).unwrap_or_default()
}

#[derive(Clone)]
pub struct Config {
    pub dashboard_password: String,
    pub api_token: Option<String>,
}

#[derive(Clone)]
pub struct AppState {
    pub core: Arc<RelayCore>,
    pub registry: Arc<Registry>,
    pub keys: Arc<KeyRegistry>,
    pub usage: Arc<UsageStore>,
    pub config: Arc<Config>,
}

impl AppState {
    pub fn new(core: Arc<RelayCore>, registry: Arc<Registry>, keys: Arc<KeyRegistry>,
               usage: Arc<UsageStore>, config: Config) -> Self {
        Self { core, registry, keys, usage, config: Arc::new(config) }
    }
}

pub enum Auth {
    Owner(Owner),
    ApiKey(Owner, String),
    Guest,
}

pub fn bearer(headers: &HeaderMap) -> Option<&str> {
    let value = headers.get(AUTHORIZATION)?.to_str().ok()?;
    let token = value.strip_prefix("Bearer ").unwrap_or(value).trim();
    if token.is_empty() {
        None
    } else {
        Some(token)
    }
}

pub fn authenticate(state: &AppState, headers: &HeaderMap) -> Result<Auth, RelayError> {
    let token = bearer(headers)
        .ok_or_else(|| RelayError::new(401, "unauthorized", "A bearer token is required."))?;
    if let Some((key_id, owner)) = state.keys.resolve(token) {
        if let Some(owner) = state.registry.get(&owner) {
            return Ok(Auth::ApiKey(owner, key_id));
        }
    }
    if let Some(owner) = state.registry.resolve(token) {
        return Ok(Auth::Owner(owner));
    }
    if let Some(api) = state.config.api_token.as_deref() {
        if constant_time_eq(token.as_bytes(), api.as_bytes()) {
            return Ok(Auth::Guest);
        }
    }
    Err(RelayError::new(401, "unauthorized", "The provided credentials are not valid."))
}

pub fn error_response(err: RelayError) -> Response {
    let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    (status, Json(err.payload())).into_response()
}

pub fn registry_response(err: RegistryError) -> Response {
    let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = json!({"error": {"message": err.message(), "type": "invalid_request_error", "code": err.code()}});
    (status, Json(body)).into_response()
}

pub fn keys_response(err: KeysError) -> Response {
    let status = StatusCode::from_u16(err.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let body = json!({"error": {"message": err.message(), "type": "invalid_request_error", "code": err.code()}});
    (status, Json(body)).into_response()
}

pub fn unauthorized(message: &str) -> Response {
    error_response(RelayError::new(401, "unauthorized", message))
}

pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/worker", get(worker_upgrade))
        .route("/healthz", get(healthz))
        .route("/", get(index_page))
        .route("/static/relay.css", get(relay_css))
        .route("/static/relay.js", get(relay_js))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/fast/v1/chat/completions", post(chat_completions))
        .route("/slow/v1/chat/completions", post(chat_completions))
        .route("/{p1}/v1/chat/completions", post(chat_completions))
        .route("/{p1}/{p2}/v1/chat/completions", post(chat_completions))
        .route("/v1/models", get(list_models))
        .route("/{p1}/v1/models", get(list_models))
        .route("/{p1}/{p2}/v1/models", get(list_models))
        .route("/api/status", get(dashboard_status))
        .route("/api/login", post(dashboard_login))
        .route("/api/logout", post(dashboard_logout))
        .route("/api/owners", post(create_owner))
        .route("/api/owners/{name}", delete(delete_owner))
        .route("/api/owners/{name}/password", post(reset_owner_password))
        .route("/api/keys", post(create_key))
        .route("/api/keys/{key_id}", delete(revoke_key))
        .with_state(state)
}

const INDEX_HTML: &str = include_str!("../static/index.html");
const RELAY_CSS: &str = include_str!("../static/relay.css");
const RELAY_JS: &str = include_str!("../static/relay.js");

fn asset(body: &'static str, content_type: &'static str) -> Response {
    ([(axum::http::header::CONTENT_TYPE, content_type)], body).into_response()
}

async fn index_page() -> Response {
    asset(INDEX_HTML, "text/html; charset=utf-8")
}

async fn relay_css() -> Response {
    asset(RELAY_CSS, "text/css; charset=utf-8")
}

async fn relay_js() -> Response {
    asset(RELAY_JS, "text/javascript; charset=utf-8")
}