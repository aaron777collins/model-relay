use std::convert::Infallible;
use std::sync::Arc;
use std::time::Instant;

use axum::body::{to_bytes, Body};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::Stream;
use serde_json::{json, Value};
use tokio::sync::mpsc;

use super::{authenticate, epoch_secs, error_response, Auth, AppState};
use crate::protocol::{
    parse_route_tokens, RelayError, RouteOptions, MAX_REQUEST, SPEED_FASTEST, SPEED_SLOWEST,
};
use crate::scheduling::{Activity, Downstream, JobKind, Lease, RelayCore, Session};

pub struct LeaseGuard {
    core: Option<Arc<RelayCore>>,
    lease: Option<Arc<Lease>>,
}

impl LeaseGuard {
    fn new(core: Arc<RelayCore>, lease: Arc<Lease>) -> Self {
        Self { core: Some(core), lease: Some(lease) }
    }
    fn release(mut self) {
        self.core = None;
        self.lease = None;
    }
}

impl Drop for LeaseGuard {
    fn drop(&mut self) {
        if let (Some(core), Some(lease)) = (self.core.take(), self.lease.take()) {
            core.abandon(&lease);
        }
    }
}

fn preference_for(headers: &HeaderMap, options: RouteOptions) -> String {
    if let Some(value) = headers.get("x-relay-preference").and_then(|v| v.to_str().ok()) {
        let value = value.trim().to_ascii_lowercase();
        if value == SPEED_SLOWEST {
            return SPEED_SLOWEST.to_string();
        }
        if value == SPEED_FASTEST {
            return SPEED_FASTEST.to_string();
        }
    }
    if options.slowest {
        SPEED_SLOWEST.to_string()
    } else {
        SPEED_FASTEST.to_string()
    }
}

fn route_options(path: &str, suffix: &[&str]) -> Option<RouteOptions> {
    let segments: Vec<&str> = path.split('/').filter(|segment| !segment.is_empty()).collect();
    if segments.len() < suffix.len() || &segments[segments.len() - suffix.len()..] != suffix {
        return None;
    }
    let prefix = &segments[..segments.len() - suffix.len()];
    if prefix.len() > 2 {
        return None;
    }
    let tokens: Vec<String> = prefix.iter().map(|segment| segment.to_string()).collect();
    parse_route_tokens(&tokens)
}

fn not_found() -> axum::response::Response {
    error_response(RelayError::new(404, "not_found", "No such endpoint."))
}

fn record(state: &AppState, session: &Session, worker: &str, started: Instant, status: u16) {
    state.core.record_completion(Activity {
        timestamp: epoch_secs(),
        model: session.model.clone(),
        preference: session.preference.clone(),
        caller: session.caller.clone(),
        status,
        worker: worker.to_string(),
        ms: started.elapsed().as_millis() as u64,
    }, status);
}

fn downstream_stream(rx: mpsc::Receiver<Downstream>, guard: LeaseGuard)
    -> impl Stream<Item = Result<axum::body::Bytes, Infallible>> {
    use axum::body::Bytes;
    futures::stream::unfold((rx, Some(guard)), |(mut rx, guard)| async move {
        loop {
            match rx.recv().await {
                Some(Downstream::Chunk(chunk)) => {
                    return Some((Ok(Bytes::from(chunk)), (rx, guard)));
                }
                Some(Downstream::End) => {
                    if let Some(guard) = guard {
                        guard.release();
                    }
                    return None;
                }
                Some(Downstream::Failed(_)) => return None,
                Some(Downstream::Moved) | Some(Downstream::Headers { .. }) => continue,
                None => return None,
            }
        }
    })
}

pub async fn healthz() -> Response {
    Json(json!({"status": "ok"})).into_response()
}

pub async fn list_models(State(state): State<AppState>, request: Request) -> Response {
    let (parts, _) = request.into_parts();
    let headers = parts.headers;
    if let Err(err) = authenticate(&state, &headers) {
        return error_response(err);
    }
    let Some(options) = route_options(parts.uri.path(), &["v1", "models"]) else {
        return not_found();
    };
    let data: Vec<Value> = state.core.models_with_context(options.min_context).into_iter()
        .map(|(id, context)| {
            let mut entry = json!({"id": id, "object": "model", "owned_by": "relay"});
            if context > 0 {
                // `min_context` is the relay's original key (used by tier routing).
                // `context_length` is the standard OpenAI-compatible key that
                // generic clients (Hermes, most chat UIs) probe for — without it
                // they fall back to family defaults and under-report the window.
                // NOTE: this is the largest window any connected worker serves;
                // tier tokens (/256k/...) remain the way to *require* a floor.
                entry["min_context"] = json!(context);
                entry["context_length"] = json!(context);
            }
            entry
        })
        .collect();
    Json(json!({"object": "list", "data": data})).into_response()
}

pub async fn chat_completions(State(state): State<AppState>, request: Request) -> Response {
    let (parts, body) = request.into_parts();
    let headers = parts.headers;
    let path = parts.uri.path().to_string();
    let auth = match authenticate(&state, &headers) {
        Ok(auth) => auth,
        Err(err) => return error_response(err),
    };
    let Some(options) = route_options(&path, &["v1", "chat", "completions"]) else {
        return not_found();
    };
    let caller = match &auth {
        Auth::Owner(owner) => Some(owner.name.clone()),
        Auth::ApiKey(owner, _) => Some(owner.name.clone()),
        Auth::Guest => None,
    };
    let key_id = match &auth {
        Auth::ApiKey(_, id) => Some(id.clone()),
        _ => None,
    };
    let allow_preempt = caller.is_some();
    let bytes = match to_bytes(body, MAX_REQUEST).await {
        Ok(bytes) => bytes,
        Err(_) => return error_response(
            RelayError::new(413, "payload_too_large", "The request body is too large.")),
    };
    let parsed: Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => return error_response(
            RelayError::new(400, "invalid_json", "The request body is not valid JSON.")),
    };
    let model = match parsed.get("model").and_then(Value::as_str) {
        Some(model) => model.to_string(),
        None => return error_response(
            RelayError::new(400, "missing_model", "A model is required.")),
    };
    let preference = preference_for(&headers, options);
    let cache_key = headers.get("x-relay-cache-key")
        .and_then(|v| v.to_str().ok()).map(str::to_string);
    let (session, rx) = Session::new(
        caller, key_id, options.min_context, preference.clone(), cache_key, model.clone(),
        parsed, JobKind::Chat);
    let started = Instant::now();
    let lease = match state.core.reserve(session.clone(), allow_preempt,
                                         crate::scheduling::WAIT, None).await {
        Ok(lease) => lease,
        Err(err) => {
            record(&state, &session, "", started, err.status);
            return error_response(err);
        }
    };
    if let Err(err) = state.core.dispatch(&lease) {
        record(&state, &session, &lease.worker, started, err.status);
        return error_response(err);
    }
    decision_response(&state, &session, &lease, rx, started).await
}

async fn decision_response(state: &AppState, session: &Session, lease: &Arc<Lease>,
                           mut rx: mpsc::Receiver<Downstream>, started: Instant) -> Response {
    let (status, content_type, stream) = loop {
        match tokio::time::timeout(crate::scheduling::JOB, rx.recv()).await {
            Ok(Some(Downstream::Headers { status, content_type })) => {
                record(state, session, &lease.worker, started, status);
                let guard = LeaseGuard::new(state.core.clone(), lease.clone());
                break (status, content_type, downstream_stream(rx, guard));
            }
            Ok(Some(Downstream::Failed(err))) => {
                record(state, session, &lease.worker, started, err.status);
                return error_response(err);
            }
            Ok(Some(Downstream::Moved)) => continue,
            Ok(Some(Downstream::Chunk(_))) | Ok(Some(Downstream::End)) => {
                let err = state.core.backend_failed();
                record(state, session, &lease.worker, started, err.status);
                return error_response(err);
            }
            Ok(None) | Err(_) => {
                let err = RelayError::new(504, "timeout", "The worker did not respond in time.");
                record(state, session, &lease.worker, started, err.status);
                return error_response(err);
            }
        }
    };
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_type = axum::http::HeaderValue::from_str(&content_type)
        .unwrap_or_else(|_| axum::http::HeaderValue::from_static("application/octet-stream"));
    let mut builder = Response::builder().status(status);
    if let Some(map) = builder.headers_mut() {
        map.insert(axum::http::header::CONTENT_TYPE, content_type);
    }
    match builder.body(Body::from_stream(stream)) {
        Ok(response) => response,
        Err(_) => error_response(
            RelayError::new(500, "response_build", "Failed to build the response.")),
    }
}