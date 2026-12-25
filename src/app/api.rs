use std::sync::Arc;
use std::time::Instant;

use axum::body::{to_bytes, Body, Bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use futures::Stream;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;

use super::{authenticate, epoch_secs, error_response, Auth, AppState};
use crate::protocol::{
    parse_route_tokens, RelayError, RouteOptions, MAX_REQUEST, SPEED_FASTEST, SPEED_SLOWEST,
};
use crate::scheduling::{Activity, Downstream, JobKind, Lease, RelayCore, Session};

/// Cancels a chat request's job on the worker if the client goes away.
///
/// Created as soon as the job is dispatched and kept until the answer ends,
/// so it covers the whole request: the prefill window (Headers are held
/// until the first content byte, so nothing reaches the client yet), the
/// streamed body, and any failover in between. It holds the session rather
/// than one lease, so on drop it cancels whichever attempt is live, not a
/// lease that a failover already gave up.
struct SessionGuard {
    core: Arc<RelayCore>,
    session: Option<Arc<Session>>,
}

impl SessionGuard {
    fn new(core: Arc<RelayCore>, session: Arc<Session>) -> Self {
        Self { core, session: Some(session) }
    }

    /// The answer is over (finished or failed): nothing to cancel.
    fn release(mut self) {
        self.session = None;
    }
}

impl Drop for SessionGuard {
    fn drop(&mut self) {
        if let Some(session) = self.session.take() {
            self.core.client_gone(&session);
        }
    }
}

/// The `x-relay-preference` header overrides the `/fast/` or `/slow/` path
/// prefix. It takes the prefix words (`fast`, `slow`) or the long forms
/// (`fastest`, `slowest`); any other value is ignored.
fn preference_for(headers: &HeaderMap, options: RouteOptions) -> String {
    if let Some(value) = headers.get("x-relay-preference").and_then(|v| v.to_str().ok()) {
        match value.trim().to_ascii_lowercase().as_str() {
            "slow" | SPEED_SLOWEST => return SPEED_SLOWEST.to_string(),
            "fast" | SPEED_FASTEST => return SPEED_FASTEST.to_string(),
            _ => {}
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

/// Add the finished request to the dashboard's activity ring. `lease` is the
/// attempt that served (or failed) it, None when no worker was ever assigned.
fn record(state: &AppState, session: &Session, started: Instant, status: u16,
          lease: Option<&Arc<Lease>>) {
    let (client, cache_key) = match session.cache_key.as_deref() {
        Some(key) => (Some(state.core.client_number(key)), Some(key.to_string())),
        None => (None, None),
    };
    let id = state.core.record_completion(Activity {
        timestamp: epoch_secs(),
        model: session.model.clone(),
        preference: session.preference.clone(),
        caller: session.caller.clone(),
        client,
        cache_key,
        status,
        worker: lease.map(|lease| lease.worker.clone()).unwrap_or_default(),
        worker_name: lease.map(|lease| lease.worker_name.clone()).unwrap_or_default(),
        ms: started.elapsed().as_millis() as u64,
        id: 0,
        tokens: None,
        secs: None,
        ttft: None,
        queue_ms: None,
        select_ms: None,
        cache_ms: None,
    }, status);
    // Feature B: tie the activity entry to the lease so its Stats frame
    // enriches it, whichever of the two arrives first.
    if let Some(lease) = lease {
        state.core.link_activity(lease, id);
    }
}

/// Name the worker that served (or failed) this request, so a client or an
/// operator can find a misbehaving machine from the response alone:
/// `X-Relay-Worker` (id) and `X-Relay-Attempts` when failover needed more
/// than one try go to every caller. `X-Relay-Worker-Name` is a machine name,
/// so it goes only to the relay's owner (an admin owner), never to guests or
/// ordinary keys.
fn with_worker(mut response: Response, lease: &Lease, show_name: bool) -> Response {
    let headers = response.headers_mut();
    if let Ok(value) = HeaderValue::from_str(&lease.worker) {
        headers.insert("x-relay-worker", value);
    }
    if show_name {
        // A worker name may hold any character. Non-ASCII goes out as raw
        // UTF-8 bytes; control characters cannot go in a header at all, so
        // they become '?' and the machine can still be found by name.
        let name: String = lease.worker_name.chars()
            .map(|c| if c.is_control() { '?' } else { c })
            .collect();
        if let Ok(value) = HeaderValue::from_bytes(name.as_bytes()) {
            headers.insert("x-relay-worker-name", value);
        }
    }
    if lease.attempt > 1 {
        headers.insert("x-relay-attempts", HeaderValue::from(lease.attempt));
    }
    response
}

/// The body of an answer whose headers have already gone out.
///
/// A failure from here on (a worker Error frame, a worker disconnect, the
/// reaper, a preempt) can no longer change the status, so it must not end
/// the body cleanly: a client would take the partial answer for the whole
/// one. The stream yields an error instead, which makes hyper abort the
/// response (no final chunk), and an SSE answer first gets an OpenAI-style
/// `data: {"error":...}` event saying why.
fn downstream_stream(rx: mpsc::Receiver<Downstream>, guard: SessionGuard, sse: bool)
    -> impl Stream<Item = Result<Bytes, std::io::Error>> {
    enum Step {
        Open(mpsc::Receiver<Downstream>, SessionGuard),
        Abort(String),
        Done,
    }
    futures::stream::unfold(Step::Open(rx, guard), move |step| async move {
        let (mut rx, guard) = match step {
            Step::Open(rx, guard) => (rx, guard),
            Step::Abort(message) => {
                // Yield once first, so hyper flushes what it has buffered
                // (the headers, the last chunks, the error event) before
                // the error drops the connection.
                tokio::task::yield_now().await;
                return Some((Err(std::io::Error::other(message)), Step::Done));
            }
            Step::Done => return None,
        };
        let err = loop {
            match rx.recv().await {
                Some(Downstream::Chunk(chunk)) => {
                    return Some((Ok(Bytes::from(chunk)), Step::Open(rx, guard)));
                }
                Some(Downstream::End) => {
                    guard.release();
                    return None;
                }
                Some(Downstream::Failed(err)) => {
                    guard.release();
                    break err;
                }
                Some(Downstream::Moved(_)) | Some(Downstream::Headers { .. }) => continue,
                // The session holds the sender, so this is not expected;
                // if it happens the answer is still incomplete.
                None => break RelayError::new(502, "backend_error",
                    "The answer ended before it was complete."),
            }
        };
        tracing::warn!(code = err.code, "answer failed after it began; aborting the response");
        let event = if sse { format!("data: {}\n\n", err.payload()) } else { String::new() };
        // An empty chunk is skipped by hyper, so a JSON answer goes straight
        // to the abort.
        Some((Ok(Bytes::from(event)), Step::Abort(err.message)))
    })
}

/// Liveness. `persistence_ok` is false while a store file cannot be saved
/// (see `crate::persist::persistence_ok`); the hub still serves meanwhile.
pub async fn healthz() -> Response {
    Json(json!({"status": "ok", "persistence_ok": crate::persist::persistence_ok()})).into_response()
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
        .map(|(id, context, vision)| {
            let mut entry = json!({"id": id, "object": "model", "owned_by": "relay"});
            if vision {
                entry["vision"] = json!(true);
            }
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

/// True when any message carries an image content part (OpenAI `image_url`
/// format, including `input_audio`-style arrays and plain-string shorthands).
/// This inspects structure only to classify the request — content is never
/// stored, same posture as cache-key derivation.
fn request_needs_vision(body: &Value) -> bool {
    let Some(messages) = body.get("messages").and_then(Value::as_array) else {
        return false;
    };
    messages.iter().any(|message| {
        match message.get("content") {
            Some(Value::Array(parts)) => parts.iter().any(|part| {
                part.get("type").and_then(Value::as_str) == Some("image_url")
            }),
            _ => false,
        }
    })
}

/// Derive a sticky-cache key for clients that never send `x-relay-cache-key`.
///
/// The messages array is the conversation's only identity, so we hash it here
/// instead of requiring a header. We hash the first NON-system message (the
/// opening user turn): system prompts are harness boilerplate that would
/// collapse every conversation onto one key, and hashing the full history
/// would change on every appended turn and re-pin each time. The opening turn
/// is also the start of what a backend prefix cache stores, so an append-only
/// conversation keeps hitting the warm worker.
///
/// Collisions are benign: two conversations that open identically share a key
/// and therefore share a worker's prefix cache — correct, not harmful. The
/// content is hashed and discarded (key -> LRU map only); nothing is stored.
fn derive_cache_key(model: &str, body: &Value) -> String {
    let Some(messages) = body.get("messages").and_then(Value::as_array) else {
        return String::new();
    };
    // Skip system messages: harnesses send the same system prompt for every
    // conversation, so including it would collapse all of them onto one key.
    // Hash ONLY the first non-system message (the opening user turn). It is
    // conversation-specific, and unlike a window that includes the first
    // assistant reply it is stable from turn 1 onward — the reply does not
    // exist yet on the first request, so any window containing it would
    // re-pin the conversation when the reply arrives.
    let mut hasher = Sha256::new();
    hasher.update(model.as_bytes());
    let mut hashed = false;
    for message in messages {
        if message.get("role").and_then(Value::as_str) == Some("system") {
            continue;
        }
        hasher.update(serde_json::to_vec(message).unwrap_or_default());
        hashed = true;
        break;
    }
    if !hashed {
        return String::new();
    }
    hex::encode(hasher.finalize())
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
        // Master dashboard session and guests carry no owner identity.
        Auth::Admin(_) | Auth::Guest => None,
    };
    // Machine names are for the relay's owner only.
    let show_name = match &auth {
        Auth::Admin(_) => true,
        Auth::Owner(owner) | Auth::ApiKey(owner, _) =>
            crate::app::dashboard::is_admin_owner(&state, &owner.name),
        Auth::Guest => false,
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
    let mut parsed: Value = match serde_json::from_slice(&bytes) {
        Ok(value) => value,
        Err(_) => return error_response(
            RelayError::new(400, "invalid_json", "The request body is not valid JSON.")),
    };
    // Oversized inline images are downscaled (JPEG, long side capped) before
    // routing so the prompt fits the body budget and the worker frame cheaply.
    // Decoding and resizing a photo is long CPU work, so it runs on the
    // blocking pool: inline, it would stall this runtime thread and every
    // stream, ping and frame routed through it.
    if request_needs_vision(&parsed) {
        let job = tokio::task::spawn_blocking(move || {
            let downscaled = crate::images::downscale_images(&mut parsed);
            (parsed, downscaled)
        });
        let downscaled;
        (parsed, downscaled) = match job.await {
            Ok(done) => done,
            Err(_) => return error_response(
                RelayError::new(500, "image_processing", "Failed to process the request's images.")),
        };
        if downscaled > 0 {
            tracing::debug!(images = downscaled, "downscaled inline images in chat request");
        }
    }
    let model = match parsed.get("model").and_then(Value::as_str) {
        Some(model) => model.to_string(),
        None => return error_response(
            RelayError::new(400, "missing_model", "A model is required.")),
    };
    let preference = preference_for(&headers, options);
    let cache_key = headers.get("x-relay-cache-key")
        .and_then(|v| v.to_str().ok()).map(str::to_string)
        .or_else(|| {
            let derived = derive_cache_key(&model, &parsed);
            if derived.is_empty() { None } else { Some(derived) }
        });
    let vision = request_needs_vision(&parsed);
    // Pinned chat (dashboard "Chat" button): the popup sends
    // X-Relay-Worker: <id> so every turn of the conversation lands on that
    // exact backend — its prefix cache warms up turn over turn and the
    // dashboard's cache table shows the hit rate climb live.
    let pinned = headers.get("x-relay-worker")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|id| !id.is_empty())
        .map(str::to_string);
    if let Some(pin) = pinned.as_deref()
        && !state.core.has_worker(pin)
    {
        return error_response(RelayError::new(404, "no_such_worker",
            "No such worker is connected to the relay."));
    }
    // Own-server exemption (Doug, Dec 16): an owner's own connected workers
    // are always theirs to use — no credit, freshness, or utilization gate
    // applies when the request would be served by their own machine. The
    // surplus gate only governs drawing on OTHER people's capacity.
    let own_capacity_online = caller.as_deref()
        .is_some_and(|caller| state.core.has_unpaused_worker_for(caller));
    // Contribution gate (spec Dec 18 2026 §13; unified Dec 21 2026 §5.4):
    // a member drawing on NETWORK capacity must either have a verified
    // contributing node online (within the disconnect grace period) OR hold
    // earned credits (positive canonical earned-credits number = exchange
    // balance + contribution spendable). Owners with their own capacity
    // online are always exempt (Doug's Dec 16 rule, kept). Availability-based
    // admission is bounded by the scheduler's availability share; the credit
    // class claims capacity first there.
    if let Some(caller) = caller.as_deref()
        && !own_capacity_online
    {
        let contributing = state.core.availability.is_online(caller);
        let has_credits = state.core.earned_credits(caller) > 0.0;
        if !contributing && !has_credits {
            return error_response(RelayError::new(403, "no_contribution_access",
                "Contribution required: connect a verified node or earn credits to use network capacity."));
        }
    }
    // Opt-in per-request relay_stats SSE event: only the explicit
    // `x-relay-stats: 1` header enables it; everything else is unchanged.
    let stats_optin = headers.get("x-relay-stats")
        .and_then(|v| v.to_str().ok())
        .map(|v| v.trim() == "1")
        .unwrap_or(false);
    let (session, rx) = Session::with_pin(
        pinned, caller, key_id, options.min_context, preference.clone(), cache_key, vision,
        model.clone(), parsed, JobKind::Chat, stats_optin);
    let started = Instant::now();
    let lease = match state.core.reserve(session.clone(), allow_preempt,
                                         crate::scheduling::WAIT, None).await {
        Ok(lease) => lease,
        Err(err) => {
            record(&state, &session, started, err.status, None);
            return error_response(err);
        }
    };
    if let Err(err) = state.core.dispatch(&lease) {
        record(&state, &session, started, err.status, Some(&lease));
        return with_worker(error_response(err), &lease, show_name);
    }
    let guard = SessionGuard::new(state.core.clone(), session.clone());
    decision_response(&state, &session, lease, rx, guard, started, show_name).await
}

/// Wait for the worker's answer and turn it into the HTTP response. `lease`
/// is the current attempt: a failover hands over the replacement lease
/// (`Downstream::Moved`), and everything after that (the activity entry,
/// its stats, the worker headers, cancelling on client disconnect) belongs
/// to the replacement. `guard` cancels the live job if the client goes
/// away, from here until the answer ends.
async fn decision_response(state: &AppState, session: &Session, mut lease: Arc<Lease>,
                           mut rx: mpsc::Receiver<Downstream>, guard: SessionGuard,
                           started: Instant, show_name: bool) -> Response {
    let (status, content_type) = loop {
        let err = match tokio::time::timeout(crate::scheduling::JOB, rx.recv()).await {
            Ok(Some(Downstream::Headers { status, content_type })) => break (status, content_type),
            Ok(Some(Downstream::Moved(next))) => {
                lease = next;
                continue;
            }
            Ok(Some(Downstream::Failed(err))) => {
                guard.release();
                err
            }
            Ok(Some(Downstream::Chunk(_))) | Ok(Some(Downstream::End)) => state.core.backend_failed(),
            Ok(None) | Err(_) => RelayError::new(504, "timeout", "The worker did not respond in time."),
        };
        record(state, session, started, err.status, Some(&lease));
        return with_worker(error_response(err), &lease, show_name);
    };
    record(state, session, started, status, Some(&lease));
    let sse = content_type.trim_start().to_ascii_lowercase().starts_with("text/event-stream");
    let stream = downstream_stream(rx, guard, sse);
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    let content_type = HeaderValue::from_str(&content_type)
        .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream"));
    let mut builder = Response::builder()
        .status(status)
        .header(axum::http::header::CONTENT_TYPE, content_type);
    if sse {
        // A buffering reverse proxy (nginx and friends) would otherwise hold
        // the stream until it ends.
        builder = builder
            .header(axum::http::header::CACHE_CONTROL, "no-cache")
            .header("x-accel-buffering", "no");
    }
    match builder.body(Body::from_stream(stream)) {
        Ok(response) => with_worker(response, &lease, show_name),
        Err(_) => error_response(
            RelayError::new(500, "response_build", "Failed to build the response.")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn preference_with_header(value: &str, options: RouteOptions) -> String {
        let mut headers = HeaderMap::new();
        headers.insert("x-relay-preference", value.parse().unwrap());
        preference_for(&headers, options)
    }

    #[test]
    fn preference_header_accepts_the_path_prefix_words() {
        let default = RouteOptions::default();
        assert_eq!(preference_with_header("slow", default), SPEED_SLOWEST);
        assert_eq!(preference_with_header("fast", default), SPEED_FASTEST);
        assert_eq!(preference_with_header("slowest", default), SPEED_SLOWEST);
        assert_eq!(preference_with_header("fastest", default), SPEED_FASTEST);
        assert_eq!(preference_with_header(" SLOW ", default), SPEED_SLOWEST);
        // The header overrides the path prefix.
        let slow_path = RouteOptions { slowest: true, ..default };
        assert_eq!(preference_with_header("fast", slow_path), SPEED_FASTEST);
        // An unknown value falls back to the path prefix.
        assert_eq!(preference_with_header("medium", slow_path), SPEED_SLOWEST);
        assert_eq!(preference_with_header("medium", default), SPEED_FASTEST);
    }

    #[test]
    fn derived_key_is_stable_for_appends() {
        let turn1 = json!({"model": "m", "messages": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "hello"}
        ]});
        let turn2 = json!({"model": "m", "messages": [
            {"role": "system", "content": "sys"},
            {"role": "user", "content": "hello"},
            {"role": "assistant", "content": "hi there"},
            {"role": "user", "content": "how are you"}
        ]});
        let a = derive_cache_key("m", &turn1);
        let b = derive_cache_key("m", &turn2);
        assert_eq!(a, b, "appending turns must not change the derived key");
        assert_eq!(a.len(), 64, "hex sha256");
    }

    #[test]
    fn derived_key_ignores_system_boilerplate() {
        // Same harness system prompt + same first user message => same key
        let one = json!({"messages": [
            {"role": "system", "content": "You are a helpful assistant."},
            {"role": "user", "content": "hello"}
        ]});
        let two = json!({"messages": [
            {"role": "system", "content": "You are a helpful assistant."},
            {"role": "user", "content": "hello"}
        ]});
        assert_eq!(derive_cache_key("m", &one), derive_cache_key("m", &two));
        // Different system prompt, same user opening => STILL same key
        // (system content is skipped entirely).
        let three = json!({"messages": [
            {"role": "system", "content": "完全不同的提示词"},
            {"role": "user", "content": "hello"}
        ]});
        assert_eq!(derive_cache_key("m", &one), derive_cache_key("m", &three));
        // Only-system messages => no key (falls back to plain ranking).
        let sys_only = json!({"messages": [
            {"role": "system", "content": "sys"}
        ]});
        assert!(derive_cache_key("m", &sys_only).is_empty());
    }

    #[test]
    fn derived_key_separates_models_and_openings() {
        let base = json!({"messages": [
            {"role": "user", "content": "hello"}
        ]});
        let other_opening = json!({"messages": [
            {"role": "user", "content": "hi"}
        ]});
        let m = derive_cache_key("model-a", &base);
        let n = derive_cache_key("model-b", &base);
        let o = derive_cache_key("model-a", &other_opening);
        assert_ne!(m, n, "different models must differ");
        assert_ne!(m, o, "different openings must differ");
    }

    #[test]
    fn vision_detected_from_image_url_parts() {
        let with_image = json!({"messages": [
            {"role": "user", "content": [
                {"type": "text", "text": "look"},
                {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAA"}}
            ]}
        ]});
        let text_only = json!({"messages": [
            {"role": "user", "content": "just words"}
        ]});
        let mixed_roles = json!({"messages": [
            {"role": "user", "content": "first"},
            {"role": "assistant", "content": "second"},
            {"role": "user", "content": [
                {"type": "image_url", "image_url": {"url": "https://x/y.png"}}
            ]}
        ]});
        assert!(request_needs_vision(&with_image));
        assert!(request_needs_vision(&mixed_roles));
        assert!(!request_needs_vision(&text_only));
        assert!(!request_needs_vision(&json!({})));
    }

    #[test]
    fn derived_key_empty_without_messages() {
        let no_messages = json!({"model": "m"});
        assert!(derive_cache_key("m", &no_messages).is_empty());
    }

    /// The worker headers for a lease on a worker with this name.
    fn worker_headers(name: &str, attempt: u32) -> HeaderMap {
        let (session, _rx) = Session::new(None, None, 0, SPEED_FASTEST.to_string(), None,
                                          false, "m".to_string(), json!({}), JobKind::Chat);
        let mut lease = Lease::new(session, "worker-id-1".to_string());
        lease.worker_name = name.to_string();
        lease.attempt = attempt;
        with_worker(StatusCode::OK.into_response(), &lease, true).headers().clone()
    }

    #[test]
    fn worker_headers_name_the_worker() {
        let headers = worker_headers("gpu-box", 1);
        assert_eq!(headers["x-relay-worker"], "worker-id-1");
        assert_eq!(headers["x-relay-worker-name"], "gpu-box");
        assert!(headers.get("x-relay-attempts").is_none(), "one attempt: no header");
        assert_eq!(worker_headers("gpu-box", 3)["x-relay-attempts"], "3");
    }

    #[test]
    fn worker_name_header_survives_odd_names() {
        // Non-ASCII goes out as its UTF-8 bytes.
        let headers = worker_headers("Gérard's PC", 1);
        assert_eq!(headers["x-relay-worker-name"].as_bytes(), "Gérard's PC".as_bytes());
        // Control characters cannot go in a header. They become '?' so the
        // machine can still be found by name.
        let headers = worker_headers("gpu\tbox\u{7}\u{7f}\u{85}", 1);
        assert_eq!(headers["x-relay-worker"], "worker-id-1");
        assert_eq!(headers["x-relay-worker-name"], "gpu?box???");
    }
}
