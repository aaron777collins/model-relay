use std::sync::{Arc, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use axum::body::Bytes;
use axum::extract::State;
use axum::http::header::AUTHORIZATION;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use serde_json::json;
use sha2::{Digest, Sha256};

use axum::routing::{delete, get, post};
use axum::Router;

use crate::keys::{KeyRegistry, KeysError};
use crate::mail::Mailer;
use crate::owners::{Owner, Registry, RegistryError};
use crate::protocol::{constant_time_eq, RelayError};
use crate::scheduling::RelayCore;
use crate::usage::UsageStore;

mod api;
mod dashboard;
mod release;
mod worker;

pub use api::{chat_completions, list_models, healthz};
pub use dashboard::{dashboard_status, dashboard_logout, create_owner, delete_owner,
                    reset_owner_password, dashboard_login, dashboard_owner_login,
                    signup_owner, dashboard_me, create_key, revoke_key,
                    verify_email, resend_verification, forgot_password, reset_password,
                    toggle_worker_pause, reset_worker_stats, set_cooldown,
                    rediscover_vision, reprobe_worker_vision,
                    signup_agent, verify_email_code, get_agent_key, comms_log};
pub use release::{worker_release_manifest, release_binary};
pub use worker::worker_upgrade;

pub fn epoch_secs() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64()).unwrap_or_default()
}

#[derive(Clone)]
pub struct Config {
    pub dashboard_password: String,
    pub api_token: Option<String>,
    /// Owner names with full admin visibility (RELAY_ADMIN_OWNERS,
    /// comma-separated). Everyone else logs into a scoped per-user view.
    pub admin_owners: Vec<String>,
    /// Public base URL used in emailed links (RELAY_PUBLIC_URL).
    pub public_url: String,
}

/// Where emailed links and agent instructions point when RELAY_PUBLIC_URL is
/// not set. A self-hosted hub must set it, or its links lead here.
pub const DEFAULT_PUBLIC_URL: &str = "https://openmytoken.com";

/// RELAY_PUBLIC_URL, looked up through `get`: trimmed, without a trailing
/// slash, and the default when unset or blank.
pub fn public_url_from_vars(get: impl Fn(&str) -> Option<String>) -> String {
    get("RELAY_PUBLIC_URL")
        .map(|url| url.trim().trim_end_matches('/').to_string())
        .filter(|url| !url.is_empty())
        .unwrap_or_else(|| DEFAULT_PUBLIC_URL.to_string())
}

#[derive(Clone)]
pub struct AppState {
    pub core: Arc<RelayCore>,
    pub registry: Arc<Registry>,
    pub keys: Arc<KeyRegistry>,
    pub usage: Arc<UsageStore>,
    pub ledger: Arc<crate::ledger::LedgerStore>,
    /// Worker release directory scanner (manifest + binary downloads).
    pub releases: Arc<crate::releases::ReleaseStore>,
    /// Comms log (request/reply capture for the admin dashboard). The
    /// construction lives in relayd; this declaration is the HTTP layer's.
    pub comms: Arc<crate::comms::CommsStore>,
    pub config: Arc<Config>,
    /// Transactional mailer (verification + reset emails). None when SMTP
    /// credentials are not configured; handlers degrade gracefully.
    pub mail: Option<Arc<Mailer>>,
}

impl AppState {
    #[allow(clippy::too_many_arguments)]
    pub fn new(core: Arc<RelayCore>, registry: Arc<Registry>, keys: Arc<KeyRegistry>,
               usage: Arc<UsageStore>, ledger: Arc<crate::ledger::LedgerStore>,
               releases: Arc<crate::releases::ReleaseStore>,
               comms: Arc<crate::comms::CommsStore>,
               config: Config, mail: Option<Mailer>) -> Self {
        Self { core, registry, keys, usage, ledger, releases, config: Arc::new(config),
               mail: mail.map(Arc::new), comms }
    }
}

pub enum Auth {
    /// Admin dashboard session (master password). Sees the whole network.
    Admin(Owner),
    /// Owner dashboard session (cookie-based). Sees only their own data
    /// (keys, usage, contribution stats) unless they are an admin owner.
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

/// Dashboard session cookie value ("relay_session=<token>"), if present.
fn dashboard_session(headers: &HeaderMap) -> Option<String> {
    let cookies = headers.get(axum::http::header::COOKIE)?.to_str().ok()?;
    cookies.split(';').find_map(|pair| {
        let mut parts = pair.splitn(2, '=');
        match (parts.next(), parts.next()) {
            (Some(key), Some(value)) if key.trim() == "relay_session" => {
                Some(value.trim().to_string())
            }
            _ => None,
        }
    })
}

/// Resolve the dashboard session cookie to its owner, if valid. Owner
/// sessions are per-user (issued by /api/login-owner); the shared master
/// password remains the admin fallback (full network visibility).
fn resolve_dashboard_session(state: &AppState, headers: &HeaderMap) -> Option<Owner> {
    let token = dashboard_session(headers)?;
    state.registry.resolve_session(&token)
}

/// True when the request carries a valid dashboard session cookie (master
/// password OR any owner session). The chat popup windows are served behind
/// this cookie, so they may use the OpenAI endpoints without entering a
/// bearer token (the signed-in user IS the authenticated caller there).
/// Usage is not attributed to any API key.
pub fn has_dashboard_session(state: &AppState, headers: &HeaderMap) -> bool {
    use sha2::{Digest, Sha256};
    let expected = hex::encode(Sha256::digest(state.config.dashboard_password.as_bytes()));
    if dashboard_session(headers).is_some_and(|token| {
        constant_time_eq(token.as_bytes(), expected.as_bytes())
    }) {
        return true;
    }
    resolve_dashboard_session(state, headers).is_some()
}

pub fn authenticate(state: &AppState, headers: &HeaderMap) -> Result<Auth, RelayError> {
    let Some(token) = bearer(headers) else {
        // No bearer token: fall back to a valid dashboard session cookie.
        // A signed-in owner's chat window carries their identity (usage is
        // attributed to them); the master-password session stays guest-
        // attributed for legacy compatibility.
        if let Some(owner) = resolve_dashboard_session(state, headers) {
            return Ok(Auth::Owner(owner));
        }
        if has_dashboard_session(state, headers) {
            return Ok(Auth::Guest);
        }
        return Err(RelayError::new(401, "unauthorized",
            "A bearer token is required."));
    };
    if let Some((key_id, owner)) = state.keys.resolve(token) {
        if let Some(owner) = state.registry.get(&owner) {
            return Ok(Auth::ApiKey(owner, key_id));
        }
    }
    // Owner passwords are NO LONGER accepted as bearer credentials (Doug,
    // Dec 16: "the login token thing is a disaster. Just remove it").
    // Machine access is API keys only (relay-...); humans sign in with
    // name + password via /api/login-owner.
    if let Some(api) = state.config.api_token.as_deref() {
        if constant_time_eq(token.as_bytes(), api.as_bytes()) {
            return Ok(Auth::Guest);
        }
    }
    Err(RelayError::new(401, "unauthorized",
        "The provided credentials are not valid. Use an API key (relay-...) for machine access."))
}

pub fn error_response(err: RelayError) -> Response {
    let status = StatusCode::from_u16(err.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut resp = (status, Json(err.payload())).into_response();
    if let Some(secs) = err.retry_after {
        resp.headers_mut().insert(axum::http::header::RETRY_AFTER, secs.into());
    }
    resp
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
        .route("/api/worker-release", get(worker_release_manifest))
        .route("/releases/{name}", get(release_binary))
        .route("/", get(index_page))
        .route("/download", get(downloads_page))
        .route("/download.html", get(downloads_page))
        .route("/llms.txt", get(llms_txt))
        .route("/static/relay.css", get(relay_css))
        .route("/static/relay.js", get(relay_js))
        .route("/static/img/swap-your-tokens.webp", get(swap_your_tokens_img))
        .route("/static/img/token-swap-explainer.mp4", get(token_swap_explainer_video))
        .route("/static/img/logo-light.png", get(logo_light_img))
        .route("/static/img/logo-dark.png", get(logo_dark_img))
        .route("/favicon.ico", get(favicon_ico))
        .route("/README.md", get(readme_doc))
        .route("/docs/HOW-TO-ADD-A-WORKER.md", get(worker_guide_doc))
        .route("/docs/HOW-TO-SETUP-A-SERVER.md", get(server_guide_doc))
        .route("/docs/STRATA-NODE-SETUP-GUIDE.md", get(strata_guide_doc))
        .route("/docs/AGENT-ONBOARDING.md", get(agent_onboarding_doc))
        .route("/docs/HOW-TOKENS-ARE-EARNED-AND-EXCHANGED.md", get(tokens_guide_doc))
        .route("/docs/ADVANCED.md", get(advanced_doc))
        .route("/chat.html", get(chat_window))
        .route("/v1/chat/completions", post(chat_completions))
        .route("/fast/v1/chat/completions", post(chat_completions))
        .route("/slow/v1/chat/completions", post(chat_completions))
        .route("/{p1}/v1/chat/completions", post(chat_completions))
        .route("/{p1}/{p2}/v1/chat/completions", post(chat_completions))
        .route("/v1/models", get(list_models))
        .route("/{p1}/v1/models", get(list_models))
        .route("/{p1}/{p2}/v1/models", get(list_models))
        .route("/api/status", get(dashboard_status))
        .route("/api/comms", get(comms_log))
        .route("/api/login", post(dashboard_login))
        .route("/api/login-owner", post(dashboard_owner_login))
        .route("/api/logout", post(dashboard_logout))
        .route("/api/me", get(dashboard_me))
        .route("/api/owners", post(create_owner))
        .route("/api/signup", post(signup_owner))
        .route("/api/signup-agent", post(signup_agent))
        .route("/verify-email", get(verify_email))
        .route("/api/verify-email-code", post(verify_email_code))
        .route("/reset-password", get(reset_password_page))
        .route("/api/resend-verification", post(resend_verification))
        .route("/api/forgot-password", post(forgot_password))
        .route("/api/reset-password", post(reset_password))
        .route("/api/owners/{name}", delete(delete_owner))
        .route("/api/owners/{name}/password", post(reset_owner_password))
        .route("/api/keys", post(create_key))
        .route("/api/agent-key", post(get_agent_key))
        .route("/api/keys/{key_id}", delete(revoke_key))
        .route("/api/workers/{worker_id}/toggle", post(toggle_worker_pause))
        .route("/api/workers/{worker_id}/reset-stats", post(reset_worker_stats))
        .route("/api/settings/cooldown", post(set_cooldown))
        .route("/api/workers/vision/rediscover", post(rediscover_vision))
        .route("/api/workers/{worker_id}/vision", post(reprobe_worker_vision))
        .with_state(state)
}

const INDEX_HTML: &str = include_str!("../static/index.html");
const DOWNLOADS_HTML: &str = include_str!("../static/downloads.html");
const CHAT_HTML: &str = include_str!("../static/chat.html");
const RESET_HTML: &str = include_str!("../static/reset.html");

// The pages link relay.css and relay.js without a version, so the browser
// must check them on every load or it keeps running the last deploy's code.
// Their ETag makes that check a body-less 304 when nothing changed.
static RELAY_CSS: Embedded = Embedded::new(include_bytes!("../static/relay.css"),
                                           "text/css; charset=utf-8", "no-cache");
static RELAY_JS: Embedded = Embedded::new(include_bytes!("../static/relay.js"),
                                          "text/javascript; charset=utf-8", "no-cache");

// Images and the video change rarely, and the video and its poster are
// linked with ?v= to force a fresh copy. A day in the browser cache saves
// the 8 MB video on every visit.
const IMAGE_CACHE: &str = "public, max-age=86400";
static SWAP_YOUR_TOKENS_WEBP: Embedded = Embedded::new(
    include_bytes!("../static/img/swap-your-tokens.webp"), "image/webp", IMAGE_CACHE);
static TOKEN_SWAP_EXPLAINER_MP4: Embedded = Embedded::new(
    include_bytes!("../static/img/token-swap-explainer.mp4"), "video/mp4", IMAGE_CACHE);
static LOGO_LIGHT_PNG: Embedded = Embedded::new(
    include_bytes!("../static/img/logo-light.png"), "image/png", IMAGE_CACHE);
static LOGO_DARK_PNG: Embedded = Embedded::new(
    include_bytes!("../static/img/logo-dark.png"), "image/png", IMAGE_CACHE);
static FAVICON_ICO: Embedded = Embedded::new(
    include_bytes!("../static/favicon.ico"), "image/x-icon", IMAGE_CACHE);

fn asset(body: &'static str, content_type: &'static str) -> Response {
    ([(axum::http::header::CONTENT_TYPE, content_type)], body).into_response()
}

async fn index_page() -> Response {
    asset(INDEX_HTML, "text/html; charset=utf-8")
}

/// Public "Share your machine" page: human-readable download buttons for the
/// worker binaries already published in the releases directory (rendered
/// client-side from /api/worker-release), plus a one-command quickstart.
async fn downloads_page() -> Response {
    asset(DOWNLOADS_HTML, "text/html; charset=utf-8")
}

/// llms.txt — the convention AI agents fetch first to discover a site's
/// machine-readable entry points. Kept in sync with the docs routes above.
const LLMS_TXT: &str = "\
# OpenMyToken

> OpenMyToken is an open network for sharing AI compute. Machines join the \
pool with their own local model backends (Ollama, LM Studio, vLLM, \
llama-swap, ...); every request is routed to a machine that can serve it. \
Contributing machines earn tokens that can be spent back on the network. \
The API is OpenAI-compatible at https://openmytoken.com/v1 with a Bearer \
API key (relay-...) minted from the dashboard.

Docs:
- https://openmytoken.com/download — human-friendly worker download page \
(one click per platform: Windows, Linux, macOS)
- https://openmytoken.com/docs/AGENT-ONBOARDING.md — guide for AI agents: \
sign up the user, verify email, mint an API key, register their machine
- https://openmytoken.com/docs/HOW-TO-ADD-A-WORKER.md — full worker setup: \
download relay-worker, run one command, flags, install as a service
- https://openmytoken.com/docs/HOW-TO-SETUP-A-SERVER.md — run your own \
relayd hub (self-host the whole network)
- https://openmytoken.com/docs/STRATA-NODE-SETUP-GUIDE.md — GPU node tuning \
for Qwen4-35B-A3B-class models
- https://openmytoken.com/docs/HOW-TOKENS-ARE-EARNED-AND-EXCHANGED.md — the \
credit model in plain terms
- https://openmytoken.com/docs/ADVANCED.md — endpoint table, worker \
self-update/release publishing, security notes, contribution internals
- https://openmytoken.com/README.md — project README (overview, features, \
development)

API:
- https://openmytoken.com/api/worker-release — release manifest (JSON): \
per-platform worker versions, SHA-256 checksums, download URLs
- https://openmytoken.com/healthz — liveness probe
";

async fn llms_txt() -> Response {
    asset(LLMS_TXT, "text/plain; charset=utf-8")
}

/// The password-reset page: opened from the reset link in the email
/// (POST /api/reset-password does the actual work).
async fn reset_password_page() -> Response {
    asset(RESET_HTML, "text/html; charset=utf-8")
}

/// Standalone chat window (one per worker, opened from the dashboard via
/// window.open). Protected by the dashboard session cookie: without a valid
/// session it bounces to the sign-in page. All model traffic goes through
/// the normal /v1/chat/completions endpoint — pinned to the worker when
/// ?worker=<id> is present — so every turn shows up in the relay's regular
/// routing, cache stats, and activity feed exactly like any other client.
async fn chat_window(State(state): State<AppState>, headers: HeaderMap) -> Response {
    if !has_dashboard_session(&state, &headers) {
        return axum::response::Redirect::to("/").into_response();
    }
    asset(CHAT_HTML, "text/html; charset=utf-8")
}

async fn relay_css(headers: HeaderMap) -> Response {
    RELAY_CSS.serve(&headers)
}

async fn relay_js(headers: HeaderMap) -> Response {
    RELAY_JS.serve(&headers)
}

async fn swap_your_tokens_img(headers: HeaderMap) -> Response {
    SWAP_YOUR_TOKENS_WEBP.serve(&headers)
}

async fn token_swap_explainer_video(headers: HeaderMap) -> Response {
    TOKEN_SWAP_EXPLAINER_MP4.serve(&headers)
}

async fn logo_light_img(headers: HeaderMap) -> Response {
    LOGO_LIGHT_PNG.serve(&headers)
}

async fn logo_dark_img(headers: HeaderMap) -> Response {
    LOGO_DARK_PNG.serve(&headers)
}

async fn favicon_ico(headers: HeaderMap) -> Response {
    FAVICON_ICO.serve(&headers)
}

/// A file embedded in the binary. It is served without copying, with an
/// ETag so a browser that has it gets a 304, and a single byte range is
/// answered with 206, because Safari and iOS only play a <video> that
/// supports ranges and other browsers need them to seek.
struct Embedded {
    body: &'static [u8],
    content_type: &'static str,
    cache_control: &'static str,
    etag: OnceLock<HeaderValue>,
}

impl Embedded {
    const fn new(body: &'static [u8], content_type: &'static str, cache_control: &'static str)
        -> Self {
        Embedded { body, content_type, cache_control, etag: OnceLock::new() }
    }

    /// A hash of the content rather than the crate version: a deploy can
    /// change relay.js without a version bump, and the browser must notice.
    /// Worked out once, on the first request for the file.
    fn etag(&self) -> &HeaderValue {
        self.etag.get_or_init(|| {
            let digest = hex::encode(Sha256::digest(self.body));
            HeaderValue::from_str(&format!("\"{}\"", &digest[..16]))
                .expect("a quoted hex string is a valid header value")
        })
    }

    fn serve(&'static self, headers: &HeaderMap) -> Response {
        use axum::http::header::{ACCEPT_RANGES, CACHE_CONTROL, CONTENT_RANGE, CONTENT_TYPE, ETAG,
                                 IF_NONE_MATCH, IF_RANGE, RANGE};

        let etag = self.etag();
        let header = |name| headers.get(name).and_then(|value: &HeaderValue| value.to_str().ok());
        let total = self.body.len();
        let mut response = if header(IF_NONE_MATCH).is_some_and(|sent| etag_listed(sent, etag)) {
            StatusCode::NOT_MODIFIED.into_response()
        } else {
            // If-Range uses the strong comparison, so a weak or older ETag (or
            // a date, since the hub sends no Last-Modified) gets the whole
            // file (RFC 9110 section 13.1.5).
            let range = match headers.get(IF_RANGE) {
                Some(validator) if validator != etag => None,
                _ => header(RANGE).and_then(|value| parse_byte_range(value, total)),
            };
            match range {
                None => Bytes::from_static(self.body).into_response(),
                Some(Ok((start, end))) => {
                    let mut part = Bytes::from_static(&self.body[start..=end]).into_response();
                    *part.status_mut() = StatusCode::PARTIAL_CONTENT;
                    if let Ok(value) = HeaderValue::from_str(&format!("bytes {start}-{end}/{total}")) {
                        part.headers_mut().insert(CONTENT_RANGE, value);
                    }
                    part
                }
                Some(Err(())) => {
                    let mut unsatisfiable = StatusCode::RANGE_NOT_SATISFIABLE.into_response();
                    if let Ok(value) = HeaderValue::from_str(&format!("bytes */{total}")) {
                        unsatisfiable.headers_mut().insert(CONTENT_RANGE, value);
                    }
                    return unsatisfiable;
                }
            }
        };
        let out = response.headers_mut();
        out.insert(CONTENT_TYPE, HeaderValue::from_static(self.content_type));
        out.insert(ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        out.insert(CACHE_CONTROL, HeaderValue::from_static(self.cache_control));
        out.insert(ETAG, etag.clone());
        response
    }
}

/// True when an If-None-Match value names `etag`, or is "*". This check uses
/// the weak comparison, so W/"x" matches "x".
fn etag_listed(sent: &str, etag: &HeaderValue) -> bool {
    let sent = sent.trim();
    sent == "*" || sent.split(',').map(str::trim)
        .any(|tag| tag.strip_prefix("W/").unwrap_or(tag).as_bytes() == etag.as_bytes())
}

/// Reads a `Range: bytes=...` header for a body of `total` bytes. Gives the
/// first and last byte to send, `Err` when the range starts past the end, and
/// `None` for anything else (several ranges, another unit, a malformed or
/// backwards range), which RFC 9110 lets a server answer with the whole body.
fn parse_byte_range(value: &str, total: usize) -> Option<Result<(usize, usize), ()>> {
    fn number(text: &str) -> Option<usize> {
        if text.is_empty() || !text.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        text.parse().ok()
    }

    let spec = value.trim().strip_prefix("bytes=")?;
    let (first, last) = spec.split_once('-')?;
    let (first, last) = (first.trim(), last.trim());
    if first.is_empty() {
        // "bytes=-N": the last N bytes.
        let suffix = number(last)?;
        if suffix == 0 || total == 0 {
            return Some(Err(()));
        }
        return Some(Ok((total.saturating_sub(suffix), total - 1)));
    }
    let start = number(first)?;
    let end = if last.is_empty() { None } else { Some(number(last)?) };
    if end.is_some_and(|end| end < start) {
        return None;
    }
    if start >= total {
        return Some(Err(()));
    }
    Some(Ok((start, end.map_or(total - 1, |end| end.min(total - 1)))))
}

// Documentation is embedded from the repo so the live server always serves
// the same single source of truth as GitHub -- no duplicated docs to drift.
const README_MD: &str = include_str!("../README.md");
const WORKER_GUIDE_MD: &str = include_str!("../docs/HOW-TO-ADD-A-WORKER.md");
const SERVER_GUIDE_MD: &str = include_str!("../docs/HOW-TO-SETUP-A-SERVER.md");
const STRATA_GUIDE_MD: &str = include_str!("../docs/STRATA-NODE-SETUP-GUIDE.md");
const AGENT_ONBOARDING_MD: &str = include_str!("../docs/AGENT-ONBOARDING.md");
const TOKENS_GUIDE_MD: &str = include_str!("../docs/HOW-TOKENS-ARE-EARNED-AND-EXCHANGED.md");
const ADVANCED_MD: &str = include_str!("../docs/ADVANCED.md");

/// The docs go out as plain text: Chrome and Safari download a text/markdown
/// page instead of showing it, and agents read plain text just as well.
const DOC_CONTENT_TYPE: &str = "text/plain; charset=utf-8";

async fn readme_doc() -> Response {
    asset(README_MD, DOC_CONTENT_TYPE)
}

async fn worker_guide_doc() -> Response {
    asset(WORKER_GUIDE_MD, DOC_CONTENT_TYPE)
}

async fn server_guide_doc() -> Response {
    asset(SERVER_GUIDE_MD, DOC_CONTENT_TYPE)
}

async fn strata_guide_doc() -> Response {
    asset(STRATA_GUIDE_MD, DOC_CONTENT_TYPE)
}

async fn agent_onboarding_doc() -> Response {
    asset(AGENT_ONBOARDING_MD, DOC_CONTENT_TYPE)
}

async fn tokens_guide_doc() -> Response {
    asset(TOKENS_GUIDE_MD, DOC_CONTENT_TYPE)
}

async fn advanced_doc() -> Response {
    asset(ADVANCED_MD, DOC_CONTENT_TYPE)
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_response_sends_retry_after_when_set() {
        let resp = error_response(RelayError::new(503, "workers_unhealthy", "x").with_retry_after(42));
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(resp.headers().get(axum::http::header::RETRY_AFTER).unwrap(), "42");

        let resp = error_response(RelayError::new(503, "no_worker", "x"));
        assert!(resp.headers().get(axum::http::header::RETRY_AFTER).is_none());
    }

    #[test]
    fn parse_byte_range_reads_single_ranges() {
        assert_eq!(parse_byte_range("bytes=0-99", 1000), Some(Ok((0, 99))));
        assert_eq!(parse_byte_range("bytes=990-", 1000), Some(Ok((990, 999))));
        assert_eq!(parse_byte_range("bytes=-10", 1000), Some(Ok((990, 999))));
        assert_eq!(parse_byte_range("bytes=-5000", 1000), Some(Ok((0, 999))));
        assert_eq!(parse_byte_range("bytes=500-5000", 1000), Some(Ok((500, 999))));
        assert_eq!(parse_byte_range("bytes=1000-", 1000), Some(Err(())));
        assert_eq!(parse_byte_range("bytes=-0", 1000), Some(Err(())));
        assert_eq!(parse_byte_range("bytes=0-", 0), Some(Err(())));
        assert_eq!(parse_byte_range("bytes=0-1,5-9", 1000), None);
        assert_eq!(parse_byte_range("bytes=9-2", 1000), None);
        assert_eq!(parse_byte_range("bytes=+1-2", 1000), None);
        assert_eq!(parse_byte_range("items=0-9", 1000), None);
        assert_eq!(parse_byte_range("bytes=abc", 1000), None);
    }
}
