use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use subtle::ConstantTimeEq;

pub const PROTOCOL: u32 = 2;
/// Largest accepted HTTP request body on `/v1/chat/completions`. Raised
/// from 2 MiB to 16 MiB (Doug, Dec 15 2026) so long prompts with inline
/// images fit; oversized images are downscaled by `crate::images` before
/// dispatch, so 16 MiB is headroom, not the typical payload.
pub const MAX_REQUEST: usize = 16 * 1024 * 1024;
/// Largest single WebSocket frame either side accepts. A Job frame carries
/// one serialized request body plus envelope, so it must exceed MAX_REQUEST.
pub const MAX_WS_MESSAGE: usize = 2 * MAX_REQUEST;
pub const MAX_RESPONSE: usize = 8 * 1024 * 1024;
/// Largest decoded Chunk the hub accepts. Old workers send a whole
/// non-streaming reply as one Chunk, so this is well above CHUNK_SIZE.
pub const MAX_FRAME: usize = 3 * 1024 * 1024;
/// Size workers split response bytes into before sending them as Chunks.
pub const CHUNK_SIZE: usize = 64 * 1024;
pub const MAX_SLOTS: u32 = 16;
pub const MAX_MODELS: usize = 128;
pub const MAX_OWNERS: usize = 64;
pub const MAX_OWNER_NAME: usize = 32;
pub const MIN_PASSWORD: usize = 8;
pub const MAX_PASSWORD: usize = 256;
pub const MAX_KEYS: usize = 256;
pub const MAX_KEYS_PER_OWNER: usize = 8;
pub const MAX_KEY_LABEL: usize = 64;
/// Distinct dashboard sessions (owner login tokens) kept per owner.
pub const MAX_SESSIONS_PER_OWNER: usize = 8;
/// Dashboard session lifetime in seconds (idle timeout). Sessions refresh
/// on every authenticated request.
pub const SESSION_TTL_SECS: f64 = 86_400.0;
/// A session older than this without a request is swept on login.
pub const SESSION_SWEEP_SECS: f64 = 7.0 * 86_400.0;
pub const OWNER_SAMPLES: usize = 10;
pub const BENCHMARK_TOKENS: u32 = 32;
/// Default minutes a worker slot stays held after its last routed request,
/// so prompt-cache affinity keeps conversations on the same machine.
/// Override with RELAY_COOLDOWN_MINUTES.
pub const DEFAULT_COOLDOWN_MINUTES: u64 = 10;
pub const CACHE_KEYS: usize = 512;
pub const SPEED_FASTEST: &str = "fastest";
pub const SPEED_SLOWEST: &str = "slowest";
pub const MAX_CONTEXT: u64 = 1 << 30;

pub fn parse_context_size(raw: &str) -> Option<u64> {
    let raw = raw.trim();
    let (digits, multiplier) = if let Some(rest) = raw.strip_suffix(['k', 'K']) {
        (rest, 1024u64)
    } else if let Some(rest) = raw.strip_suffix(['m', 'M']) {
        (rest, 1024 * 1024)
    } else {
        (raw, 1u64)
    };
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let value = digits.parse::<u64>().ok()?;
    if value == 0 || value > MAX_CONTEXT / multiplier {
        return None;
    }
    Some(value * multiplier)
}

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RouteOptions {
    pub slowest: bool,
    pub min_context: u64,
}

pub fn parse_route_tokens(tokens: &[String]) -> Option<RouteOptions> {
    if tokens.len() > 2 {
        return None;
    }
    let mut options = RouteOptions::default();
    for token in tokens {
        let token = token.to_ascii_lowercase();
        if token == "fast" {
            options.slowest = false;
        } else if token == "slow" {
            options.slowest = true;
        } else {
            options.min_context = parse_context_size(&token)?;
        }
    }
    Some(options)
}

#[derive(Debug)]
pub struct RelayError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
    /// Seconds the caller should wait before retrying, sent as Retry-After.
    pub retry_after: Option<u64>,
}

impl RelayError {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self { status, code, message: message.into(), retry_after: None }
    }

    pub fn with_retry_after(mut self, secs: u64) -> Self {
        self.retry_after = Some(secs);
        self
    }

    pub fn payload(&self) -> serde_json::Value {
        let kind = if self.status >= 500 { "server_error" } else { "invalid_request_error" };
        serde_json::json!({"error": {"message": self.message, "type": kind, "code": self.code}})
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerFrame {
    Registered { id: String },
    Job { id: String, body: serde_json::Value },
    Cancel { id: String },
}

/// A backend's HTTP error reply, carried on a worker Error frame.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ErrorReply {
    pub status: u16,
    #[serde(default)]
    pub content_type: String,
    /// The start of the body as text (the worker reads at most 8 KiB).
    #[serde(default)]
    pub body: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerFrame {
    Register {
        protocol: u32,
        owner: String,
        name: String,
        slots: u32,
        models: Vec<String>,
        #[serde(default)]
        contexts: HashMap<String, u64>,
        /// Models this machine can serve with image inputs (model -> vision).
        /// Workers that don't send this field are assumed text-only.
        #[serde(default)]
        vision: HashMap<String, bool>,
        /// Worker binary version (semver, `CARGO_PKG_VERSION`). Optional and
        /// additive: older workers omit it, older relays ignore it.
        #[serde(default)]
        version: Option<String>,
    },
    Stats {
        id: String,
        tokens: u64,
        seconds: f64,
        #[serde(default)]
        prompt_tokens: Option<u64>,
        #[serde(default)]
        cached_tokens: Option<u64>,
        /// Seconds from request start to the first content token (streaming
        /// jobs only). Lets the relay measure prefill speed separately from
        /// raw completion speed. Old workers don't send it: absent = None.
        #[serde(default)]
        ttft_secs: Option<f64>,
    },
    Headers { id: String, status: u16, content_type: String },
    Chunk { id: String, data: String },
    End { id: String },
    /// Job failure. `reason` says *how* it failed so the relay can stop
    /// striking healthy workers that merely hit the overall time budget on
    /// a long query (large fresh prefill):
    /// - "timeout" — job ran out of time while the backend stayed responsive
    /// - "connect" — backend unreachable / request could not be sent
    /// - "stall"  — response stream broke mid-body
    ///
    /// Old workers omit the field: absent = unknown, strikes as before.
    Error {
        id: String,
        #[serde(default)]
        reason: Option<String>,
        /// The backend's own error reply, when the job failed because the
        /// backend answered with an HTTP error the worker judged to be its
        /// own fault (out of GPU memory, engine not ready). The hub hands
        /// it to the caller when no other worker can take the job, so the
        /// caller still sees the real status and message. Additive: old
        /// workers omit it and old hubs ignore it.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        reply: Option<ErrorReply>,
    },
    Cancelled { id: String },
}