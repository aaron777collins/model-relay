use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;

pub const PROTOCOL: u32 = 2;
pub const MAX_REQUEST: usize = 2 * 1024 * 1024;
pub const MAX_RESPONSE: usize = 8 * 1024 * 1024;
pub const MAX_FRAME: usize = 3 * 1024 * 1024;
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
pub const OWNER_SAMPLES: usize = 10;
pub const BENCHMARK_TOKENS: u32 = 32;
pub const CACHE_KEYS: usize = 512;
pub const SPEED_FASTEST: &str = "fastest";
pub const SPEED_SLOWEST: &str = "slowest";

pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && bool::from(a.ct_eq(b))
}

#[derive(Debug)]
pub struct RelayError {
    pub status: u16,
    pub code: &'static str,
    pub message: String,
}

impl RelayError {
    pub fn new(status: u16, code: &'static str, message: impl Into<String>) -> Self {
        Self { status, code, message: message.into() }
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

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WorkerFrame {
    Register {
        protocol: u32,
        owner: String,
        name: String,
        slots: u32,
        models: Vec<String>,
    },
    Stats {
        id: String,
        tokens: u64,
        seconds: f64,
        #[serde(default)]
        prompt_tokens: Option<u64>,
        #[serde(default)]
        cached_tokens: Option<u64>,
    },
    Headers { id: String, status: u16, content_type: String },
    Chunk { id: String, data: String },
    End { id: String },
    Error { id: String },
    Cancelled { id: String },
}