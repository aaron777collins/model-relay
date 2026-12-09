use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::protocol::{MAX_KEYS, MAX_KEYS_PER_OWNER, MAX_KEY_LABEL};

#[derive(Debug, Clone, Serialize)]
pub struct ApiKey {
    pub key_id: String,
    pub owner: String,
    pub label: String,
    pub created_at: f64,
    pub last_used_at: Option<f64>,
}

#[derive(Debug, Serialize, Deserialize)]
struct Record {
    owner: String,
    label: String,
    secret_hash: String,
    created_at: f64,
    last_used_at: Option<f64>,
}

#[derive(Debug)]
pub enum KeysError {
    Invalid(String),
    Io(String),
}

impl KeysError {
    pub fn status(&self) -> u16 {
        match self {
            Self::Invalid(_) => 400,
            Self::Io(_) => 500,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::Invalid(_) => "invalid_key",
            Self::Io(_) => "key_store_error",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::Invalid(m) | Self::Io(m) => m.clone(),
        }
    }
}

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or_default()
}

fn sha256_hex(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
}

fn valid_label(raw: Option<&str>) -> Option<String> {
    let label = raw.unwrap_or("").trim();
    if label.chars().count() > MAX_KEY_LABEL {
        return None;
    }
    if label.chars().any(|c| c.is_control()) {
        return None;
    }
    Some(label.to_string())
}

#[derive(Default)]
struct Inner {
    records: HashMap<String, Record>,
    last_save: Option<Instant>,
}

pub struct KeyRegistry {
    path: PathBuf,
    inner: Mutex<Inner>,
}

impl KeyRegistry {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, KeysError> {
        let registry = Self { path: path.as_ref().to_path_buf(), inner: Mutex::new(Inner::default()) };
        registry.load()?;
        Ok(registry)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn load(&self) -> Result<(), KeysError> {
        if !self.path.exists() {
            return Ok(());
        }
        let text = fs::read_to_string(&self.path)
            .map_err(|e| KeysError::Io(format!("cannot read {}: {e}", self.path.display())))?;
        let data: HashMap<String, Record> = serde_json::from_str(&text).map_err(|_| {
            KeysError::Io(format!("the key registry at {} is corrupt", self.path.display()))
        })?;
        let mut inner = self.lock();
        for (key_id, record) in data {
            if !key_id.chars().all(|c| c.is_ascii_hexdigit()) || record.secret_hash.is_empty() {
                return Err(KeysError::Io(format!(
                    "the key registry at {} has a malformed entry", self.path.display())));
            }
            inner.records.insert(key_id, record);
        }
        Ok(())
    }

    fn save(&self, inner: &mut Inner) -> Result<(), KeysError> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| KeysError::Io(format!("cannot create {}: {e}", parent.display())))?;
        }
        let text = serde_json::to_string_pretty(&inner.records)
            .map_err(|e| KeysError::Io(e.to_string()))?;
        let temporary = self.path.with_extension("tmp");
        fs::write(&temporary, text.as_bytes())
            .map_err(|e| KeysError::Io(format!("cannot write {}: {e}", temporary.display())))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&temporary, fs::Permissions::from_mode(0o600))
                .map_err(|e| KeysError::Io(format!("cannot secure {}: {e}", temporary.display())))?;
        }
        fs::rename(&temporary, &self.path)
            .map_err(|e| KeysError::Io(format!("cannot replace {}: {e}", self.path.display())))?;
        inner.last_save = Some(Instant::now());
        Ok(())
    }

    fn save_if_stale(&self, inner: &mut Inner) -> Result<(), KeysError> {
        let stale = match inner.last_save {
            Some(at) => at.elapsed().as_secs() >= 60,
            None => true,
        };
        if stale {
            self.save(inner)?;
        }
        Ok(())
    }

    pub fn list(&self) -> Vec<ApiKey> {
        let inner = self.lock();
        let mut keys: Vec<ApiKey> = inner.records.iter()
            .map(|(key_id, record)| ApiKey {
                key_id: key_id.clone(),
                owner: record.owner.clone(),
                label: record.label.clone(),
                created_at: record.created_at,
                last_used_at: record.last_used_at,
            })
            .collect();
        keys.sort_by(|a, b| a.owner.cmp(&b.owner).then(a.created_at.total_cmp(&b.created_at)));
        keys
    }

    pub fn create(&self, owner: &str, label: Option<&str>) -> Result<(ApiKey, String), KeysError> {
        let label = valid_label(label).ok_or_else(|| KeysError::Invalid(format!(
            "labels must be at most {MAX_KEY_LABEL} characters without control characters")))?;
        let mut inner = self.lock();
        if inner.records.len() >= MAX_KEYS {
            return Err(KeysError::Invalid(format!("at most {MAX_KEYS} API keys are registered")));
        }
        let owned = inner.records.values().filter(|r| r.owner == owner).count();
        if owned >= MAX_KEYS_PER_OWNER {
            return Err(KeysError::Invalid(format!(
                "at most {MAX_KEYS_PER_OWNER} API keys per owner")));
        }
        let key_id = Uuid::new_v4().simple().to_string();
        let secret = format!("relay-{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        let record = Record {
            owner: owner.to_string(),
            label,
            secret_hash: sha256_hex(&secret),
            created_at: now(),
            last_used_at: None,
        };
        let key = ApiKey {
            key_id: key_id.clone(),
            owner: owner.to_string(),
            label: record.label.clone(),
            created_at: record.created_at,
            last_used_at: None,
        };
        inner.records.insert(key_id, record);
        self.save(&mut inner)?;
        Ok((key, secret))
    }

    pub fn resolve(&self, secret: &str) -> Option<(String, String)> {
        if secret.is_empty() {
            return None;
        }
        let hash = sha256_hex(secret);
        let mut inner = self.lock();
        let found = inner.records.iter()
            .find(|(_, record)| record.secret_hash == hash)
            .map(|(key_id, record)| (key_id.clone(), record.owner.clone()));
        if let Some((key_id, _)) = &found {
            if let Some(record) = inner.records.get_mut(key_id) {
                record.last_used_at = Some(now());
            }
            let _ = self.save_if_stale(&mut inner);
        }
        found
    }

    pub fn revoke(&self, key_id: &str) -> Result<(), KeysError> {
        let mut inner = self.lock();
        if inner.records.remove(key_id).is_none() {
            return Err(KeysError::Invalid("no such API key".into()));
        }
        self.save(&mut inner)
    }

    pub fn delete_for_owner(&self, owner: &str) -> Vec<String> {
        let mut inner = self.lock();
        let removed: Vec<String> = inner.records.iter()
            .filter(|(_, record)| record.owner == owner)
            .map(|(key_id, _)| key_id.clone())
            .collect();
        if !removed.is_empty() {
            inner.records.retain(|_, record| record.owner != owner);
            let _ = self.save(&mut inner);
        }
        removed
    }
}