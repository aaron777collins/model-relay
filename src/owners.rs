use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use pbkdf2::pbkdf2_hmac;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::protocol::{constant_time_eq, MAX_OWNERS, MAX_OWNER_NAME, MAX_PASSWORD, MIN_PASSWORD};

const ROUNDS: u32 = 600_000;
const DIGEST_LEN: usize = 32;

#[derive(Debug, Clone, Serialize)]
pub struct Owner {
    pub name: String,
    pub created_at: f64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Record {
    salt: String,
    digest: String,
    created_at: f64,
}

impl Record {
    fn valid(&self) -> bool {
        !self.salt.is_empty()
            && self.digest.len() == DIGEST_LEN * 2
            && self.digest.chars().all(|c| c.is_ascii_hexdigit())
            && self.created_at.is_finite()
            && self.created_at > 0.0
    }

    fn verify(&self, password: &str) -> bool {
        hex::decode(&self.digest)
            .is_ok_and(|stored| constant_time_eq(&hash(password, &self.salt), &stored))
    }
}

#[derive(Debug)]
pub enum RegistryError {
    Invalid(String),
    Conflict(String),
    Io(String),
}

impl RegistryError {
    pub fn status(&self) -> u16 {
        match self {
            Self::Invalid(_) => 400,
            Self::Conflict(_) => 409,
            Self::Io(_) => 500,
        }
    }

    pub fn code(&self) -> &'static str {
        match self {
            Self::Invalid(_) => "invalid_owner",
            Self::Conflict(_) => "owner_conflict",
            Self::Io(_) => "registry_error",
        }
    }

    pub fn message(&self) -> String {
        match self {
            Self::Invalid(m) | Self::Conflict(m) | Self::Io(m) => m.clone(),
        }
    }
}

fn hash(password: &str, salt: &str) -> [u8; DIGEST_LEN] {
    let mut out = [0u8; DIGEST_LEN];
    pbkdf2_hmac::<Sha256>(password.as_bytes(), salt.as_bytes(), ROUNDS, &mut out);
    out
}

fn token_key(password: &str) -> String {
    hex::encode(Sha256::digest(password.as_bytes()))
}

fn now() -> f64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs_f64()).unwrap_or_default()
}

fn valid_name(raw: &str) -> Option<String> {
    let name = raw.trim().to_lowercase();
    if name.is_empty() || name.len() > MAX_OWNER_NAME {
        return None;
    }
    let mut chars = name.chars();
    let first = chars.next()?;
    if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
        return None;
    }
    chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '.' | '_' | '-'))
        .then_some(name)
}

fn valid_password(password: &str) -> Option<&str> {
    let ok = (MIN_PASSWORD..=MAX_PASSWORD).contains(&password.len())
        && password.is_ascii()
        && password.bytes().all(|b| (0x20..=0x7e).contains(&b));
    ok.then_some(password)
}

#[derive(Default)]
struct Inner {
    records: HashMap<String, Record>,
    verified: HashMap<String, String>,
}

pub struct Registry {
    path: PathBuf,
    inner: Mutex<Inner>,
}

impl Registry {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, RegistryError> {
        let registry = Self { path: path.as_ref().to_path_buf(), inner: Mutex::new(Inner::default()) };
        registry.load()?;
        Ok(registry)
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn load(&self) -> Result<(), RegistryError> {
        if !self.path.exists() {
            return Ok(());
        }
        let text = fs::read_to_string(&self.path)
            .map_err(|e| RegistryError::Io(format!("cannot read {}: {e}", self.path.display())))?;
        let data: HashMap<String, Record> = serde_json::from_str(&text).map_err(|_| {
            RegistryError::Io(format!("the owner registry at {} is corrupt", self.path.display()))
        })?;
        let mut inner = self.lock();
        for (name, record) in data {
            let normalized = valid_name(&name);
            if normalized.is_none() || !record.valid() {
                return Err(RegistryError::Io(format!(
                    "the owner registry at {} has a malformed entry", self.path.display())));
            }
            inner.records.insert(normalized.unwrap(), record);
        }
        Ok(())
    }

    fn save(&self, inner: &Inner) -> Result<(), RegistryError> {
        if let Some(parent) = self.path.parent() {
            fs::create_dir_all(parent)
                .map_err(|e| RegistryError::Io(format!("cannot create {}: {e}", parent.display())))?;
        }
        let text = serde_json::to_string_pretty(&inner.records).map_err(|e| RegistryError::Io(e.to_string()))?;
        let temporary = self.path.with_extension("tmp");
        fs::write(&temporary, text.as_bytes())
            .map_err(|e| RegistryError::Io(format!("cannot write {}: {e}", temporary.display())))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&temporary, fs::Permissions::from_mode(0o600))
                .map_err(|e| RegistryError::Io(format!("cannot secure {}: {e}", temporary.display())))?;
        }
        fs::rename(&temporary, &self.path)
            .map_err(|e| RegistryError::Io(format!("cannot replace {}: {e}", self.path.display())))?;
        Ok(())
    }

    fn unique(&self, inner: &Inner, exclude: Option<&str>, password: &str) -> Result<(), RegistryError> {
        for (name, record) in &inner.records {
            if Some(name.as_str()) == exclude {
                continue;
            }
            if record.verify(password) {
                return Err(RegistryError::Conflict("another owner already uses this password".into()));
            }
        }
        Ok(())
    }

    pub fn list(&self) -> Vec<Owner> {
        let inner = self.lock();
        let mut owners: Vec<Owner> = inner.records.iter()
            .map(|(name, record)| Owner { name: name.clone(), created_at: record.created_at })
            .collect();
        owners.sort_by(|a, b| a.name.cmp(&b.name));
        owners
    }

    pub fn get(&self, name: &str) -> Option<Owner> {
        let inner = self.lock();
        inner.records.get(name)
            .map(|record| Owner { name: name.to_string(), created_at: record.created_at })
    }

    pub fn create(&self, raw_name: &str, password: &str) -> Result<Owner, RegistryError> {
        let name = valid_name(raw_name).ok_or_else(|| RegistryError::Invalid(format!(
            "owner names use 1-{MAX_OWNER_NAME} characters, starting alphanumeric, then lowercase letters, digits, dot, dash or underscore")))?;
        let password = valid_password(password).ok_or_else(|| RegistryError::Invalid(format!(
            "passwords must be {MIN_PASSWORD}-{MAX_PASSWORD} printable ASCII characters")))?;
        let mut inner = self.lock();
        if inner.records.contains_key(&name) {
            return Err(RegistryError::Conflict("that owner name is already registered".into()));
        }
        if inner.records.len() >= MAX_OWNERS {
            return Err(RegistryError::Invalid(format!("at most {MAX_OWNERS} owners are registered")));
        }
        self.unique(&inner, None, password)?;
        let salt = Uuid::new_v4().simple().to_string();
        let digest = hex::encode(hash(password, &salt));
        let created_at = now();
        inner.records.insert(name.clone(), Record { salt, digest, created_at });
        self.save(&inner)?;
        Ok(Owner { name, created_at })
    }

    pub fn delete(&self, name: &str) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        if inner.records.remove(name).is_none() {
            return Err(RegistryError::Invalid("no such owner".into()));
        }
        inner.verified.retain(|_, owner| owner != name);
        self.save(&inner)
    }

    pub fn reset_password(&self, name: &str, password: &str) -> Result<(), RegistryError> {
        let password = valid_password(password).ok_or_else(|| RegistryError::Invalid(format!(
            "passwords must be {MIN_PASSWORD}-{MAX_PASSWORD} printable ASCII characters")))?;
        let mut inner = self.lock();
        if !inner.records.contains_key(name) {
            return Err(RegistryError::Invalid("no such owner".into()));
        }
        self.unique(&inner, Some(name), password)?;
        let salt = Uuid::new_v4().simple().to_string();
        let digest = hex::encode(hash(password, &salt));
        let created_at = inner.records[name].created_at;
        inner.records.insert(name.to_string(), Record { salt, digest, created_at });
        inner.verified.retain(|_, owner| owner != name);
        self.save(&inner)
    }

    pub fn resolve(&self, password: &str) -> Option<Owner> {
        if password.is_empty() {
            return None;
        }
        let key = token_key(password);
        {
            let inner = self.lock();
            if let Some(name) = inner.verified.get(&key) {
                if let Some(record) = inner.records.get(name) {
                    return Some(Owner { name: name.clone(), created_at: record.created_at });
                }
            }
        }
        let mut inner = self.lock();
        let found = inner.records.iter()
            .find(|(_, record)| record.verify(password))
            .map(|(name, record)| (name.clone(), record.created_at));
        match found {
            Some((name, created_at)) => {
                inner.verified.insert(key, name.clone());
                Some(Owner { name, created_at })
            }
            None => None,
        }
    }
}