use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::{SystemTime, UNIX_EPOCH};

use pbkdf2::pbkdf2_hmac;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::persist::{self, IfUnreadable};
use crate::protocol::{constant_time_eq, MAX_OWNERS, MAX_OWNER_NAME, MAX_PASSWORD, MIN_PASSWORD};

/// PBKDF2 work factor for NEW and lazily-upgraded hashes. Doug, Dec 23:
/// "I don't think we need so much brute force protection" — 600k cost 2-5s
/// per login under load; 100k keeps a real work factor (OWASP's long-time
/// recommendation) at a sub-second login.
const ROUNDS: u32 = 100_000;
/// Legacy records (no `rounds` field) were hashed at this work factor. Their
/// first successful login adds an `upgraded_digest` at ROUNDS beside it.
const LEGACY_ROUNDS: u32 = 600_000;
const DIGEST_LEN: usize = 32;
/// Dashboard sessions kept per owner (one per device). A sign-in past this
/// ends the oldest one.
const MAX_SESSIONS: usize = 8;
/// How long an email-verification or password-reset token stays valid.
pub const TOKEN_TTL_SECS: f64 = 24.0 * 60.0 * 60.0;
/// How long a 6-digit verification CODE stays valid (agent-first flow).
/// Doug: no less than 1 hour.
pub const CODE_TTL_SECS: f64 = 60.0 * 60.0;
/// Failed code attempts before the code is invalidated (anti brute-force).
pub const MAX_CODE_ATTEMPTS: u32 = 5;
/// The two founding operator accounts: full admin, immune to the
/// self-signup cap and deletable only by another admin via the API.
pub const ADMIN_NAMES: [&str; 2] = ["doug", "aaron"];

#[derive(Debug, Clone, Serialize)]
pub struct Owner {
    pub name: String,
    pub created_at: f64,
    /// Account email — the login identity (Dec 16: Doug killed owner-name
    /// login; "every site i know uses email and password"). Required for
    /// self-signups; founding/admin accounts may lack one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    /// Whether the email has been verified via the signup link. False until
    /// the user clicks the verify-email link (or the account was created
    /// before verification existed — those treat None as unverified).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub email_verified: Option<bool>,
}

#[derive(Debug, Default, Serialize, Deserialize)]
struct Record {
    salt: String,
    digest: String,
    /// PBKDF2 round count this digest was hashed with. None = legacy record
    /// from before the field existed (600k rounds); set on every new hash
    /// and lazily upgraded on the next successful login.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    rounds: Option<u32>,
    /// A legacy record's password hashed again at ROUNDS with the same salt,
    /// added on its first successful login. `digest` keeps the 600k hash, so
    /// a hub built before the work-factor change (it reads only `salt` and
    /// `digest`, at 600k) still signs the account in after a rollback. A
    /// later release can move this into `digest` and `rounds` and drop it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    upgraded_digest: Option<String>,
    created_at: f64,
    /// The single-session field older hubs wrote. Read only: load() folds
    /// it into `sessions`, and it is never written back.
    #[serde(default, skip_serializing)]
    session_hash: Option<String>,
    /// SHA-256 of each live dashboard session token, oldest first, so each
    /// device keeps its own sign-in. Added on owner login (at most
    /// MAX_SESSIONS, the oldest goes first), removed on logout, cleared on
    /// password reset. Persisted, so sessions survive server restarts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sessions: Vec<String>,
    /// Account email, captured at signup. Optional — older records and
    /// admin-created accounts may not have one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    email: Option<String>,
    /// Email verification state: None/Some(false) = unverified,
    /// Some(true) = verified via link click.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    email_verified: Option<bool>,
    /// SHA-256 of the pending email-verification token (set on signup /
    /// resend; cleared on verify). Expire is a unix timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verify_token_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verify_token_expire: Option<f64>,
    /// SHA-256 of the pending password-reset token (set on forgot-password;
    /// cleared on reset). Expire is a unix timestamp.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reset_token_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reset_token_expire: Option<f64>,
    /// SHA-256 of the pending 6-digit verification CODE (agent-first flow).
    /// Cleared on verify. Separate from the link token so a code entry does
    /// not spend the emailed link and vice versa.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verify_code_hash: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verify_code_expire: Option<f64>,
    /// Failed verification-code attempts (anti brute-force). Cleared on
    /// success; after MAX_CODE_ATTEMPTS the code is dead and a new one
    /// must be requested via resend.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    verify_code_attempts: Option<u32>,
}

impl Record {
    fn valid(&self) -> bool {
        !self.salt.is_empty()
            && is_hex_digest(&self.digest)
            && self.upgraded_digest.as_deref().is_none_or(is_hex_digest)
            && self.created_at.is_finite()
            && self.created_at > 0.0
    }

    fn credentials(&self) -> Credentials {
        Credentials {
            salt: self.salt.clone(),
            digest: self.digest.clone(),
            rounds: self.rounds,
            upgraded_digest: self.upgraded_digest.clone(),
        }
    }

    /// Copy the display fields out before the record is consumed by save().
    fn snapshot(&self) -> (f64, Option<String>) {
        (self.created_at, self.email.clone())
    }
}

/// The parts of a record a password check needs. They are copied out so
/// PBKDF2 can run with the registry lock released: a hash takes tens of
/// milliseconds (far more for a legacy record), and every session check,
/// worker registration and status call waits on that lock.
#[derive(PartialEq)]
struct Credentials {
    salt: String,
    digest: String,
    rounds: Option<u32>,
    upgraded_digest: Option<String>,
}

impl Credentials {
    /// A new random salt and the password's hash at the current ROUNDS.
    /// Slow: call it with the registry lock released.
    fn new(password: &str) -> Self {
        let salt = Uuid::new_v4().simple().to_string();
        let digest = hex::encode(hash(password, &salt));
        Self { salt, digest, rounds: Some(ROUNDS), upgraded_digest: None }
    }

    /// Slow: call it with the registry lock released.
    fn verify(&self, password: &str) -> bool {
        let (digest, rounds) = match &self.upgraded_digest {
            Some(upgraded) => (upgraded, ROUNDS),
            None => (&self.digest, self.rounds.unwrap_or(LEGACY_ROUNDS)),
        };
        hex::decode(digest)
            .is_ok_and(|stored| constant_time_eq(&hash_with_rounds(password, &self.salt, rounds), &stored))
    }

    /// Whether a login should add an `upgraded_digest` (see Record).
    fn needs_upgrade(&self) -> bool {
        self.rounds != Some(ROUNDS) && self.upgraded_digest.is_none()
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
    hash_with_rounds(password, salt, ROUNDS)
}

fn hash_with_rounds(password: &str, salt: &str, rounds: u32) -> [u8; DIGEST_LEN] {
    let mut out = [0u8; DIGEST_LEN];
    pbkdf2_hmac::<Sha256>(password.as_bytes(), salt.as_bytes(), rounds, &mut out);
    out
}

fn is_hex_digest(text: &str) -> bool {
    text.len() == DIGEST_LEN * 2 && text.chars().all(|c| c.is_ascii_hexdigit())
}

fn sha256_hex(text: &str) -> String {
    hex::encode(Sha256::digest(text.as_bytes()))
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

/// Loose email sanity check for the signup field: one @, a dot in the
/// domain, no spaces. Deliberately permissive — a strict RFC parser would
/// reject real addresses; verification (when the mail service lands) is the
/// real gate, not the format check here.
fn valid_email(raw: &str) -> Option<String> {
    let email = raw.trim().to_lowercase();
    if email.is_empty() || email.len() > 254 || email.contains(' ') {
        return None;
    }
    let (local, domain) = email.split_once('@')?;
    if local.is_empty() || !domain.contains('.') || domain.starts_with('.') || domain.ends_with('.') {
        return None;
    }
    if !domain.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_')) {
        return None;
    }
    Some(email)
}

fn checked_email(raw: &str) -> Result<String, RegistryError> {
    valid_email(raw).ok_or_else(|| RegistryError::Invalid("that email address does not look right".into()))
}

/// Sign-in finds an account by email, so no two accounts may share one.
fn email_free(inner: &Inner, email: &str, name: &str) -> Result<(), RegistryError> {
    let taken = inner.records.iter()
        .any(|(other, record)| other != name && record.email.as_deref() == Some(email));
    if taken {
        return Err(RegistryError::Conflict("an account with that email already exists".into()));
    }
    Ok(())
}

/// Generate a random 6-digit verification code. Uses a fresh UUID as the
/// entropy source (uuid v4 is 122 random bits) — 48 bits of it are plenty
/// for a short-lived code that is attempt-limited.
fn generate_code() -> String {
    let uuid = Uuid::new_v4().simple().to_string();
    let n = u64::from_str_radix(&uuid[..12], 16).unwrap_or(0);
    format!("{:06}", n % 1_000_000)
}

#[derive(Default)]
struct Inner {
    records: HashMap<String, Record>,
}

/// The owner file's records, with legacy fields upgraded. Any malformed
/// entry rejects the whole file.
fn parse_records(raw: &[u8]) -> Result<HashMap<String, Record>, String> {
    let data: HashMap<String, Record> = serde_json::from_slice(raw).map_err(|e| e.to_string())?;
    let mut records = HashMap::with_capacity(data.len());
    for (name, mut record) in data {
        if let Some(hash) = record.session_hash.take() {
            record.sessions.push(hash);
        }
        match valid_name(&name) {
            Some(normalized) if record.valid() => {
                records.insert(normalized, record);
            }
            _ => return Err("it has a malformed entry".to_string()),
        }
    }
    Ok(records)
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

    /// A corrupt file falls back to its backup; if that is unreadable too
    /// the registry refuses to open (see `crate::persist::load`).
    fn load(&self) -> Result<(), RegistryError> {
        let records = persist::load(&self.path, IfUnreadable::Fail, parse_records)
            .map_err(|e| RegistryError::Io(format!("cannot open the owner registry: {e}")))?;
        self.lock().records = records.unwrap_or_default();
        Ok(())
    }

    fn save(&self, inner: &Inner) -> Result<(), RegistryError> {
        let text = serde_json::to_string_pretty(&inner.records).map_err(|e| RegistryError::Io(e.to_string()))?;
        persist::write_bytes(&self.path, text.as_bytes())
            .map_err(|e| RegistryError::Io(format!("cannot replace {}: {e}", self.path.display())))
    }

    pub fn list(&self) -> Vec<Owner> {
        let inner = self.lock();
        let mut owners: Vec<Owner> = inner.records.iter()
            .map(|(name, record)| Owner {
                name: name.clone(), created_at: record.created_at, email: record.email.clone(),
                email_verified: record.email_verified,
            })
            .collect();
        owners.sort_by(|a, b| a.name.cmp(&b.name));
        owners
    }

    pub fn get(&self, name: &str) -> Option<Owner> {
        let inner = self.lock();
        inner.records.get(name)
            .map(|record| Owner {
                name: name.to_string(), created_at: record.created_at, email: record.email.clone(),
                email_verified: record.email_verified,
            })
    }

    /// Look an account up by email (used by resend-verification and the
    /// forgot-password flow). Returns None when no account has that email.
    pub fn find_by_email(&self, email: &str) -> Option<Owner> {
        let email = valid_email(email.trim())?;
        let inner = self.lock();
        inner.records.iter()
            .find(|(_, record)| record.email.as_deref() == Some(email.as_str()))
            .map(|(name, record)| Owner {
                name: name.clone(), created_at: record.created_at, email: record.email.clone(),
                email_verified: record.email_verified,
            })
    }

    pub fn create(&self, raw_name: &str, password: &str) -> Result<Owner, RegistryError> {
        self.create_with_email(raw_name, password, None)
    }

    /// Admin-created account. Sign-in is by email, so an owner made without
    /// one cannot sign in to the dashboard until an admin adds one (see
    /// `reset_password_with_email`). The admin vouches for the address, so it
    /// is not sent a verification code.
    pub fn create_with_email(&self, raw_name: &str, password: &str, raw_email: Option<&str>)
        -> Result<Owner, RegistryError> {
        let name = valid_name(raw_name).ok_or_else(|| RegistryError::Invalid(format!(
            "owner names use 1-{MAX_OWNER_NAME} characters, starting alphanumeric, then lowercase letters, digits, dot, dash or underscore")))?;
        let password = valid_password(password).ok_or_else(|| RegistryError::Invalid(format!(
            "passwords must be {MIN_PASSWORD}-{MAX_PASSWORD} printable ASCII characters")))?;
        let email = raw_email.map(checked_email).transpose()?;
        self.create_internal(name, password, email)
    }

    /// Shared creation path for admin-created and self-signup accounts.
    /// Self-signups count against MAX_OWNERS; founding accounts (doug,
    /// aaron) are exempt so a full registry never locks out the owners.
    fn create_internal(&self, name: String, password: &str, email: Option<String>) -> Result<Owner, RegistryError> {
        let Credentials { salt, digest, rounds, upgraded_digest } = Credentials::new(password);
        let mut inner = self.lock();
        if inner.records.contains_key(&name) {
            return Err(RegistryError::Conflict("that owner name is already registered".into()));
        }
        if let Some(email) = &email {
            email_free(&inner, email, &name)?;
        }
        let is_founding = ADMIN_NAMES.contains(&name.as_str());
        if inner.records.len() >= MAX_OWNERS && !is_founding {
            return Err(RegistryError::Invalid(format!("at most {MAX_OWNERS} owners are registered")));
        }
        let created_at = now();
        inner.records.insert(name.clone(), Record {
            salt, digest, rounds, upgraded_digest, created_at, email: email.clone(), ..Record::default()
        });
        self.save(&inner)?;
        Ok(Owner { name, created_at, email, email_verified: None })
    }

    /// Self-signup: email + password (Doug, Dec 16: "every site i know uses
    /// email and password"). The owner name is derived from the email local
    /// part (sanitized); a taken/sanitized-collision name gets a numeric
    /// suffix. A verification token AND a 6-digit code are generated and
    /// returned so the caller can email the verify link + code. No session
    /// is issued until the email is verified (unverified accounts cannot
    /// log in).
    pub fn signup(&self, raw_email: &str, raw_password: &str) -> Result<(Owner, String, String), RegistryError> {
        let email = valid_email(raw_email).ok_or_else(|| RegistryError::Invalid(
            "that email address does not look right".to_string()))?;
        let password = valid_password(raw_password).ok_or_else(|| RegistryError::Invalid(format!(
            "passwords must be {MIN_PASSWORD}-{MAX_PASSWORD} printable ASCII characters")))?;
        // Derive an owner name from the email local part; collisions get -2, -3...
        let base = email.split('@').next().unwrap_or("user");
        let mut name = valid_name(base).unwrap_or_else(|| "user".to_string());
        let Credentials { salt, digest, rounds, upgraded_digest } = Credentials::new(password);
        let mut inner = self.lock();
        if inner.records.values().any(|r| r.email.as_deref() == Some(email.as_str())) {
            return Err(RegistryError::Conflict("an account with that email already exists".into()));
        }
        let mut candidate = name.clone();
        let mut suffix = 2;
        while inner.records.contains_key(&candidate) {
            candidate = format!("{base}-{suffix}");
            suffix += 1;
            if suffix > 1000 {
                return Err(RegistryError::Invalid("could not derive a unique owner name from that email".into()));
            }
        }
        name = candidate;
        let created_at = now();
        let token = Uuid::new_v4().simple().to_string();
        let verify_token_hash = sha256_hex(&token);
        let code = generate_code();
        inner.records.insert(name.clone(), Record {
            salt, digest, rounds, upgraded_digest, created_at, email: Some(email.clone()),
            email_verified: Some(false), verify_token_hash: Some(verify_token_hash),
            verify_token_expire: Some(now() + TOKEN_TTL_SECS),
            verify_code_hash: Some(sha256_hex(&code)), verify_code_expire: Some(now() + CODE_TTL_SECS),
            verify_code_attempts: Some(0),
            ..Record::default()
        });
        self.save(&inner)?;
        Ok((Owner { name, created_at, email: Some(email), email_verified: Some(false) }, token, code))
    }

    /// Verify an email with the 6-digit code (agent-first flow). On success
    /// the email is marked verified and the code is cleared. Wrong codes
    /// increment the attempt counter; after MAX_CODE_ATTEMPTS the code is
    /// dead. Returns the owner.
    pub fn verify_email_code(&self, raw_email: &str, code: &str) -> Result<Owner, RegistryError> {
        let email = valid_email(raw_email).ok_or_else(|| RegistryError::Invalid(
            "that email address does not look right".to_string()))?;
        if code.len() != 6 || !code.chars().all(|c| c.is_ascii_digit()) {
            return Err(RegistryError::Invalid("that verification code is not valid".into()));
        }
        let hash = sha256_hex(code);
        let mut inner = self.lock();
        let Some((name, record)) = inner.records.iter_mut()
            .find(|(_, record)| record.email.as_deref() == Some(email.as_str()))
        else {
            // Anti-enumeration: unknown email behaves like a bad code.
            return Err(RegistryError::Invalid("that verification code is not valid or has expired".into()));
        };
        if record.email_verified == Some(true) {
            return Err(RegistryError::Conflict("that email is already verified".into()));
        }
        let attempts = record.verify_code_attempts.unwrap_or(0);
        if attempts >= MAX_CODE_ATTEMPTS {
            return Err(RegistryError::Invalid(
                "too many wrong codes — request a new verification email".into()));
        }
        let matches = record.verify_code_hash.as_deref() == Some(hash.as_str())
            && record.verify_code_expire.is_some_and(|exp| exp > now());
        if !matches {
            record.verify_code_attempts = Some(attempts + 1);
            self.save(&inner)?;
            return Err(RegistryError::Invalid("that verification code is not valid or has expired".into()));
        }
        record.email_verified = Some(true);
        record.verify_code_hash = None;
        record.verify_code_expire = None;
        record.verify_code_attempts = None;
        // The emailed LINK stays usable: it is one-shot and lets the human
        // verify via the same email if the agent path is abandoned mid-flow.
        let (name, created_at, email) = (name.clone(), record.created_at, record.email.clone());
        self.save(&inner)?;
        Ok(Owner { name, created_at, email, email_verified: Some(true) })
    }

    /// Verify an email token: find the record whose verify hash matches and
    /// is unexpired, mark it verified, clear the token. Returns the owner.
    pub fn verify_email(&self, token: &str) -> Result<Owner, RegistryError> {
        if token.is_empty() || token.len() > 128 {
            return Err(RegistryError::Invalid("that verification link is not valid".into()));
        }
        let hash = sha256_hex(token);
        let mut inner = self.lock();
        let name = inner.records.iter_mut()
            .find(|(_, record)| record.verify_token_hash.as_deref() == Some(hash.as_str())
                && record.verify_token_expire.is_some_and(|exp| exp > now()))
            .map(|(name, record)| {
                record.email_verified = Some(true);
                record.verify_token_hash = None;
                record.verify_token_expire = None;
                name.clone()
            })
            .ok_or_else(|| RegistryError::Invalid("that verification link is not valid or has expired".into()))?;
        let (created_at, email) = inner.records[&name].snapshot();
        self.save(&inner)?;
        Ok(Owner { name, created_at, email, email_verified: Some(true) })
    }

    /// Issue (or reissue) a verification token + 6-digit code for an account
    /// that has an unverified email. Returns (token, code, email).
    pub fn resend_verification(&self, name: &str) -> Result<(String, String, String), RegistryError> {
        let mut inner = self.lock();
        let email = inner.records.get(name)
            .and_then(|record| record.email.clone())
            .ok_or_else(|| RegistryError::Invalid("that account has no email on file".to_string()))?;
        if inner.records.get(name).is_some_and(|record| record.email_verified == Some(true)) {
            return Err(RegistryError::Conflict("that email is already verified".into()));
        }
        let token = Uuid::new_v4().simple().to_string();
        let code = generate_code();
        if let Some(record) = inner.records.get_mut(name) {
            record.verify_token_hash = Some(sha256_hex(&token));
            record.verify_token_expire = Some(now() + TOKEN_TTL_SECS);
            record.verify_code_hash = Some(sha256_hex(&code));
            record.verify_code_expire = Some(now() + CODE_TTL_SECS);
            record.verify_code_attempts = Some(0);
        }
        self.save(&inner)?;
        Ok((token, code, email))
    }

    /// Forgot password: issue a reset token for the account with that email.
    /// Returns (token, email). The caller emails the reset link.
    pub fn issue_password_reset(&self, raw_email: &str) -> Result<(String, String), RegistryError> {
        let email = valid_email(raw_email).ok_or_else(|| RegistryError::Invalid(
            "that email address does not look right".to_string()))?;
        let mut inner = self.lock();
        let token = match inner.records.iter_mut()
            .find(|(_, record)| record.email.as_deref() == Some(email.as_str()))
        {
            Some((_, record)) => {
                let token = Uuid::new_v4().simple().to_string();
                record.reset_token_hash = Some(sha256_hex(&token));
                record.reset_token_expire = Some(now() + TOKEN_TTL_SECS);
                token
            }
            // Anti-enumeration: a fresh token nobody can use, so the caller
            // cannot tell whether the email is registered.
            None => Uuid::new_v4().simple().to_string(),
        };
        self.save(&inner)?;
        Ok((token, email))
    }

    /// Reset password with a valid token: verify, set the new password,
    /// clear the token and any active session. Returns the owner.
    pub fn reset_password_with_token(&self, token: &str, new_password: &str) -> Result<Owner, RegistryError> {
        if token.is_empty() || token.len() > 128 {
            return Err(RegistryError::Invalid("that reset link is not valid".into()));
        }
        let password = valid_password(new_password).ok_or_else(|| RegistryError::Invalid(format!(
            "passwords must be {MIN_PASSWORD}-{MAX_PASSWORD} printable ASCII characters")))?;
        let token_hash = sha256_hex(token);
        let Credentials { salt, digest, rounds, upgraded_digest } = Credentials::new(password);
        let mut inner = self.lock();
        let found = inner.records.iter_mut()
            .find(|(_, record)| record.reset_token_hash.as_deref() == Some(token_hash.as_str())
                && record.reset_token_expire.is_some_and(|exp| exp > now()));
        let (name, record) = match found {
            Some((name, record)) => (name.clone(), record),
            None => return Err(RegistryError::Invalid("that reset link is not valid or has expired".into())),
        };
        record.salt = salt;
        record.digest = digest;
        record.rounds = rounds;
        record.upgraded_digest = upgraded_digest;
        record.reset_token_hash = None;
        record.reset_token_expire = None;
        record.sessions.clear();
        let created_at = record.created_at;
        let email = record.email.clone();
        let email_verified = record.email_verified;
        self.save(&inner)?;
        Ok(Owner { name, created_at, email, email_verified })
    }

    pub fn delete(&self, name: &str) -> Result<(), RegistryError> {
        let mut inner = self.lock();
        if inner.records.remove(name).is_none() {
            return Err(RegistryError::Invalid("no such owner".into()));
        }
        self.save(&inner)
    }

    pub fn reset_password(&self, name: &str, password: &str) -> Result<(), RegistryError> {
        self.reset_password_with_email(name, password, None)
    }

    /// Admin password reset. With `raw_email`, the owner's sign-in email is
    /// set too (the admin vouches for it, as in `create_with_email`), which
    /// is how an owner created without an email gets a way to sign in.
    /// Nothing changes unless every check passes.
    pub fn reset_password_with_email(&self, name: &str, password: &str, raw_email: Option<&str>)
        -> Result<(), RegistryError> {
        let password = valid_password(password).ok_or_else(|| RegistryError::Invalid(format!(
            "passwords must be {MIN_PASSWORD}-{MAX_PASSWORD} printable ASCII characters")))?;
        let new_email = raw_email.map(checked_email).transpose()?;
        let Credentials { salt, digest, rounds, upgraded_digest } = Credentials::new(password);
        let mut inner = self.lock();
        let Some(record) = inner.records.get(name) else {
            return Err(RegistryError::Invalid("no such owner".into()));
        };
        let created_at = record.created_at;
        let (email, email_verified) = match new_email {
            Some(email) if record.email.as_deref() != Some(email.as_str()) => {
                email_free(&inner, &email, name)?;
                (Some(email), None)
            }
            _ => (record.email.clone(), record.email_verified),
        };
        // A fresh record: every pending token and every session ends.
        inner.records.insert(name.to_string(), Record {
            salt, digest, rounds, upgraded_digest, created_at, email, email_verified, ..Record::default()
        });
        self.save(&inner)
    }

    /// Owner dashboard login: email + password (the login identity is the
    /// email; the name is derived and stored). Unverified accounts cannot
    /// log in (Doug: verify-email flow). The token is returned once (only
    /// its SHA-256 hash is stored). Each login adds a session, so signing in
    /// on a second device leaves the first signed in. None = bad email or
    /// password.
    pub fn login(&self, raw_email: &str, password: &str) -> Option<(Owner, String)> {
        let email = valid_email(raw_email)?;
        let (name, credentials) = {
            let inner = self.lock();
            let (name, record) = inner.records.iter()
                .find(|(_, record)| record.email.as_deref() == Some(email.as_str()))?;
            (name.clone(), record.credentials())
        };
        // The hashes run with the lock released (see Credentials).
        if !credentials.verify(password) {
            return None;
        }
        // Lazy work-factor upgrade: legacy records (hashed at 600k) get a
        // second digest at the current ROUNDS on this successful login, so
        // the slow verify happens at most once per account.
        let upgrade = credentials.needs_upgrade()
            .then(|| hex::encode(hash(password, &credentials.salt)));
        let mut inner = self.lock();
        // The password was checked against `credentials`. If the record was
        // reset, deleted or given another email meanwhile, that check no
        // longer stands.
        let record = inner.records.get_mut(&name)
            .filter(|record| record.credentials() == credentials
                && record.email.as_deref() == Some(email.as_str()))?;
        if upgrade.is_some() {
            record.upgraded_digest = upgrade;
        }
        // Only explicitly-unverified accounts (Some(false), i.e. created
        // through self-signup) are blocked. Legacy accounts (None) predate
        // the verification feature and keep working — Doug and Aaron must
        // never be locked out by this change.
        if record.email_verified == Some(false) {
            return None;
        }
        let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());
        record.sessions.push(sha256_hex(&token));
        if record.sessions.len() > MAX_SESSIONS {
            let extra = record.sessions.len() - MAX_SESSIONS;
            record.sessions.drain(..extra);
        }
        let created_at = record.created_at;
        let email = record.email.clone();
        let email_verified = record.email_verified;
        self.save(&inner).ok()?;
        Some((Owner { name, created_at, email, email_verified }, token))
    }

    /// End one dashboard session (logout on one device). The owner's other
    /// devices stay signed in. An unknown token does nothing.
    pub fn end_session(&self, token: &str) {
        let hash = sha256_hex(token);
        let mut inner = self.lock();
        let ended = inner.records.values_mut().any(|record| {
            let before = record.sessions.len();
            record.sessions.retain(|session| *session != hash);
            record.sessions.len() != before
        });
        if ended {
            let _ = self.save(&inner);
        }
    }

    /// True when an account with this email exists but its email is not
    /// verified yet. Used by the login handler to show the "verify your
    /// email first" message instead of a generic wrong-password error.
    /// Legacy accounts (email_verified: None) predate the verification
    /// feature and count as verified — they must never be locked out.
    /// NOTE: called ONLY after the password check failed, so it cannot be
    /// used to enumerate accounts without a correct password.
    pub fn email_needs_verification(&self, email: &str) -> bool {
        let Some(email) = valid_email(email.trim()) else { return false };
        let inner = self.lock();
        inner.records.values().any(|record| {
            record.email.as_deref() == Some(email.as_str()) && record.email_verified == Some(false)
        })
    }

    /// Resolve a dashboard session cookie token to its owner, if valid.
    pub fn resolve_session(&self, token: &str) -> Option<Owner> {
        if token.is_empty() {
            return None;
        }
        let hash = sha256_hex(token);
        let inner = self.lock();
        inner.records.iter()
            .find(|(_, record)| record.sessions.contains(&hash))
            .map(|(name, record)| Owner {
                name: name.clone(), created_at: record.created_at, email: record.email.clone(),
                email_verified: record.email_verified,
            })
    }
}