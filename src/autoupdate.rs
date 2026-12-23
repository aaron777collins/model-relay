//! Worker self-update.
//!
//! `relay-worker` polls the relay's release manifest (`GET
//! /api/worker-release`) once at startup and then every N minutes (default
//! 60). When the manifest advertises a newer build for the worker's platform,
//! the worker:
//!
//! 1. refuses to start unless it is idle (no job in flight) — busy workers
//!    defer to the next check;
//! 2. downloads the binary over the same relay connection (HTTPS/WSS origin)
//!    into `<exe>.new`, hashing while it streams;
//! 3. verifies the SHA-256 against the manifest BEFORE touching anything —
//!    a mismatch deletes only the staged file and keeps the running binary;
//! 4. re-checks the idle gate (a job may have arrived during the download);
//! 5. atomically swaps: current binary -> `<exe>.prev` (rollback copy),
//!    staged file -> `<exe>`;
//! 6. re-executes itself with the original argv.
//!
//! Platform behavior:
//! - Unix (Linux/macOS): the running binary may be renamed/overwritten in
//!   place; the worker then `exec()`s the new binary, preserving PID and argv.
//! - Windows: a running `.exe` cannot be replaced or renamed. The worker
//!   launches the staged `<exe>.new` copy with the same argv and exits; the
//!   new process promotes itself at startup (renames the old binary to
//!   `<exe>.prev` and `<exe>.new` into place, best-effort). If the launch
//!   fails the old process keeps running.
//!
//! Opt-out: `--no-auto-update` flag or `RELAY_WORKER_AUTOUPDATE=0`.

use std::cmp::Ordering;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::time::Duration;

use sha2::{Digest, Sha256};

use crate::protocol::PROTOCOL;
use crate::releases::{
    ReleaseManifest, ReleaseTarget, compare_versions, platform_key, sha256_file,
};

/// Path of the manifest endpoint on the relay.
pub const MANIFEST_PATH: &str = "/api/worker-release";
/// Default minutes between release checks.
pub const DEFAULT_INTERVAL_MINUTES: u64 = 60;
/// Hard cap on a release download so a bad manifest cannot fill the disk.
pub const MAX_RELEASE_BYTES: u64 = 512 * 1024 * 1024;

/// Per-environment override of the check interval, in minutes.
pub const ENV_INTERVAL_MINUTES: &str = "RELAY_WORKER_UPDATE_INTERVAL_MINUTES";
/// Set to 0/false/off/no to disable auto-update.
pub const ENV_AUTOUPDATE: &str = "RELAY_WORKER_AUTOUPDATE";

/// Decision for a single manifest check (pure; unit-tested).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UpdateDecision {
    UpToDate,
    NoTarget,
    IncompatibleProtocol { required: u32 },
    Available(ReleaseTarget),
}

/// Choose what to do with a manifest: pick this platform's target, check the
/// protocol floor, and update only on a strictly newer semver. Unparseable
/// versions never trigger an update (monotonic by construction).
pub fn decide(manifest: &ReleaseManifest, platform: &str, current_version: &str,
              protocol: u32) -> UpdateDecision {
    let Some(target) = manifest
        .targets
        .iter()
        .find(|t| t.platform.eq_ignore_ascii_case(platform))
    else {
        return UpdateDecision::NoTarget;
    };
    if target.min_protocol > protocol {
        return UpdateDecision::IncompatibleProtocol { required: target.min_protocol };
    }
    match compare_versions(&target.version, current_version) {
        Some(Ordering::Greater) => UpdateDecision::Available(target.clone()),
        _ => UpdateDecision::UpToDate,
    }
}

/// Idle gate: an update may only proceed when no job is in flight. Returns
/// the number of busy jobs when it refuses.
pub fn idle_gate(busy_jobs: usize) -> Result<(), usize> {
    if busy_jobs == 0 { Ok(()) } else { Err(busy_jobs) }
}

/// Whether auto-update is enabled given the CLI flag and the environment.
pub fn autoupdate_enabled(flag_disabled: bool) -> bool {
    if flag_disabled {
        return false;
    }
    match std::env::var(ENV_AUTOUPDATE) {
        Ok(value) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "off" | "no"
        ),
        Err(_) => true,
    }
}

/// Resolve the poll interval: CLI flag wins over env var, default 60 min.
pub fn resolve_interval_minutes(flag: Option<u64>, env_value: Option<&str>) -> u64 {
    let from_env = env_value.and_then(|raw| raw.trim().parse::<u64>().ok()).filter(|m| *m > 0);
    flag.or(from_env).unwrap_or(DEFAULT_INTERVAL_MINUTES).max(1)
}

/// Derive the manifest URL from the worker's `--server` URL:
/// `wss://host/worker` -> `https://host/api/worker-release`;
/// `ws://127.0.0.1:8395/worker` -> `http://127.0.0.1:8395/api/worker-release`.
/// Plain `ws://` is only accepted for loopback hosts (matching `--server`).
pub fn manifest_url(server: &str) -> Option<url::Url> {
    let mut url = url::Url::parse(server).ok()?;
    let loopback = matches!(url.host_str(), Some("127.0.0.1") | Some("localhost") | Some("::1") | Some("[::1]"));
    let scheme = match url.scheme() {
        "wss" => "https",
        "ws" if loopback => "http",
        _ => return None,
    };
    url.set_scheme(scheme).ok()?;
    url.set_path(MANIFEST_PATH);
    url.set_query(None);
    url.set_fragment(None);
    Some(url)
}

/// Exponential backoff after consecutive failures: base * 2^(failures-1),
/// capped at 16x base. `failures` is the count including the failure that
/// just happened (>= 1).
pub fn backoff_delay(base: Duration, failures: u32) -> Duration {
    let shift = failures.saturating_sub(1).min(4);
    base.saturating_mul(1u32 << shift)
}

/// The canonical install path of the worker binary: `exe` with any number
/// of `.new` / `.prev` suffixes stripped from its file name. Staging and
/// promotion always operate on THIS path, never on the running binary's
/// current path, so a previously failed promotion cannot stack suffixes
/// (the `relay-worker.exe.new.new` bug seen on DougieProArt, Dec 22 2026:
/// a process left running from `.new` staged its next update as `.new.new`).
pub fn canonical_exe(exe: &Path) -> PathBuf {
    let mut name = exe
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default()
        .to_string();
    loop {
        let stripped = [".new", ".prev"].iter().find_map(|s| name.strip_suffix(s));
        match stripped {
            Some(rest) => name = rest.to_string(),
            None => break,
        }
    }
    exe.with_file_name(name)
}

/// Staged download path next to the canonical executable. Callers pass the
/// canonical path (see [`canonical_exe`]); the staged file is always
/// `<canonical>.new` no matter what the running process was launched from.
pub fn staged_path(exe: &Path) -> PathBuf {
    let mut os = exe.as_os_str().to_os_string();
    os.push(".new");
    PathBuf::from(os)
}

/// Rollback copy kept next to the current executable.
pub fn prev_path(exe: &Path) -> PathBuf {
    let mut os = exe.as_os_str().to_os_string();
    os.push(".prev");
    PathBuf::from(os)
}

/// Promotes a staged binary when the worker was launched from `<exe>.new`
/// (the Windows update path): renames the current binary to `<exe>.prev`
/// and `<exe>.new` to `<exe>`. Returns the promoted path on success.
///
/// Retries briefly because on Windows the old process may still hold the
/// canonical executable open for a moment after spawning its successor.
pub fn promote_pending_update(current_exe: &Path) -> Option<PathBuf> {
    let canonical = canonical_exe(current_exe);
    if canonical.as_os_str() == current_exe.as_os_str() {
        // Launched from the canonical name — nothing staged to promote.
        return None;
    }
    let prev = prev_path(&canonical);
    for attempt in 0..20 {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(250));
        }
        if canonical.exists() {
            if prev.exists() {
                let _ = fs::remove_file(&prev);
            }
            if let Err(err) = fs::rename(&canonical, &prev) {
                tracing::debug!("promote: cannot move {} aside yet: {err}", canonical.display());
                continue;
            }
        }
        match fs::rename(current_exe, &canonical) {
            Ok(()) => return Some(canonical),
            Err(err) => {
                tracing::debug!("promote: cannot move staged binary into place yet: {err}");
                // Put the previous binary back if we already moved it aside.
                if prev.exists() && !canonical.exists() {
                    let _ = fs::rename(&prev, &canonical);
                }
            }
        }
    }
    None
}

/// Atomic swap on Unix: current -> `.prev`, staged -> current.
pub fn swap_binary(exe: &Path, staged: &Path) -> std::io::Result<()> {
    let prev = prev_path(exe);
    if exe.exists() {
        if prev.exists() {
            fs::remove_file(&prev)?;
        }
        fs::rename(exe, &prev)?;
    }
    if let Err(err) = fs::rename(staged, exe) {
        // Second half failed: restore the working binary so we never leave
        // the install without a runnable executable.
        if prev.exists() && !exe.exists() {
            let _ = fs::rename(&prev, exe);
        }
        return Err(err);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = fs::set_permissions(exe, fs::Permissions::from_mode(0o755));
    }
    Ok(())
}

/// Streaming download + SHA-256 verification into `dest`. Writes to `dest`
/// directly; a failed or mismatched download removes only `dest`. Returns
/// Err (with a human-readable reason) on any failure — the caller keeps
/// running the current binary.
pub async fn download_and_verify(client: &reqwest::Client, url: &str, dest: &Path,
                                 expected_sha256: &str) -> Result<u64, String> {
    use futures::StreamExt;
    use tokio::io::AsyncWriteExt;

    let response = client
        .get(url)
        .send()
        .await
        .map_err(|err| format!("download request failed: {err}"))?;
    if !response.status().is_success() {
        return Err(format!("download returned HTTP {}", response.status()));
    }
    if let Some(len) = response.content_length() {
        if len > MAX_RELEASE_BYTES {
            return Err(format!("release is {len} bytes (cap {MAX_RELEASE_BYTES})"));
        }
    }
    let mut file = tokio::fs::File::create(dest)
        .await
        .map_err(|err| format!("cannot create {}: {err}", dest.display()))?;
    let mut hasher = Sha256::new();
    let mut written: u64 = 0;
    let mut stream = response.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = match chunk {
            Ok(chunk) => chunk,
            Err(err) => {
                let _ = fs::remove_file(dest);
                return Err(format!("download stream error: {err}"));
            }
        };
        written += chunk.len() as u64;
        if written > MAX_RELEASE_BYTES {
            let _ = fs::remove_file(dest);
            return Err(format!("release exceeds the {MAX_RELEASE_BYTES} byte cap"));
        }
        hasher.update(&chunk);
        if let Err(err) = file.write_all(&chunk).await {
            let _ = fs::remove_file(dest);
            return Err(format!("cannot write {}: {err}", dest.display()));
        }
    }
    if let Err(err) = file.flush().await {
        let _ = fs::remove_file(dest);
        return Err(format!("cannot flush {}: {err}", dest.display()));
    }
    drop(file);
    let digest = hex::encode(hasher.finalize());
    if !digest.eq_ignore_ascii_case(expected_sha256.trim()) {
        let _ = fs::remove_file(dest);
        return Err(format!(
            "sha256 mismatch: downloaded {digest}, manifest says {} — keeping the current binary",
            expected_sha256.trim()
        ));
    }
    Ok(written)
}

/// Re-launch the (already swapped) binary with the original arguments.
/// On Unix this exec-replaces the process and therefore never returns on
/// success. On Windows it spawns the new process and exits; returns the
/// error if spawning failed.
pub fn restart_self(exe: &Path, args: &[OsString]) -> std::io::Error {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        tracing::info!("restarting into {} with {} argument(s)", exe.display(), args.len());
        std::process::Command::new(exe).args(args).exec()
    }
    #[cfg(windows)]
    {
        match std::process::Command::new(exe).args(args).spawn() {
            Ok(child) => {
                tracing::info!("spawned updated worker pid {} from {}; exiting", child.id(), exe.display());
                std::process::exit(0);
            }
            Err(err) => {
                tracing::error!("cannot spawn updated worker {}: {err}", exe.display());
                err
            }
        }
    }
}

/// Shared live state observed by the update loop: jobs in flight.
#[derive(Default)]
pub struct BusyCounter(AtomicUsize);

impl BusyCounter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self(AtomicUsize::new(0)))
    }

    pub fn load(&self) -> usize {
        self.0.load(AtomicOrdering::Relaxed)
    }

    pub fn guard(self: &Arc<Self>) -> BusyGuard {
        self.0.fetch_add(1, AtomicOrdering::Relaxed);
        BusyGuard(self.clone())
    }
}

/// Decrements the in-flight counter when dropped (including on task abort).
pub struct BusyGuard(Arc<BusyCounter>);

impl Drop for BusyGuard {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, AtomicOrdering::Relaxed);
    }
}

/// Everything the update loop needs. Cloned per worker process.
#[derive(Clone)]
pub struct UpdateConfig {
    pub manifest_url: url::Url,
    pub interval: Duration,
    pub exe: PathBuf,
    pub args: Vec<OsString>,
    pub current_version: String,
}

/// Outcome of one check cycle (logged + unit-testable). A successful install
/// ends in `restart_self`, which never returns on success, so there is no
/// "installed" variant — only these skip/defer outcomes and errors.
#[derive(Debug)]
pub enum CheckOutcome {
    UpToDate,
    NoTarget,
    IncompatibleProtocol { required: u32 },
    Deferred { available: String, busy_jobs: usize },
}

/// One manifest check + (when eligible) download, verify, swap, restart.
pub async fn check_once(client: &reqwest::Client, cfg: &UpdateConfig,
                        busy: &Arc<BusyCounter>) -> Result<CheckOutcome, String> {
    let response = client
        .get(cfg.manifest_url.clone())
        .send()
        .await
        .map_err(|err| format!("manifest request failed: {err}"))?;
    if !response.status().is_success() {
        return Err(format!("manifest returned HTTP {}", response.status()));
    }
    let manifest: ReleaseManifest = response
        .json()
        .await
        .map_err(|err| format!("manifest is not valid JSON: {err}"))?;
    manifest.validate().map_err(|err| format!("manifest rejected: {err}"))?;

    let platform = platform_key();
    let target = match decide(&manifest, &platform, &cfg.current_version, PROTOCOL) {
        UpdateDecision::UpToDate => {
            tracing::info!(
                "release check: up to date (current {}, manifest latest {})",
                cfg.current_version, manifest.latest
            );
            return Ok(CheckOutcome::UpToDate);
        }
        UpdateDecision::NoTarget => {
            tracing::info!("release check: no release published for {platform}");
            return Ok(CheckOutcome::NoTarget);
        }
        UpdateDecision::IncompatibleProtocol { required } => {
            tracing::warn!(
                "release check: {} requires protocol {required} but this worker speaks {PROTOCOL}; skipping",
                manifest.latest
            );
            return Ok(CheckOutcome::IncompatibleProtocol { required });
        }
        UpdateDecision::Available(target) => target,
    };

    if let Err(busy_jobs) = idle_gate(busy.load()) {
        tracing::info!(
            "release check: {} {} available but {busy_jobs} job(s) in flight; deferring to the next check",
            target.version, target.platform
        );
        return Ok(CheckOutcome::Deferred { available: target.version, busy_jobs });
    }

    let staged = staged_path(&cfg.exe);
    let url = cfg
        .manifest_url
        .join(&target.url)
        .map_err(|err| format!("invalid release url {:?}: {err}", target.url))?;

    // Reuse a previously downloaded staged file only if it still hashes to the
    // manifest value (a partial/corrupt leftover is discarded).
    let reused = match sha256_file(&staged) {
        Ok(sha) if sha.eq_ignore_ascii_case(&target.sha256) => {
            tracing::info!("release check: reusing verified staged file {}", staged.display());
            true
        }
        Ok(_) => {
            let _ = fs::remove_file(&staged);
            false
        }
        Err(_) => false,
    };
    if !reused {
        tracing::info!(
            "release check: downloading {} {} from {url}",
            target.version, target.platform
        );
        let bytes = download_and_verify(client, url.as_str(), &staged, &target.sha256).await?;
        tracing::info!("release check: downloaded {} bytes; sha256 verified ({})", bytes, target.sha256);
    }

    // A job may have arrived while we were downloading: never swap under it.
    if let Err(busy_jobs) = idle_gate(busy.load()) {
        tracing::info!(
            "release check: update {} verified but {busy_jobs} job(s) started in flight; deferring swap",
            target.version
        );
        return Ok(CheckOutcome::Deferred { available: target.version, busy_jobs });
    }

    #[cfg(unix)]
    {
        swap_binary(&cfg.exe, &staged).map_err(|err| format!("binary swap failed: {err}"))?;
        tracing::info!(
            "release check: swapped {} -> {} (previous kept at {}); restarting",
            cfg.current_version,
            target.version,
            prev_path(&cfg.exe).display()
        );
        let err = restart_self(&cfg.exe, &cfg.args);
        Err(format!("exec of updated binary failed: {err}"))
    }
    #[cfg(windows)]
    {
        // A running .exe cannot be renamed or overwritten on Windows: launch
        // the staged copy with the same argv and exit; the new process
        // promotes itself to the canonical path at startup.
        tracing::info!(
            "release check: update {} verified; spawning staged copy and exiting (Windows cannot replace a running exe)",
            target.version
        );
        let err = restart_self(&staged, &cfg.args);
        Err(format!("spawn of staged binary failed: {err}; keeping the current version"))
    }
}

/// Background loop: check once at startup, then every `interval`, with
/// exponential backoff on consecutive failures.
pub async fn update_loop(client: reqwest::Client, cfg: UpdateConfig, busy: Arc<BusyCounter>) {
    let mut failures: u32 = 0;
    loop {
        let delay = match check_once(&client, &cfg, &busy).await {
            Ok(_) => {
                failures = 0;
                cfg.interval
            }
            Err(err) => {
                failures = failures.saturating_add(1);
                let delay = backoff_delay(cfg.interval, failures);
                tracing::error!(
                    "release check failed: {err}; keeping version {}; retrying in {} min",
                    cfg.current_version,
                    delay.as_secs() / 60
                );
                delay
            }
        };
        tokio::time::sleep(delay).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::releases::{MANIFEST_SCHEMA, sha256_hex};
    use std::sync::Mutex;

    static ENV_LOCK: Mutex<()> = Mutex::new(());

    fn manifest_with(version: &str, platform: &str, min_protocol: u32) -> ReleaseManifest {
        ReleaseManifest {
            schema: MANIFEST_SCHEMA,
            latest: version.to_string(),
            protocol: PROTOCOL,
            targets: vec![ReleaseTarget {
                platform: platform.to_string(),
                version: version.to_string(),
                sha256: sha256_hex(b"binary"),
                url: format!("/releases/relay-worker-{version}-{platform}"),
                notes: String::new(),
                min_protocol,
            }],
        }
    }

    #[test]
    fn decide_updates_only_when_strictly_newer() {
        let manifest = manifest_with("0.8.0", "linux-x86_64", PROTOCOL);
        match decide(&manifest, "linux-x86_64", "0.7.0", PROTOCOL) {
            UpdateDecision::Available(target) => assert_eq!(target.version, "0.8.0"),
            other => panic!("expected Available, got {other:?}"),
        }
        assert_eq!(decide(&manifest, "linux-x86_64", "0.8.0", PROTOCOL), UpdateDecision::UpToDate);
        assert_eq!(decide(&manifest, "linux-x86_64", "0.9.0", PROTOCOL), UpdateDecision::UpToDate);
        assert_eq!(decide(&manifest, "linux-x86_64", "0.10.0", PROTOCOL), UpdateDecision::UpToDate);
    }

    #[test]
    fn decide_ignores_other_platforms_and_invalid_versions() {
        let manifest = manifest_with("0.8.0", "linux-x86_64", PROTOCOL);
        assert_eq!(decide(&manifest, "windows-x86_64", "0.7.0", PROTOCOL), UpdateDecision::NoTarget);
        // Unparseable current version: no update (monotonic safety).
        assert_eq!(decide(&manifest, "linux-x86_64", "not-a-version", PROTOCOL), UpdateDecision::UpToDate);
        let mut bad = manifest.clone();
        bad.targets[0].version = "latest".into();
        assert_eq!(decide(&bad, "linux-x86_64", "0.7.0", PROTOCOL), UpdateDecision::UpToDate);
    }

    #[test]
    fn decide_skips_releases_requiring_newer_protocol() {
        let manifest = manifest_with("0.8.0", "linux-x86_64", PROTOCOL + 1);
        assert_eq!(
            decide(&manifest, "linux-x86_64", "0.7.0", PROTOCOL),
            UpdateDecision::IncompatibleProtocol { required: PROTOCOL + 1 }
        );
        // Same release is acceptable once the worker speaks the newer protocol.
        assert!(matches!(
            decide(&manifest, "linux-x86_64", "0.7.0", PROTOCOL + 1),
            UpdateDecision::Available(_)
        ));
    }

    #[test]
    fn idle_gate_requires_zero_jobs_in_flight() {
        assert!(idle_gate(0).is_ok());
        assert_eq!(idle_gate(1), Err(1));
        assert_eq!(idle_gate(4), Err(4));
    }

    #[test]
    fn busy_counter_guard_tracks_in_flight_jobs() {
        let counter = BusyCounter::new();
        assert_eq!(counter.load(), 0);
        {
            let _a = counter.guard();
            let _b = counter.guard();
            assert_eq!(counter.load(), 2);
            assert!(idle_gate(counter.load()).is_err());
        }
        assert_eq!(counter.load(), 0);
        assert!(idle_gate(counter.load()).is_ok());
    }

    #[test]
    fn autoupdate_opt_out_flag_and_env() {
        let _lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        unsafe { std::env::remove_var(ENV_AUTOUPDATE) };
        assert!(autoupdate_enabled(false));
        assert!(!autoupdate_enabled(true));
        for disabled in ["0", "false", "OFF", "no", " 0 "] {
            unsafe { std::env::set_var(ENV_AUTOUPDATE, disabled) };
            assert!(!autoupdate_enabled(false), "value {disabled:?} should disable updates");
        }
        for enabled in ["1", "true", "yes", "anything"] {
            unsafe { std::env::set_var(ENV_AUTOUPDATE, enabled) };
            assert!(autoupdate_enabled(false), "value {enabled:?} should keep updates on");
        }
        unsafe { std::env::remove_var(ENV_AUTOUPDATE) };
    }

    #[test]
    fn interval_resolution_prefers_flag_then_env_then_default() {
        assert_eq!(resolve_interval_minutes(None, None), DEFAULT_INTERVAL_MINUTES);
        assert_eq!(resolve_interval_minutes(Some(5), None), 5);
        assert_eq!(resolve_interval_minutes(Some(5), Some("30")), 5);
        assert_eq!(resolve_interval_minutes(None, Some("30")), 30);
        assert_eq!(resolve_interval_minutes(None, Some("junk")), DEFAULT_INTERVAL_MINUTES);
        assert_eq!(resolve_interval_minutes(None, Some("0")), DEFAULT_INTERVAL_MINUTES);
        assert_eq!(resolve_interval_minutes(Some(0), None), 1);
    }

    #[test]
    fn manifest_url_derives_https_or_loopback_http() {
        assert_eq!(
            manifest_url("wss://openmytoken.com/worker").unwrap().as_str(),
            "https://openmytoken.com/api/worker-release"
        );
        assert_eq!(
            manifest_url("wss://openmytoken.com").unwrap().as_str(),
            "https://openmytoken.com/api/worker-release"
        );
        assert_eq!(
            manifest_url("wss://host.example:8443/custom").unwrap().as_str(),
            "https://host.example:8443/api/worker-release"
        );
        assert_eq!(
            manifest_url("ws://127.0.0.1:8395/worker").unwrap().as_str(),
            "http://127.0.0.1:8395/api/worker-release"
        );
        assert_eq!(
            manifest_url("ws://localhost:8395/").unwrap().as_str(),
            "http://localhost:8395/api/worker-release"
        );
        // Plain ws to a remote host is not allowed (matches --server rules).
        assert!(manifest_url("ws://relay.example.com/worker").is_none());
        assert!(manifest_url("http://127.0.0.1:8395/").is_none());
        assert!(manifest_url("not a url").is_none());
    }

    #[test]
    fn backoff_doubles_and_caps() {
        let base = Duration::from_secs(3600);
        assert_eq!(backoff_delay(base, 1), base);
        assert_eq!(backoff_delay(base, 2), base * 2);
        assert_eq!(backoff_delay(base, 3), base * 4);
        assert_eq!(backoff_delay(base, 4), base * 8);
        assert_eq!(backoff_delay(base, 5), base * 16);
        assert_eq!(backoff_delay(base, 9), base * 16);
    }

    #[test]
    fn staged_and_prev_paths_sit_next_to_the_binary() {
        let exe = Path::new("/opt/relay/relay-worker");
        assert_eq!(staged_path(exe), PathBuf::from("/opt/relay/relay-worker.new"));
        assert_eq!(prev_path(exe), PathBuf::from("/opt/relay/relay-worker.prev"));
        let win = Path::new("C:/relay/relay-worker.exe");
        assert_eq!(staged_path(win), PathBuf::from("C:/relay/relay-worker.exe.new"));
    }

    fn temp_dir(tag: &str) -> PathBuf {
        let mut dir = std::env::temp_dir();
        dir.push(format!("model-relay-autoupdate-test-{tag}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn swap_keeps_previous_binary_for_rollback() {
        let dir = temp_dir("swap");
        let exe = dir.join("relay-worker");
        let staged = staged_path(&exe);
        fs::write(&exe, b"old-build").unwrap();
        fs::write(&staged, b"new-build").unwrap();
        swap_binary(&exe, &staged).unwrap();
        assert_eq!(fs::read(&exe).unwrap(), b"new-build");
        assert_eq!(fs::read(prev_path(&exe)).unwrap(), b"old-build");
        assert!(!staged.exists());

        // A second swap replaces the rollback copy with the then-current build.
        fs::write(&staged, b"newer-build").unwrap();
        swap_binary(&exe, &staged).unwrap();
        assert_eq!(fs::read(&exe).unwrap(), b"newer-build");
        assert_eq!(fs::read(prev_path(&exe)).unwrap(), b"new-build");
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn swap_restores_old_binary_if_staging_rename_fails() {
        let dir = temp_dir("swap-restore");
        let exe = dir.join("relay-worker");
        fs::write(&exe, b"old-build").unwrap();
        // Staged file does not exist -> second rename fails.
        let staged = dir.join("missing.new");
        assert!(swap_binary(&exe, &staged).is_err());
        assert_eq!(fs::read(&exe).unwrap(), b"old-build");
        assert!(!prev_path(&exe).exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn promote_pending_update_installs_staged_copy() {
        let dir = temp_dir("promote");
        let canonical = dir.join("relay-worker.exe");
        let staged = staged_path(&canonical);
        fs::write(&canonical, b"old-build").unwrap();
        fs::write(&staged, b"new-build").unwrap();
        let promoted = promote_pending_update(&staged).expect("promotion succeeds");
        assert_eq!(promoted, canonical);
        assert_eq!(fs::read(&canonical).unwrap(), b"new-build");
        assert_eq!(fs::read(prev_path(&canonical)).unwrap(), b"old-build");
        assert!(!staged.exists());
        // A canonical path (no ".new" suffix) is left alone.
        assert!(promote_pending_update(&canonical).is_none());
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn canonical_exe_strips_stacked_suffixes() {
        assert_eq!(
            canonical_exe(Path::new("C:/relay/relay-worker.exe")),
            PathBuf::from("C:/relay/relay-worker.exe")
        );
        assert_eq!(
            canonical_exe(Path::new("C:/relay/relay-worker.exe.new")),
            PathBuf::from("C:/relay/relay-worker.exe")
        );
        // The Dec 22 2026 field state: a process left running from a
        // double-suffixed staged file.
        assert_eq!(
            canonical_exe(Path::new("C:/relay/relay-worker.exe.new.new")),
            PathBuf::from("C:/relay/relay-worker.exe")
        );
        assert_eq!(
            canonical_exe(Path::new("C:/relay/relay-worker.exe.new.prev")),
            PathBuf::from("C:/relay/relay-worker.exe")
        );
        assert_eq!(
            canonical_exe(Path::new("/opt/relay/relay-worker.new")),
            PathBuf::from("/opt/relay/relay-worker")
        );
        // Nothing to strip, no path separator surprises.
        assert_eq!(
            canonical_exe(Path::new("/opt/relay/worker")),
            PathBuf::from("/opt/relay/worker")
        );
    }

    #[test]
    fn staging_targets_the_canonical_path_from_a_suffixed_process() {
        // A process running from `.new` (failed promotion) must stage the
        // next update at `<canonical>.new`, NOT `<canonical>.new.new`.
        let running = Path::new("C:/relay/relay-worker.exe.new");
        assert_eq!(
            staged_path(&canonical_exe(running)),
            PathBuf::from("C:/relay/relay-worker.exe.new")
        );
        let running2 = Path::new("C:/relay/relay-worker.exe.new.new");
        assert_eq!(
            staged_path(&canonical_exe(running2)),
            PathBuf::from("C:/relay/relay-worker.exe.new")
        );
    }

    #[test]
    fn promote_recovers_from_stacked_suffixes() {
        // Field state (DougieProArt, Dec 22 2026): canonical holds a stale
        // build, the process runs from a `.new.new` file. Promotion must
        // install the running build at the canonical path and keep the stale
        // one as the rollback copy.
        let dir = temp_dir("promote-stacked");
        let canonical = dir.join("relay-worker.exe");
        let running = dir.join("relay-worker.exe.new.new");
        fs::write(&canonical, b"stale-build").unwrap();
        fs::write(&running, b"current-build").unwrap();
        // Stale leftovers from earlier failed rounds must not block it.
        fs::write(dir.join("relay-worker.exe.prev"), b"older-build").unwrap();

        let promoted = promote_pending_update(&running).expect("promotion succeeds");
        assert_eq!(promoted, canonical);
        assert_eq!(fs::read(&canonical).unwrap(), b"current-build");
        assert_eq!(fs::read(prev_path(&canonical)).unwrap(), b"stale-build");
        assert!(!running.exists());
        let _ = fs::remove_dir_all(&dir);
    }
}
