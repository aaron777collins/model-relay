//! Worker self-update.
//!
//! `relay-worker` polls the relay's release manifest (`GET
//! /api/worker-release`) once at startup and then every N minutes (default
//! 60). When the manifest advertises a newer build for the worker's platform,
//! the worker:
//!
//! 1. refuses to start unless it is idle (no job in flight); a busy worker
//!    tries again in a couple of minutes;
//! 2. downloads the binary over the same relay connection (HTTPS/WSS origin)
//!    into `<exe>.new` (or `<exe>.new.new` when that is the running file),
//!    hashing while it streams;
//! 3. verifies the SHA-256 against the manifest BEFORE touching anything —
//!    a mismatch deletes only the staged file and keeps the running binary;
//! 4. runs the staged file with `--version` and checks that it starts and
//!    reports the advertised version; a build that cannot run on this
//!    machine is deleted and the running binary is kept, and a build that
//!    reports another version than its label is remembered in
//!    `<exe>.mislabeled` so it is not downloaded again;
//! 5. re-checks the idle gate (a job may have arrived during the download)
//!    and, in the same atomic step, holds off new jobs until the restart
//!    (a job that arrives then waits, and runs if the restart fails);
//! 6. atomically swaps: current binary -> `<exe>.prev` (rollback copy),
//!    staged file -> `<exe>`, and writes `<exe>.unconfirmed`;
//! 7. re-executes itself with the original argv, and rolls the swap back if
//!    that fails.
//!
//! The new build deletes `<exe>.unconfirmed` once it has registered with the
//! relay. Until then `.prev` is the last known-good build, and a further
//! update replaces the unproven build instead of rotating it over `.prev`.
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
/// How soon an update that was deferred because a job was running is
/// tried again (never later than the regular interval).
pub const DEFERRED_RETRY: Duration = Duration::from_secs(2 * 60);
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
    autoupdate_enabled_with(flag_disabled, std::env::var(ENV_AUTOUPDATE).ok().as_deref())
}

/// Same as `autoupdate_enabled`, with the env var's value passed in.
pub fn autoupdate_enabled_with(flag_disabled: bool, env_value: Option<&str>) -> bool {
    if flag_disabled {
        return false;
    }
    match env_value {
        Some(value) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "off" | "no"
        ),
        None => true,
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

/// Staged download path next to an executable: `<exe>.new`.
pub fn staged_path(exe: &Path) -> PathBuf {
    let mut os = exe.as_os_str().to_os_string();
    os.push(".new");
    PathBuf::from(os)
}

/// Where the next build is downloaded: `<canonical>.new`, unless this
/// process is itself running from that file. That happens on Windows when
/// promotion failed (see [`promote_pending_update`]), and a running exe
/// cannot be overwritten, so the build goes to `<canonical>.new.new`
/// instead. [`canonical_exe`] strips both suffixes, so the new process
/// retries the promotion at startup as usual, and the names alternate
/// rather than stack.
pub fn staging_path(canonical: &Path, running: &Path) -> PathBuf {
    let staged = staged_path(canonical);
    if staged == running { staged_path(&staged) } else { staged }
}

/// Rollback copy kept next to the current executable.
pub fn prev_path(exe: &Path) -> PathBuf {
    let mut os = exe.as_os_str().to_os_string();
    os.push(".prev");
    PathBuf::from(os)
}

/// Marker kept next to the binary from the moment an update is installed
/// until that build first registers with the relay. While it exists the
/// installed build is unproven and `<exe>.prev` is the last build known to
/// work, so the next update must not replace `.prev`.
pub fn unconfirmed_marker_path(exe: &Path) -> PathBuf {
    let mut os = exe.as_os_str().to_os_string();
    os.push(".unconfirmed");
    PathBuf::from(os)
}

/// True while the installed build has not registered yet AND a rollback
/// copy exists, meaning `.prev` is the only known-good build.
fn prev_is_last_known_good(exe: &Path) -> bool {
    unconfirmed_marker_path(exe).exists() && prev_path(exe).exists()
}

/// Records that the installed build works (it registered with the relay),
/// so a later update may rotate it into `.prev`. Returns true when this
/// cleared a pending marker.
pub fn confirm_installed(exe: &Path) -> bool {
    fs::remove_file(unconfirmed_marker_path(exe)).is_ok()
}

/// Marker holding the SHA-256 of a published build that ran but reported
/// another version than its label (an operator named the file 0.9.0 but
/// built it from a 0.8.7 tree). That build can never pass the smoke test,
/// so the worker skips it instead of downloading it again at every check.
/// A different build under any label is tried as usual.
pub fn mislabeled_marker_path(exe: &Path) -> PathBuf {
    let mut os = exe.as_os_str().to_os_string();
    os.push(".mislabeled");
    PathBuf::from(os)
}

/// True when the build with this SHA-256 was already rejected as mislabeled.
fn is_known_mislabeled(exe: &Path, sha256: &str) -> bool {
    fs::read_to_string(mislabeled_marker_path(exe))
        .is_ok_and(|marker| marker.trim().eq_ignore_ascii_case(sha256.trim()))
}

/// Promotes a staged binary when the worker was launched from `<exe>.new`
/// (the Windows update path): renames the current binary to `<exe>.prev`
/// and `<exe>.new` to `<exe>`. Returns the promoted path on success. If the
/// binary being replaced never registered, it is dropped instead and the
/// existing `.prev` is kept as the known-good copy.
///
/// Retries briefly because on Windows the old process may still hold the
/// canonical executable open for a moment after spawning its successor.
pub fn promote_pending_update(current_exe: &Path) -> Option<PathBuf> {
    let canonical = canonical_exe(current_exe);
    if canonical.as_os_str() == current_exe.as_os_str() {
        // Launched from the canonical name, so nothing staged to promote.
        return None;
    }
    let prev = prev_path(&canonical);
    let marker = unconfirmed_marker_path(&canonical);
    for attempt in 0..20 {
        if attempt > 0 {
            std::thread::sleep(Duration::from_millis(250));
        }
        if canonical.exists() {
            let set_aside = if prev_is_last_known_good(&canonical) {
                fs::remove_file(&canonical)
            } else {
                if prev.exists() {
                    let _ = fs::remove_file(&prev);
                }
                fs::rename(&canonical, &prev)
            };
            if let Err(err) = set_aside {
                tracing::debug!("promote: cannot move {} aside yet: {err}", canonical.display());
                continue;
            }
        }
        match fs::rename(current_exe, &canonical) {
            Ok(()) => {
                if let Err(err) = fs::write(&marker, b"") {
                    tracing::warn!("promote: cannot write {}: {err}", marker.display());
                }
                return Some(canonical);
            }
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

/// Atomic swap on Unix: current -> `.prev`, staged -> current, and marks the
/// new build unconfirmed. If the current build is itself unconfirmed, the
/// staged file replaces it directly and `.prev` (the last known-good build)
/// is kept.
pub fn swap_binary(exe: &Path, staged: &Path) -> std::io::Result<()> {
    let prev = prev_path(exe);
    let marker = unconfirmed_marker_path(exe);
    let keep_prev = prev_is_last_known_good(exe);
    if exe.exists() && !keep_prev {
        if prev.exists() {
            fs::remove_file(&prev)?;
        }
        fs::rename(exe, &prev)?;
    }
    if let Err(err) = fs::write(&marker, b"").and_then(|()| fs::rename(staged, exe)) {
        // Restore the working binary so we never leave the install without
        // a runnable executable.
        if prev.exists() && !exe.exists() {
            let _ = fs::rename(&prev, exe);
        }
        if !keep_prev {
            let _ = fs::remove_file(&marker);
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

/// Undoes [`swap_binary`] when the new build could not be started: moves
/// the rollback copy back to `exe` and clears the pending marker.
pub fn rollback_swap(exe: &Path) -> std::io::Result<()> {
    let prev = prev_path(exe);
    if prev.exists() {
        fs::rename(&prev, exe)?;
    }
    match fs::remove_file(unconfirmed_marker_path(exe)) {
        Err(err) if err.kind() != std::io::ErrorKind::NotFound => Err(err),
        _ => Ok(()),
    }
}

/// Swaps the staged build in and restarts into it. `restart` only returns
/// when it failed (on Unix it is `exec`); the swap is then rolled back so
/// the bad build is not left installed for the next check to rotate over
/// the good `.prev`. Returns the error to report.
pub fn swap_and_restart(exe: &Path, staged: &Path,
                        restart: impl FnOnce(&Path) -> std::io::Error) -> String {
    if let Err(err) = swap_binary(exe, staged) {
        return format!("binary swap failed: {err}");
    }
    tracing::info!(
        "release check: installed {} (previous kept at {}); restarting",
        exe.display(),
        prev_path(exe).display()
    );
    let err = restart(exe);
    match rollback_swap(exe) {
        Ok(()) => format!("exec of updated binary failed: {err}; restored the previous binary"),
        Err(rollback) => format!(
            "exec of updated binary failed: {err}; could not restore the previous binary: {rollback}"
        ),
    }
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
    if let Some(len) = response.content_length()
        && len > MAX_RELEASE_BYTES
    {
        return Err(format!("release is {len} bytes (cap {MAX_RELEASE_BYTES})"));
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

/// How long a downloaded build gets to answer `--version` before the update
/// is abandoned.
pub const SMOKE_TEST_TIMEOUT: Duration = Duration::from_secs(10);

/// Why a staged build failed its smoke test.
#[derive(Debug)]
pub enum SmokeFailure {
    /// It could not be run here, crashed or hung.
    CannotRun(String),
    /// It ran and exited cleanly but reported another version than the
    /// manifest's label. Downloading it again will not change that.
    WrongVersion(String),
}

impl std::fmt::Display for SmokeFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::CannotRun(reason) | Self::WrongVersion(reason) => f.write_str(reason),
        }
    }
}

/// Runs a staged build with `--version` before it replaces anything. A
/// matching hash only proves the download is the published file, not that
/// it starts here: a build linked against a newer glibc, missing a shared
/// library or built for the wrong architecture would otherwise be swapped
/// in, exec'd, die at once and leave the machine offline. On any failure the
/// staged file is deleted and the running binary is left alone.
pub async fn smoke_test_staged(staged: &Path, expected_version: &str,
                               timeout: Duration) -> Result<(), SmokeFailure> {
    let result = run_version_check(staged, expected_version, timeout).await;
    if result.is_err() {
        let _ = fs::remove_file(staged);
    }
    result
}

async fn run_version_check(binary: &Path, expected_version: &str,
                           timeout: Duration) -> Result<(), SmokeFailure> {
    use SmokeFailure::{CannotRun, WrongVersion};
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(binary, fs::Permissions::from_mode(0o755))
            .map_err(|err| CannotRun(format!("cannot mark {} executable: {err}", binary.display())))?;
    }
    let output = tokio::time::timeout(timeout, version_output(binary))
        .await
        .map_err(|_| CannotRun(format!(
            "{} --version did not exit within {}s", binary.display(), timeout.as_secs())))?
        .map_err(|err| CannotRun(format!("cannot run {} --version: {err}", binary.display())))?;
    if !output.status.success() {
        return Err(CannotRun(format!(
            "{} --version failed ({}): {}",
            binary.display(),
            output.status,
            String::from_utf8_lossy(&output.stderr).trim()
        )));
    }
    let stdout = String::from_utf8_lossy(&output.stdout);
    let reports_expected = stdout
        .split_whitespace()
        .any(|word| compare_versions(word, expected_version) == Some(Ordering::Equal));
    if !reports_expected {
        return Err(WrongVersion(format!(
            "{} --version printed {:?}, expected version {expected_version}",
            binary.display(),
            stdout.trim()
        )));
    }
    Ok(())
}

/// `<binary> --version`, retried briefly while Linux reports the file as
/// busy: a file that was just written can be "text file busy" for a moment
/// if another thread forked while it was still open for writing.
async fn version_output(binary: &Path) -> std::io::Result<std::process::Output> {
    let mut attempts = 0;
    loop {
        let result = tokio::process::Command::new(binary)
            .arg("--version")
            .stdin(std::process::Stdio::null())
            .kill_on_drop(true)
            .output()
            .await;
        match result {
            Err(err) if err.kind() == std::io::ErrorKind::ExecutableFileBusy && attempts < 5 => {
                attempts += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            other => return other,
        }
    }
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

/// Shared live state observed by the update loop: jobs in flight, plus a
/// flag the updater sets while it installs a build. Both live in one atomic
/// so that "the worker is idle" and "the update has started" are a single
/// step: a job can never start between the idle check and the exec.
#[derive(Default)]
pub struct BusyCounter(AtomicUsize);

/// High bit of [`BusyCounter`]: set while an update is being installed.
const UPDATING: usize = 1 << (usize::BITS - 1);

impl BusyCounter {
    pub fn new() -> Arc<Self> {
        Arc::new(Self(AtomicUsize::new(0)))
    }

    /// Jobs in flight.
    pub fn load(&self) -> usize {
        self.0.load(AtomicOrdering::Acquire) & !UPDATING
    }

    /// Counts a job as started, unless an update is being installed.
    pub fn try_guard(self: &Arc<Self>) -> Option<BusyGuard> {
        let mut state = self.0.load(AtomicOrdering::Acquire);
        loop {
            if state & UPDATING != 0 {
                return None;
            }
            match self.0.compare_exchange_weak(
                state, state + 1, AtomicOrdering::AcqRel, AtomicOrdering::Acquire)
            {
                Ok(_) => return Some(BusyGuard(self.clone())),
                Err(now) => state = now,
            }
        }
    }

    /// Counts a job as started, waiting while an update is being installed.
    /// The install takes a few file renames and then replaces the process,
    /// so the wait is short; if the restart fails the job then runs.
    pub async fn enter(self: &Arc<Self>) -> BusyGuard {
        loop {
            if let Some(guard) = self.try_guard() {
                return guard;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Claims the worker for an update. Succeeds only when no job is in
    /// flight, and holds off new jobs until the claim is dropped. Returns
    /// the number of busy jobs when it refuses.
    pub fn try_begin_update(self: &Arc<Self>) -> Result<UpdateClaim, usize> {
        match self.0.compare_exchange(
            0, UPDATING, AtomicOrdering::AcqRel, AtomicOrdering::Acquire)
        {
            Ok(_) => Ok(UpdateClaim(self.clone())),
            Err(state) => Err(state & !UPDATING),
        }
    }
}

/// Decrements the in-flight counter when dropped (including on task abort).
pub struct BusyGuard(Arc<BusyCounter>);

impl Drop for BusyGuard {
    fn drop(&mut self) {
        self.0.0.fetch_sub(1, AtomicOrdering::AcqRel);
    }
}

/// Holds off new jobs while an update installs. Dropped when the restart
/// failed, so the worker takes jobs again.
pub struct UpdateClaim(Arc<BusyCounter>);

impl Drop for UpdateClaim {
    fn drop(&mut self) {
        self.0.0.fetch_and(!UPDATING, AtomicOrdering::AcqRel);
    }
}

/// Runs `install` only when the worker is idle, with new jobs held off for
/// as long as it runs. `install` swaps in the new build and restarts into
/// it, so it only returns when the restart failed; its error is passed
/// back. Returns the number of busy jobs when the worker is not idle.
pub fn install_when_idle(busy: &Arc<BusyCounter>,
                         install: impl FnOnce() -> String) -> Result<String, usize> {
    let _claim = busy.try_begin_update()?;
    Ok(install())
}

/// Everything the update loop needs. Cloned per worker process.
#[derive(Clone)]
pub struct UpdateConfig {
    pub manifest_url: url::Url,
    pub interval: Duration,
    /// Canonical install path (see [`canonical_exe`]).
    pub exe: PathBuf,
    /// The file this process is running from: usually `exe`, but
    /// `<exe>.new` when a Windows promotion did not finish.
    pub running_exe: PathBuf,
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
    /// The published build reports another version than its label, and it
    /// was already downloaded and rejected once (see [`mislabeled_marker_path`]).
    Mislabeled { version: String },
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

    if is_known_mislabeled(&cfg.exe, &target.sha256) {
        tracing::warn!(
            "release check: the {} build labeled {} reports another version; \
             skipping it until a different build is published",
            target.platform, target.version
        );
        return Ok(CheckOutcome::Mislabeled { version: target.version });
    }

    if let Err(busy_jobs) = idle_gate(busy.load()) {
        tracing::info!(
            "release check: {} {} available but {busy_jobs} job(s) in flight; retrying in {} min",
            target.version, target.platform, DEFERRED_RETRY.min(cfg.interval).as_secs() / 60
        );
        return Ok(CheckOutcome::Deferred { available: target.version, busy_jobs });
    }

    let staged = staging_path(&cfg.exe, &cfg.running_exe);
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

    match smoke_test_staged(&staged, &target.version, SMOKE_TEST_TIMEOUT).await {
        Ok(()) => {}
        Err(SmokeFailure::WrongVersion(reason)) => {
            let marker = mislabeled_marker_path(&cfg.exe);
            if let Err(err) = fs::write(&marker, &target.sha256) {
                tracing::warn!("release check: cannot write {}: {err}", marker.display());
            }
            return Err(format!(
                "release {} is mislabeled, keeping the current binary and skipping this build: {reason}",
                target.version
            ));
        }
        Err(SmokeFailure::CannotRun(reason)) => {
            return Err(format!(
                "downloaded build does not run here, keeping the current binary: {reason}"));
        }
    }
    tracing::info!("release check: {} answers --version", staged.display());

    // A job may have arrived while we were downloading: never swap under
    // it, and hold off new jobs until the restart has happened.
    let install = || {
        tracing::info!("release check: updating {} -> {}", cfg.current_version, target.version);
        #[cfg(unix)]
        {
            swap_and_restart(&cfg.exe, &staged, |exe| restart_self(exe, &cfg.args))
        }
        #[cfg(windows)]
        {
            // A running .exe cannot be renamed or overwritten on Windows:
            // launch the staged copy with the same argv and exit; the new
            // process promotes itself to the canonical path at startup.
            tracing::info!("release check: spawning the staged copy and exiting \
                            (Windows cannot replace a running exe)");
            let err = restart_self(&staged, &cfg.args);
            format!("spawn of staged binary failed: {err}; keeping the current version")
        }
    };
    match install_when_idle(busy, install) {
        Ok(err) => Err(err),
        Err(busy_jobs) => {
            tracing::info!(
                "release check: update {} verified but {busy_jobs} job(s) started in flight; deferring swap",
                target.version
            );
            Ok(CheckOutcome::Deferred { available: target.version, busy_jobs })
        }
    }
}

/// Background loop: check once at startup, then every `interval`, sooner
/// after a deferred update, with exponential backoff on consecutive failures.
pub async fn update_loop(client: reqwest::Client, cfg: UpdateConfig, busy: Arc<BusyCounter>) {
    let mut failures: u32 = 0;
    loop {
        let outcome = check_once(&client, &cfg, &busy).await;
        failures = if outcome.is_ok() { 0 } else { failures.saturating_add(1) };
        let delay = next_delay(&outcome, cfg.interval, failures);
        if let Err(err) = &outcome {
            tracing::error!(
                "release check failed: {err}; keeping version {}; retrying in {} min",
                cfg.current_version,
                delay.as_secs() / 60
            );
        }
        tokio::time::sleep(delay).await;
    }
}

/// How long to wait before the next check. `failures` counts consecutive
/// failed checks, including this one.
pub fn next_delay(outcome: &Result<CheckOutcome, String>, interval: Duration,
                  failures: u32) -> Duration {
    match outcome {
        Ok(CheckOutcome::Deferred { .. }) => DEFERRED_RETRY.min(interval),
        Ok(_) => interval,
        Err(_) => backoff_delay(interval, failures),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::releases::{MANIFEST_SCHEMA, sha256_hex};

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
            let _a = counter.try_guard().unwrap();
            let _b = counter.try_guard().unwrap();
            assert_eq!(counter.load(), 2);
            assert!(idle_gate(counter.load()).is_err());
        }
        assert_eq!(counter.load(), 0);
        assert!(idle_gate(counter.load()).is_ok());
    }

    /// W13: the idle check and the swap were separate steps, so a job could
    /// start between them and be killed by the exec. The install now claims
    /// the idle worker, and no job can start until the claim ends.
    #[test]
    fn no_job_can_start_while_the_update_installs() {
        let busy = BusyCounter::new();
        let mut job_started_during_install = None;
        let outcome = install_when_idle(&busy, || {
            job_started_during_install = Some(busy.try_guard().is_some());
            "exec failed".to_string()
        });
        assert_eq!(outcome, Ok("exec failed".to_string()));
        assert_eq!(job_started_during_install, Some(false));
        assert!(busy.try_guard().is_some(), "jobs run again after a failed restart");
    }

    #[test]
    fn the_install_is_deferred_while_a_job_runs() {
        let busy = BusyCounter::new();
        let _job = busy.try_guard().unwrap();
        let mut installed = false;
        assert_eq!(install_when_idle(&busy, || { installed = true; String::new() }), Err(1));
        assert!(!installed);
    }

    /// W13: a job that arrives during the install waits instead of failing.
    /// If the restart fails the update is abandoned and the job starts.
    #[tokio::test]
    async fn a_job_held_by_the_install_starts_once_the_update_is_abandoned() {
        let busy = BusyCounter::new();
        let claim = busy.try_begin_update().unwrap();
        let job = tokio::spawn({
            let busy = busy.clone();
            async move { busy.enter().await }
        });
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!job.is_finished(), "the job waits while the update installs");
        assert_eq!(busy.load(), 0);
        drop(claim);
        let guard = tokio::time::timeout(Duration::from_secs(2), job).await.unwrap().unwrap();
        assert_eq!(busy.load(), 1);
        drop(guard);
        assert_eq!(busy.load(), 0);
        assert!(busy.try_begin_update().is_ok());
    }

    #[test]
    fn autoupdate_opt_out_flag_and_env() {
        assert!(autoupdate_enabled_with(false, None));
        assert!(!autoupdate_enabled_with(true, None));
        assert!(!autoupdate_enabled_with(true, Some("1")), "the flag wins over the env var");
        for disabled in ["0", "false", "OFF", "no", " 0 "] {
            assert!(!autoupdate_enabled_with(false, Some(disabled)),
                "value {disabled:?} should disable updates");
        }
        for enabled in ["1", "true", "yes", "anything"] {
            assert!(autoupdate_enabled_with(false, Some(enabled)),
                "value {enabled:?} should keep updates on");
        }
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

    /// ST-19: a busy worker waited the full interval (an hour by default)
    /// after deferring an update, so a worker that was busy at each check
    /// took hours to update. A deferred update is retried in minutes.
    #[test]
    fn a_deferred_update_is_retried_soon() {
        let hour = Duration::from_secs(3600);
        let deferred = Ok(CheckOutcome::Deferred { available: "9.9.9".into(), busy_jobs: 1 });
        assert_eq!(next_delay(&deferred, hour, 0), DEFERRED_RETRY);
        assert!(DEFERRED_RETRY >= Duration::from_secs(60) && DEFERRED_RETRY <= Duration::from_secs(300));
        // Never later than a short configured interval.
        let minute = Duration::from_secs(60);
        assert_eq!(next_delay(&deferred, minute, 0), minute);
        // Everything else keeps its old delay.
        assert_eq!(next_delay(&Ok(CheckOutcome::UpToDate), hour, 0), hour);
        assert_eq!(next_delay(&Err("down".into()), hour, 3), hour * 4);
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
        assert!(unconfirmed_marker_path(&exe).exists(), "the new build is unproven");

        // Once the new build has registered, the next swap replaces the
        // rollback copy with it.
        assert!(confirm_installed(&exe));
        assert!(!unconfirmed_marker_path(&exe).exists());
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
        assert!(!unconfirmed_marker_path(&exe).exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// W12: an update installed over a build that never registered must not
    /// rotate that unproven build over `.prev`, the last known-good copy.
    #[test]
    fn swap_keeps_the_known_good_copy_while_the_installed_build_is_unproven() {
        let dir = temp_dir("swap-unproven");
        let exe = dir.join("relay-worker");
        let staged = staged_path(&exe);
        fs::write(&exe, b"good").unwrap();
        fs::write(prev_path(&exe), b"good-old").unwrap();
        fs::write(&staged, b"unproven").unwrap();
        swap_binary(&exe, &staged).unwrap();
        assert_eq!(fs::read(prev_path(&exe)).unwrap(), b"good");

        // "unproven" never registers; the next release arrives.
        fs::write(&staged, b"next").unwrap();
        swap_binary(&exe, &staged).unwrap();
        assert_eq!(fs::read(&exe).unwrap(), b"next");
        assert_eq!(fs::read(prev_path(&exe)).unwrap(), b"good", "the known-good copy is kept");
        assert!(unconfirmed_marker_path(&exe).exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// W12: when exec of the new build failed, the bad build stayed at `exe`
    /// and the next hourly check rotated it over the good `.prev`. A failed
    /// restart now puts the previous binary back, every time.
    #[test]
    fn failed_restart_restores_the_previous_binary() {
        let dir = temp_dir("restart-fails");
        let exe = dir.join("relay-worker");
        let staged = staged_path(&exe);
        fs::write(&exe, b"good").unwrap();
        fs::write(prev_path(&exe), b"good-old").unwrap();
        for check in 0..2 {
            fs::write(&staged, b"bad").unwrap();
            let mut restarted_into = None;
            let err = swap_and_restart(&exe, &staged, |path| {
                restarted_into = Some(fs::read(path).unwrap());
                std::io::Error::new(std::io::ErrorKind::PermissionDenied, "exec format error")
            });
            assert_eq!(restarted_into.as_deref(), Some(&b"bad"[..]), "check {check}");
            assert!(err.contains("restored the previous binary"), "check {check}: {err}");
            assert_eq!(fs::read(&exe).unwrap(), b"good", "check {check}");
            assert!(!staged.exists(), "check {check}");
            assert!(!unconfirmed_marker_path(&exe).exists(), "check {check}");
        }
        let _ = fs::remove_dir_all(&dir);
    }

    /// W12, Windows path: promotion over a build that never registered keeps
    /// the known-good `.prev` and drops the unproven build.
    #[test]
    fn promote_keeps_the_known_good_copy_while_the_installed_build_is_unproven() {
        let dir = temp_dir("promote-unproven");
        let canonical = dir.join("relay-worker.exe");
        let staged = staged_path(&canonical);
        fs::write(&canonical, b"unproven").unwrap();
        fs::write(unconfirmed_marker_path(&canonical), b"").unwrap();
        fs::write(prev_path(&canonical), b"good").unwrap();
        fs::write(&staged, b"next").unwrap();
        assert_eq!(promote_pending_update(&staged), Some(canonical.clone()));
        assert_eq!(fs::read(&canonical).unwrap(), b"next");
        assert_eq!(fs::read(prev_path(&canonical)).unwrap(), b"good");
        assert!(unconfirmed_marker_path(&canonical).exists(), "the promoted build is unproven");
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
        assert!(unconfirmed_marker_path(&canonical).exists());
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
        // The staged name derives from the canonical path, so suffixes do
        // not stack (the Dec 22 2026 `.new.new.new` field bug), and it is
        // never the file this process is running from (W13).
        let canonical = Path::new("C:/relay/relay-worker.exe");
        let new = PathBuf::from("C:/relay/relay-worker.exe.new");
        let new_new = PathBuf::from("C:/relay/relay-worker.exe.new.new");
        assert_eq!(staging_path(canonical, canonical), new);
        assert_eq!(staging_path(canonical, &new), new_new);
        assert_eq!(staging_path(canonical, &new_new), new);
        for running in [&new, &new_new] {
            let staged = staging_path(&canonical_exe(running), running);
            assert_ne!(&staged, running);
            assert_eq!(canonical_exe(&staged), canonical, "the next start promotes it");
        }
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

    /// A staged "build" that is really a shell script, for smoke tests.
    #[cfg(unix)]
    fn stage_script(dir: &Path, body: &str) -> PathBuf {
        let staged = staged_path(&dir.join("relay-worker"));
        fs::write(&staged, format!("#!/bin/sh\n{body}\n")).unwrap();
        staged
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn smoke_test_accepts_a_build_that_reports_the_expected_version() {
        let dir = temp_dir("smoke-ok");
        let staged = stage_script(&dir, "echo 'relay-worker 9.9.9'");
        smoke_test_staged(&staged, "9.9.9", SMOKE_TEST_TIMEOUT).await.unwrap();
        assert!(staged.exists(), "a build that runs stays staged for the swap");
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn smoke_test_rejects_and_deletes_a_build_that_cannot_start() {
        let dir = temp_dir("smoke-crash");
        let staged = stage_script(
            &dir, "echo 'GLIBC_2.39 not found (required by relay-worker)' >&2; exit 1");
        let err = smoke_test_staged(&staged, "9.9.9", SMOKE_TEST_TIMEOUT).await.unwrap_err();
        assert!(matches!(err, SmokeFailure::CannotRun(_)), "{err:?}");
        assert!(err.to_string().contains("GLIBC_2.39"), "the reason names the loader error: {err}");
        assert!(!staged.exists(), "a build that cannot start is deleted");
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn smoke_test_rejects_a_build_reporting_another_version() {
        let dir = temp_dir("smoke-version");
        let staged = stage_script(&dir, "echo 'relay-worker 9.9.8'");
        let err = smoke_test_staged(&staged, "9.9.9", SMOKE_TEST_TIMEOUT).await.unwrap_err();
        assert!(matches!(err, SmokeFailure::WrongVersion(_)), "{err:?}");
        assert!(err.to_string().contains("expected version 9.9.9"), "{err}");
        assert!(!staged.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn smoke_test_gives_up_on_a_build_that_hangs() {
        let dir = temp_dir("smoke-hang");
        let staged = stage_script(&dir, "exec sleep 30");
        let started = std::time::Instant::now();
        let err = smoke_test_staged(&staged, "9.9.9", Duration::from_millis(300)).await.unwrap_err();
        assert!(err.to_string().contains("did not exit"), "{err}");
        assert!(started.elapsed() < Duration::from_secs(5));
        assert!(!staged.exists());
        let _ = fs::remove_dir_all(&dir);
    }

    /// W13, Windows: a worker whose promotion failed keeps running from
    /// `<exe>.new`, the very file the next update was staged at. A running
    /// exe cannot be overwritten there, so every later update failed and the
    /// machine never updated again. The next build must go somewhere else.
    #[cfg(unix)]
    #[tokio::test]
    async fn check_once_never_stages_over_the_running_binary() {
        let dir = temp_dir("check-once-running-new");
        let exe = dir.join("relay-worker");
        let running = staged_path(&exe);
        fs::write(&exe, b"stale-build").unwrap();
        fs::write(&running, b"running-build").unwrap();
        let payload = b"#!/bin/sh\necho 'error while loading shared libraries' >&2\nexit 127\n";
        let cfg = UpdateConfig {
            manifest_url: serve_release("99.0.0", payload.to_vec()).await.0,
            interval: Duration::from_secs(3600),
            exe: exe.clone(),
            running_exe: running.clone(),
            args: Vec::new(),
            current_version: "0.0.1".to_string(),
        };
        let err = check_once(&reqwest::Client::new(), &cfg, &BusyCounter::new())
            .await
            .unwrap_err();
        assert!(err.contains("does not run here"), "the download was staged and tested: {err}");
        assert_eq!(fs::read(&running).unwrap(), b"running-build", "the running binary is untouched");
        assert_eq!(fs::read(&exe).unwrap(), b"stale-build");
        let _ = fs::remove_dir_all(&dir);
    }

    /// Serves a one-target manifest for this platform and the build itself,
    /// and returns the manifest URL.
    async fn serve_release(version: &str, payload: Vec<u8>) -> (url::Url, Arc<AtomicUsize>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let platform = platform_key();
        let path = format!("/releases/relay-worker-{version}-{platform}");
        let manifest = ReleaseManifest {
            schema: MANIFEST_SCHEMA,
            latest: version.to_string(),
            protocol: PROTOCOL,
            targets: vec![ReleaseTarget {
                platform,
                version: version.to_string(),
                sha256: sha256_hex(&payload),
                url: path.clone(),
                notes: String::new(),
                min_protocol: PROTOCOL,
            }],
        };
        let downloads = Arc::new(AtomicUsize::new(0));
        let app = axum::Router::new()
            .route(MANIFEST_PATH, axum::routing::get(move || {
                let manifest = manifest.clone();
                async move { axum::Json(manifest) }
            }))
            .route(&path, axum::routing::get({
                let downloads = downloads.clone();
                move || {
                    downloads.fetch_add(1, AtomicOrdering::SeqCst);
                    let payload = payload.clone();
                    async move { payload }
                }
            }));
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (url::Url::parse(&format!("http://127.0.0.1:{port}{MANIFEST_PATH}")).unwrap(), downloads)
    }

    /// W12: a release the fleet cannot run (here a loader error) used to be
    /// swapped in and exec'd, taking the worker offline. It is now rejected
    /// before the swap and the installed binaries are left as they were.
    #[cfg(unix)]
    #[tokio::test]
    async fn check_once_keeps_the_current_binary_when_the_new_build_cannot_start() {
        let dir = temp_dir("check-once-bad-build");
        let exe = dir.join("relay-worker");
        fs::write(&exe, b"good-build").unwrap();
        fs::write(prev_path(&exe), b"older-good-build").unwrap();
        let payload = b"#!/bin/sh\necho 'error while loading shared libraries' >&2\nexit 127\n";
        let cfg = UpdateConfig {
            manifest_url: serve_release("99.0.0", payload.to_vec()).await.0,
            interval: Duration::from_secs(3600),
            exe: exe.clone(),
            running_exe: exe.clone(),
            args: Vec::new(),
            current_version: "0.0.1".to_string(),
        };
        let err = check_once(&reqwest::Client::new(), &cfg, &BusyCounter::new())
            .await
            .unwrap_err();
        assert!(err.contains("does not run here"), "{err}");
        assert!(!staged_path(&exe).exists(), "the bad build is deleted");
        assert_eq!(fs::read(&exe).unwrap(), b"good-build");
        assert_eq!(fs::read(prev_path(&exe)).unwrap(), b"older-good-build");
        let _ = fs::remove_dir_all(&dir);
    }

    /// ST-19: a release labeled with a higher version than the one built
    /// into it (the file is named 9.9.9, the binary says 0.1.0) fails the
    /// smoke test, but every later check downloaded the same build again,
    /// about 30 MB each time, forever. It is now rejected once and skipped
    /// until a different build is published.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_mislabeled_release_is_downloaded_only_once() {
        let dir = temp_dir("check-once-mislabeled");
        let exe = dir.join("relay-worker");
        fs::write(&exe, b"good-build").unwrap();
        let mislabeled = b"#!/bin/sh\necho 'relay-worker 0.1.0'\n";
        let (manifest_url, downloads) = serve_release("9.9.9", mislabeled.to_vec()).await;
        let mut cfg = UpdateConfig {
            manifest_url,
            interval: Duration::from_secs(3600),
            exe: exe.clone(),
            running_exe: exe.clone(),
            args: Vec::new(),
            current_version: "0.1.0".to_string(),
        };
        let client = reqwest::Client::new();
        let busy = BusyCounter::new();

        let err = check_once(&client, &cfg, &busy).await.unwrap_err();
        assert!(err.contains("expected version 9.9.9"), "{err}");
        for check in 0..2 {
            let outcome = check_once(&client, &cfg, &busy).await;
            assert!(matches!(&outcome, Ok(CheckOutcome::Mislabeled { version }) if version == "9.9.9"),
                    "check {check}: {outcome:?}");
        }
        assert_eq!(downloads.load(AtomicOrdering::SeqCst), 1, "the bad build is fetched once");
        assert_eq!(fs::read(&exe).unwrap(), b"good-build");

        // A different build under the same label is tried again.
        let other = b"#!/bin/sh\nexit 127\n";
        let (manifest_url, downloads) = serve_release("9.9.9", other.to_vec()).await;
        cfg.manifest_url = manifest_url;
        let err = check_once(&client, &cfg, &busy).await.unwrap_err();
        assert!(err.contains("does not run here"), "{err}");
        assert_eq!(downloads.load(AtomicOrdering::SeqCst), 1);
        let _ = fs::remove_dir_all(&dir);
    }
}
