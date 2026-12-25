//! The repo must build with a plain `cargo build` on every platform it
//! supports, including native x86_64 Linux, where the hub is rebuilt.

use std::fs;
use std::path::{Path, PathBuf};

fn repo() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

/// Cargo applies a `[target.<triple>]` section to host builds on that triple
/// too, not only to `--target` cross builds. A cross-compile linker set in the
/// repo's own config therefore breaks native builds on that platform.
#[test]
fn repo_cargo_config_sets_no_target_toolchain() {
    let path = repo().join(".cargo/config.toml");
    let Ok(text) = fs::read_to_string(&path) else {
        return; // no repo config at all is fine
    };
    let offending: Vec<&str> = text
        .lines()
        .map(str::trim)
        .filter(|line| {
            line.starts_with("[target.")
                || line.starts_with("[[target.")
                || line.starts_with("target.")
        })
        .collect();
    assert!(
        offending.is_empty(),
        ".cargo/config.toml sets target toolchain options that also apply to native builds: \
         {offending:?}. Put cross-build settings in a build script instead."
    );
}

fn symlinks_under(dir: &Path, found: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else { return };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(meta) = fs::symlink_metadata(&path) else { continue };
        if meta.file_type().is_symlink() {
            found.push(path);
        } else if meta.is_dir() {
            symlinks_under(&path, found);
        }
    }
}

/// A symlink to an absolute path on one person's machine dangles for
/// everyone else who clones the repo.
#[test]
fn build_helper_symlinks_resolve_in_a_fresh_clone() {
    let mut links = Vec::new();
    for dir in [".cargo", "deploy"] {
        symlinks_under(&repo().join(dir), &mut links);
    }
    for link in links {
        let target = fs::read_link(&link).unwrap();
        assert!(
            target.is_relative(),
            "{} points at the absolute path {}, which only exists on one machine",
            link.display(),
            target.display()
        );
        assert!(
            fs::metadata(&link).is_ok(),
            "{} -> {} does not resolve",
            link.display(),
            target.display()
        );
    }
}

/// Parses "1.89" or "1.89.0" into (major, minor, patch).
fn parse_version(text: &str) -> (u64, u64, u64) {
    let mut parts = text.split('.').map(|part| {
        part.parse::<u64>()
            .unwrap_or_else(|_| panic!("bad rust-version {text:?}"))
    });
    let mut next = || parts.next().unwrap_or(0);
    (next(), next(), next())
}

/// The highest `rust-version` any locked dependency declares, with its name.
fn highest_dependency_msrv() -> (String, (u64, u64, u64)) {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let output = std::process::Command::new(cargo)
        .args(["metadata", "--format-version", "1", "--locked", "--offline"])
        .current_dir(repo())
        .output()
        .expect("run cargo metadata");
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: serde_json::Value =
        serde_json::from_slice(&output.stdout).expect("cargo metadata prints JSON");
    metadata["packages"]
        .as_array()
        .expect("packages list")
        .iter()
        .filter(|package| package["name"] != env!("CARGO_PKG_NAME"))
        .filter_map(|package| {
            let version = package["rust_version"].as_str()?;
            let name = format!("{} {}", package["name"].as_str()?, package["version"].as_str()?);
            Some((name, parse_version(version)))
        })
        .max_by_key(|(_, version)| *version)
        .expect("some dependency declares a rust-version")
}

/// `rust-version` in Cargo.toml must be at least what the locked
/// dependencies need. Otherwise an older compiler that Cargo accepts fails
/// deep inside a dependency instead of with Cargo's clear MSRV message.
#[test]
fn declared_rust_version_covers_every_locked_dependency() {
    let declared = parse_version(env!("CARGO_PKG_RUST_VERSION"));
    let (name, needed) = highest_dependency_msrv();
    assert!(
        declared >= needed,
        "Cargo.toml says rust-version = {:?}, but {name} needs Rust {}.{}.{}. \
         Raise rust-version and the 'Rust X+' lines in the docs.",
        env!("CARGO_PKG_RUST_VERSION"),
        needed.0,
        needed.1,
        needed.2
    );
}

/// The build instructions must name the same minimum Rust as Cargo.toml.
#[test]
fn docs_name_the_declared_rust_version() {
    let wanted = format!("Rust {}+", env!("CARGO_PKG_RUST_VERSION"));
    for doc in [
        "README.md",
        "docs/HOW-TO-SETUP-A-SERVER.md",
        "docs/HOW-TO-ADD-A-WORKER.md",
    ] {
        let text = fs::read_to_string(repo().join(doc)).expect("read doc");
        let named: Vec<&str> = text
            .match_indices("Rust 1.")
            .map(|(at, _)| {
                let rest = &text[at..];
                let version_end = "Rust ".len()
                    + rest["Rust ".len()..]
                        .find(|c: char| !(c.is_ascii_digit() || c == '.'))
                        .unwrap_or(rest.len() - "Rust ".len());
                let with_plus = rest[version_end..].starts_with('+');
                &rest[..version_end + usize::from(with_plus)]
            })
            .collect();
        assert!(!named.is_empty(), "{doc} does not say which Rust it needs");
        assert!(
            named.iter().all(|found| *found == wanted),
            "{doc} names {named:?}, but Cargo.toml says {wanted}"
        );
    }
}

/// Variables Cargo sets for this test process that describe this package.
/// Build scripts such as ring's watch some of them (`CARGO_PKG_NAME`,
/// `CARGO_MANIFEST_DIR`), so passing them on to a nested cargo makes it
/// rebuild those crates, and the next `cargo test` rebuild them back.
fn is_test_run_variable(name: &str) -> bool {
    name == "OUT_DIR"
        || name == "CARGO_PRIMARY_PACKAGE"
        || name == "CARGO_TARGET_TMPDIR"
        || ["CARGO_PKG_", "CARGO_MANIFEST_", "CARGO_CRATE_", "CARGO_BIN_"]
            .iter()
            .any(|prefix| name.starts_with(prefix))
}

/// Runs `cargo build --all-targets` and returns the rendered text of every
/// compiler warning in this package whose lint is `lint`. After `cargo test`
/// has built everything this is a no-op build: Cargo replays the stored
/// warnings of fresh units, so it costs well under a second.
fn build_warnings_for_lint(lint: &str) -> Vec<String> {
    let cargo = std::env::var("CARGO").unwrap_or_else(|_| "cargo".into());
    let mut command = std::process::Command::new(cargo);
    for (name, _) in std::env::vars_os() {
        if name.to_str().is_some_and(is_test_run_variable) {
            command.env_remove(name);
        }
    }
    let output = command
        .args(["build", "--all-targets", "--locked", "--message-format", "json"])
        .current_dir(repo())
        .output()
        .expect("run cargo build");
    assert!(
        output.status.success(),
        "cargo build failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .filter(|message| message["reason"] == "compiler-message")
        .filter(|message| {
            message["package_id"]
                .as_str()
                .is_some_and(|id| id.contains(env!("CARGO_PKG_NAME")))
        })
        .filter(|message| message["message"]["code"]["code"] == lint)
        .filter_map(|message| message["message"]["rendered"].as_str().map(str::to_owned))
        .collect()
}

/// A deprecated dependency API is a warning today and a build break on the
/// next major release. CI builds with `-D warnings`, so one also fails CI.
#[test]
fn the_build_uses_no_deprecated_apis() {
    let warnings = build_warnings_for_lint("deprecated");
    assert!(
        warnings.is_empty(),
        "the build uses deprecated APIs:\n{}",
        warnings.join("\n")
    );
}

/// Nothing else checks a push: CI must build, test and lint on both the
/// platforms the hub and workers run on, and syntax-check the dashboard.
#[test]
fn ci_builds_tests_and_lints_on_linux_and_mac() {
    let path = repo().join(".github/workflows/ci.yml");
    let text = fs::read_to_string(&path)
        .unwrap_or_else(|_| panic!("{} is missing, so nothing checks a push", path.display()));
    for wanted in [
        "ubuntu-latest",
        "macos-latest",
        "cargo build --all-targets",
        "cargo test --no-fail-fast",
        "cargo clippy --all-targets",
        "node --check static/relay.js",
        // The scheduling tests only flake under heavy parallelism (T3), so a
        // separate job runs the library tests that way, several times.
        "--test-threads=64",
    ] {
        assert!(text.contains(wanted), "{} never runs `{wanted}`", path.display());
    }
    // A plain build must work on a stock runner, with no cross toolchain.
    for cross in ["zigcc", "setup-zig", "deploy/cross"] {
        assert!(
            !text.contains(cross),
            "{} uses `{cross}`, but a native build needs no cross toolchain",
            path.display()
        );
    }
}
