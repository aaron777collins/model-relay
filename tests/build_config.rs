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
