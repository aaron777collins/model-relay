//! Tests never change process-wide environment variables.
//!
//! cargo runs the tests of one binary on parallel threads in one process.
//! A test that sets a variable changes what every other test reads while it
//! is set, and leaves it set for the rest of the run if its assertion fails
//! before the cleanup line. Setting the environment while another thread
//! reads it (reqwest reads proxy variables on every new client) is also
//! undefined behaviour on glibc. Tests pass their settings to the store or
//! core they build instead.

use std::fs;
use std::path::{Path, PathBuf};

/// The only file allowed to change the environment: the `.env` loader,
/// which relayd calls before it starts any other thread.
const ALLOWED: [&str; 1] = ["src/envfile.rs"];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in fs::read_dir(dir).unwrap_or_else(|err| panic!("cannot read {}: {err}", dir.display())) {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn no_test_or_library_code_sets_environment_variables() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let mut files = Vec::new();
    rust_files(&root.join("src"), &mut files);
    rust_files(&root.join("tests"), &mut files);
    // Built from parts so this file does not match itself.
    let needles = [["env::", "set_var("].concat(), ["env::", "remove_var("].concat()];
    let mut found = Vec::new();
    for path in files {
        let relative = path.strip_prefix(&root).unwrap().to_string_lossy().replace('\\', "/");
        if ALLOWED.contains(&relative.as_str()) {
            continue;
        }
        let text = fs::read_to_string(&path).unwrap();
        for (number, line) in text.lines().enumerate() {
            if needles.iter().any(|needle| line.contains(needle.as_str())) {
                found.push(format!("{relative}:{}: {}", number + 1, line.trim()));
            }
        }
    }
    assert!(found.is_empty(),
        "these lines change the process environment; pass the setting to the store or core instead:\n{}",
        found.join("\n"));
}
