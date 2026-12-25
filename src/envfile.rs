//! Reads a `.env` file so `cp .env.example .env` then `relayd` works.
//!
//! The format is the one systemd's `EnvironmentFile=` reads, so one file
//! serves both: `NAME=value` lines, blank lines and `#` or `;` comment lines
//! skipped, an optional `export ` prefix, and a value in matching single or
//! double quotes taken without them. A variable already in the environment
//! always wins over the file.

use std::path::Path;

/// What reading the file found.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct EnvFile {
    /// `(name, value)` in file order.
    pub entries: Vec<(String, String)>,
    /// 1-based numbers of lines that are not `NAME=value` and were skipped.
    pub skipped_lines: Vec<usize>,
}

/// Parses the text of an env file.
pub fn parse(text: &str) -> EnvFile {
    let mut found = EnvFile::default();
    for (index, raw) in text.lines().enumerate() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        let line = line.strip_prefix("export ").map(str::trim_start).unwrap_or(line);
        let Some((name, value)) = line.split_once('=') else {
            found.skipped_lines.push(index + 1);
            continue;
        };
        let name = name.trim();
        if !is_valid_name(name) {
            found.skipped_lines.push(index + 1);
            continue;
        }
        found.entries.push((name.to_string(), unquote(value.trim()).to_string()));
    }
    found
}

/// The entries to set: those whose name `is_set` says is not already set.
/// A name repeated in the file takes its last value, as systemd does.
pub fn missing_from_env(
    file: &EnvFile,
    is_set: impl Fn(&str) -> bool,
) -> Vec<(String, String)> {
    let mut chosen: Vec<(String, String)> = Vec::new();
    for (name, value) in &file.entries {
        if is_set(name) {
            continue;
        }
        match chosen.iter_mut().find(|(seen, _)| seen == name) {
            Some(entry) => entry.1 = value.clone(),
            None => chosen.push((name.clone(), value.clone())),
        }
    }
    chosen
}

/// Reads `path` and sets every variable it names that is not already set.
/// Returns `Ok(None)` when there is no such file.
///
/// Call this before any other thread starts: setting the environment while
/// another thread reads it is undefined behaviour on some platforms.
pub fn load(path: &Path) -> std::io::Result<Option<Loaded>> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(err) => return Err(err),
    };
    let file = parse(&text);
    let to_set = missing_from_env(&file, |name| std::env::var_os(name).is_some());
    for (name, value) in &to_set {
        // SAFETY: the caller runs this before starting other threads.
        unsafe { std::env::set_var(name, value) };
    }
    Ok(Some(Loaded { set: to_set.len(), skipped_lines: file.skipped_lines }))
}

/// What `load` did, for a log line once logging is up.
#[derive(Debug, PartialEq, Eq)]
pub struct Loaded {
    pub set: usize,
    pub skipped_lines: Vec<usize>,
}

fn is_valid_name(name: &str) -> bool {
    let mut chars = name.chars();
    matches!(chars.next(), Some(c) if c == '_' || c.is_ascii_alphabetic())
        && chars.all(|c| c == '_' || c.is_ascii_alphanumeric())
}

fn unquote(value: &str) -> &str {
    for quote in ['"', '\''] {
        if value.len() >= 2 && value.starts_with(quote) && value.ends_with(quote) {
            return &value[1..value.len() - 1];
        }
    }
    value
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pairs(file: &EnvFile) -> Vec<(&str, &str)> {
        file.entries.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect()
    }

    #[test]
    fn reads_names_and_values_and_skips_comments_and_blanks() {
        let file = parse("# comment\n\n; also a comment\nRELAY_BIND=127.0.0.1:8395\n  RUST_LOG = info,relay=debug  \n");
        assert_eq!(pairs(&file), [("RELAY_BIND", "127.0.0.1:8395"), ("RUST_LOG", "info,relay=debug")]);
        assert!(file.skipped_lines.is_empty());
    }

    #[test]
    fn strips_matching_quotes_and_keeps_inner_text() {
        let file = parse("A=\"two words\"\nB='single # not a comment'\nC=\"unclosed\nD=\nE=a=b\n");
        assert_eq!(
            pairs(&file),
            [("A", "two words"), ("B", "single # not a comment"), ("C", "\"unclosed"), ("D", ""), ("E", "a=b")]
        );
    }

    #[test]
    fn accepts_export_prefix() {
        let file = parse("export RELAY_API_TOKEN=abc\n");
        assert_eq!(pairs(&file), [("RELAY_API_TOKEN", "abc")]);
    }

    #[test]
    fn reports_lines_that_are_not_assignments() {
        let file = parse("GOOD=1\nnot an assignment\n9BAD=1\nBAD NAME=1\nCRLF=yes\r\n");
        assert_eq!(pairs(&file), [("GOOD", "1"), ("CRLF", "yes")]);
        assert_eq!(file.skipped_lines, [2, 3, 4]);
    }

    #[test]
    fn the_environment_wins_over_the_file() {
        let file = parse("RELAY_BIND=127.0.0.1:1\nRELAY_API_TOKEN=from-file\n");
        let to_set = missing_from_env(&file, |name| name == "RELAY_BIND");
        assert_eq!(to_set, [("RELAY_API_TOKEN".to_string(), "from-file".to_string())]);
    }

    #[test]
    fn a_repeated_name_takes_its_last_value() {
        let file = parse("A=first\nB=1\nA=second\n");
        assert_eq!(
            missing_from_env(&file, |_| false),
            [("A".to_string(), "second".to_string()), ("B".to_string(), "1".to_string())]
        );
    }

    #[test]
    fn a_missing_file_is_not_an_error() {
        let path = std::env::temp_dir().join(format!("model-relay-no-such-env-{}", std::process::id()));
        assert_eq!(load(&path).unwrap(), None);
    }

    #[test]
    fn the_example_file_parses_cleanly() {
        let text = std::fs::read_to_string(concat!(env!("CARGO_MANIFEST_DIR"), "/.env.example")).unwrap();
        let file = parse(&text);
        assert!(file.skipped_lines.is_empty(), "unparsed lines in .env.example: {:?}", file.skipped_lines);
        assert!(file.entries.iter().any(|(name, _)| name == "RELAY_DASHBOARD_PASSWORD"));
        for (name, value) in &file.entries {
            assert!(!value.starts_with("/opt/"), "{name} in .env.example must not need /opt on a dev machine");
        }
    }
}
