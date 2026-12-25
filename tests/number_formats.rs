//! The dashboard's duration, rate, timing and token helpers, run under node.
//! Each helper is lifted out of static/relay.js as it ships, so the page's
//! real code is what is checked.
//!
//! A value just under a unit boundary must roll over to the next unit rather
//! than print the boundary itself: 3599.6 s is "1h 0m", never "60m", and a
//! rate of 999.96 tok/s is "1k", never "1000.0". The test is skipped (with a
//! note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const RELAY_JS: &str = include_str!("../static/relay.js");

/// The source of one helper, from `start` up to and including `end`.
fn helper_source(start: &str, end: &str) -> &'static str {
    let at = RELAY_JS.find(start).unwrap_or_else(|| panic!("relay.js has {start}"));
    let rest = &RELAY_JS[at..];
    let close = rest.find(end).unwrap_or_else(|| panic!("{start} ends with {end:?}"));
    &rest[..close + end.len()]
}

/// Runs `cases` under node after the four helpers and returns its stdout, or
/// None when node is not installed.
fn run_node(cases: &str) -> Option<String> {
    let script = [
        helper_source("const fmtDuration =", "\n};\n"),
        helper_source("function fmtRate(", "\n}\n"),
        helper_source("function fmtMs(", "\n}\n"),
        helper_source("function fmtTokens(", "\n}\n"),
        cases,
    ].join("\n");
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the number format test");
        return None;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

#[test]
fn durations_carry_into_the_next_unit() {
    let Some(out) = run_node(r#"
console.log([59.6, 3599.6, 7170, 86399, 59, 90, 3600, 5400, 90000, 172799, 0]
  .map(fmtDuration).join('|'));
"#) else { return };
    assert_eq!(out, "1m|1h 0m|2h 0m|1d|59s|2m|1h 0m|1h 30m|1d 1h|2d|—");
}

#[test]
fn rates_and_timings_roll_over_at_one_thousand() {
    let Some(out) = run_node(r#"
console.log([
  [999.96, 999.94, 1000, 1500, 1999.96].map(fmtRate).join(','),
  [999.96, 999.94, 1000, 1500, 1999.96].map(fmtMs).join(','),
  [999, 1000, 1500, 999949, 999950, 2500000].map(fmtTokens).join(','),
].join('|'));
"#) else { return };
    assert_eq!(out,
        "1k,999.9,1k,1.5k,2k\
         |1 s,999.9 ms,1 s,1.5 s,2 s\
         |999,1.0k,1.5k,999.9k,1.0M,2.5M");
}
