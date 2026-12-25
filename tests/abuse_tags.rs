//! The abuse tags above the admin Contribution table, run under node with a
//! fake `document`. `renderAdminContribution` is lifted out of
//! static/relay.js as it ships, and it is fed the hub's real
//! `AbuseMonitor::summary_json` output, so the two sides cannot drift.
//!
//! The page used to read flat `duplicates` and `self_service` keys that the
//! hub never sent. The counts live under `summary` as `duplicate_count`,
//! `self_service_count` and `open_flags`, so the counters never showed and
//! only the flag text did (UI-10). The test is skipped (with a note) on a
//! machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

use relay::abuse::AbuseMonitor;

const RELAY_JS: &str = include_str!("../static/relay.js");

/// The source text from `start` to the end of its block, which closes with
/// `\n}\n` at the start of a line.
fn lift(start: &str) -> &'static str {
    let at = RELAY_JS.find(start).unwrap_or_else(|| panic!("relay.js has {start}"));
    let rest = &RELAY_JS[at..];
    let end = rest.find("\n}\n").unwrap_or_else(|| panic!("{start} has a closing brace"));
    &rest[..end + 3]
}

fn run_node(script: &str) -> Option<String> {
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the abuse tags test");
        return None;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

const PRELUDE: &str = r#"
const elements = {};
const element = id => ({
  id, hidden: true, children: [],
  replaceChildren(...kids) { this.children = kids; },
  append(...kids) { this.children.push(...kids); },
});
globalThis.byId = id => (elements[id] ??= element(id));
globalThis.document = { createElement: () => element(null) };
globalThis.emptyRow = text => text;
"#;

const CASES: &str = r#"
renderAdminContribution({ owners: [], abuse: ABUSE });
const abuseRow = byId('abuse-row');
console.log(`hidden=${abuseRow.hidden}`);
for (const t of abuseRow.children) console.log(`${t.className} | ${t.textContent}`);
"#;

/// The tags the page draws for this abuse payload, one line each.
fn tags_for(abuse: &serde_json::Value) -> Option<Vec<String>> {
    let script = format!("{PRELUDE}\n{}\n{}\nconst ABUSE = {abuse};\n{CASES}",
        lift("function tag("), lift("function renderAdminContribution("));
    run_node(&script).map(|out| out.lines().map(str::to_string).collect())
}

#[test]
fn abuse_counters_show_from_the_hub_summary() {
    let m = AbuseMonitor::new();
    m.note_duplicate("ex-1", 1.0);
    m.note_duplicate("ex-2", 2.0);
    for _ in 0..3 {
        m.note_self_service("alice", 1.0, 3.0);
    }
    let abuse = m.summary_json();
    // The keys the page reads, pinned on the hub side.
    assert_eq!(abuse["summary"]["duplicate_count"], 2);
    assert_eq!(abuse["summary"]["self_service_count"], 3);
    assert_eq!(abuse["summary"]["open_flags"], 2);

    let Some(lines) = tags_for(&abuse) else { return };
    let detail = "tag muted | duplicate exchange id rejected (replayed completion record)";
    assert_eq!(lines, [
        "hidden=false",
        "tag warning | Duplicates: 2",
        "tag warning | Open flags: 2",
        "tag muted | Self-service: 3",
        detail,
        detail,
    ]);
}

#[test]
fn a_quiet_monitor_shows_no_abuse_row() {
    let Some(lines) = tags_for(&AbuseMonitor::new().summary_json()) else { return };
    assert_eq!(lines, ["hidden=true"]);
}
