//! Whole-number cells in the Contribution tables, run under node with a fake
//! `document`. The formatters are lifted out of static/relay.js as it ships,
//! so the page's real code is what is checked.
//!
//! The hub can send -0.0 (an empty f64 sum in Rust is -0.0), and a tiny
//! negative like -0.3 rounds to -0 in JS. `(-0).toLocaleString()` is "-0",
//! so an owner with nothing reserved used to show "Reserved: -0" (UI-09).
//! The test is skipped (with a note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const RELAY_JS: &str = include_str!("../static/relay.js");

/// The source text from `start` to the end of its block, which closes with
/// `close` at the start of a line.
fn lift(start: &str, close: &str) -> &'static str {
    let at = RELAY_JS.find(start).unwrap_or_else(|| panic!("relay.js has {start}"));
    let rest = &RELAY_JS[at..];
    let end = rest.find(close).unwrap_or_else(|| panic!("{start} closes with {close:?}"));
    &rest[..end + close.len()]
}

fn run_node(script: &str) -> Option<String> {
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the contribution numbers test");
        return None;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

fn formatters() -> String {
    [
        lift("function roundedCount(", "\n}\n"),
        lift("const fmtAmount = ", "\n};\n"),
        lift("function renderLedger(", "\n}\n"),
        lift("function renderMyStats(", "\n}\n"),
    ]
    .join("\n")
}

const CASES: &str = r#"
const cells = {};
globalThis.byId = id => (cells[id] ||= {
  textContent: '',
  replaceChildren(...rows) { this.rows = rows; },
});
globalThis.setText = (id, text) => { byId(id).textContent = text; };
globalThis.row = values => values.join(',');
globalThis.emptyRow = text => text;
globalThis.time = { format: () => 'then' };

const negZero = JSON.parse('-0.0');
const amounts = [negZero, -0, -0.4, 0, 234.6, undefined, 'nope'].map(fmtAmount);

renderLedger({
  bar_tps: 0,
  owners: [{ owner: 'alice', credits: negZero, jobs: -0.2, completion_tokens: negZero }],
  surplus: { drawn: negZero, generated: -0.1 },
  trial: { pool: negZero, grant: negZero },
});
renderMyStats({ credits: negZero, jobs_served: -0.3, surplus_drawn_today: negZero });

console.log([
  amounts.join('/'),
  byId('ledger-total').textContent,
  byId('ledger-surplus').textContent,
  byId('ledger-trial').textContent,
  byId('ledger-rows').rows.join(';'),
  byId('ms-credits').textContent,
  byId('ms-jobs').textContent,
  byId('ms-drawn-today').textContent,
].join('|'));
"#;

#[test]
fn whole_numbers_never_show_minus_zero() {
    let script = format!("{}\n{CASES}", formatters());
    let Some(out) = run_node(&script) else { return };
    let mut parts = out.split('|');
    assert_eq!(parts.next(), Some("0/0/0/0/235/—/—"), "fmtAmount: {out}");
    let rest: Vec<&str> = parts.collect();
    assert_eq!(rest, [
        "0",
        "0 / 0",
        "0 credits (grant: 0)",
        "alice,0,—,0,0,—,—,—",
        "0",
        "0",
        "0",
    ], "dashboard cells: {out}");
}
