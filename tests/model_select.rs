//! The Playground model select, run under node with a fake `document`.
//! `updateModels` is lifted out of static/relay.js as it ships.
//!
//! The dashboard polls /api/status every 3 s and every poll calls
//! `updateModels`. It used to rebuild the options each time even when the
//! list was the same, which closed an open dropdown every 3 s (UI-11). It
//! now rebuilds only when the model names change. The test is skipped (with
//! a note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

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
        eprintln!("node is not installed; skipping the model select test");
        return None;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    Some(String::from_utf8_lossy(&output.stdout).trim().to_string())
}

/// A select that behaves like the browser's: replacing the options resets
/// the value to the first one, and each Option is a new object.
const PRELUDE: &str = r#"
globalThis.Option = class { constructor(text, value) { this.text = text; this.value = value; } };
const select = {
  dataset: {}, options: [], value: '', rebuilds: 0,
  replaceChildren(...kids) { this.options = kids; this.value = kids[0]?.value ?? ''; this.rebuilds++; },
  append(...kids) { this.options.push(...kids); if (this.options.length === kids.length) this.value = kids[0].value; },
};
const send = { disabled: false };
globalThis.byId = id => ({ model: select, send }[id]);
globalThis.generation = null;
const status = (...lists) => ({ workers: lists.map(models => ({ models })) });
"#;

const CASES: &str = r#"
globalThis.lastStatus = status(['b-model', 'a-model'], ['b-model']);
updateModels();
select.value = 'b-model';
const first = select.options[0];
updateModels();
updateModels();
console.log(`same list: rebuilds=${select.rebuilds} same_node=${select.options[0] === first} value=${select.value} send_disabled=${send.disabled}`);

globalThis.lastStatus = status(['b-model', 'c-model']);
updateModels();
console.log(`new list: rebuilds=${select.rebuilds} names=${select.options.map(o => o.value).join(',')} value=${select.value}`);

globalThis.lastStatus = status();
updateModels();
updateModels();
console.log(`none online: rebuilds=${select.rebuilds} names=${select.options.map(o => o.text).join(',')} send_disabled=${send.disabled}`);

globalThis.lastStatus = status(['a-model']);
updateModels();
console.log(`back online: rebuilds=${select.rebuilds} value=${select.value} send_disabled=${send.disabled}`);
"#;

#[test]
fn model_select_rebuilds_only_when_the_names_change() {
    let script = format!("{PRELUDE}\n{}\n{CASES}", lift("function updateModels("));
    let Some(out) = run_node(&script) else { return };
    let lines: Vec<&str> = out.lines().collect();
    assert_eq!(lines, [
        "same list: rebuilds=1 same_node=true value=b-model send_disabled=false",
        "new list: rebuilds=2 names=b-model,c-model value=b-model",
        "none online: rebuilds=3 names=No models online send_disabled=true",
        "back online: rebuilds=4 value=a-model send_disabled=false",
    ]);
}
