//! The Workers table, run under node with a fake `document`.
//!
//! `row` and `renderWorkerTable` are lifted out of static/relay.js as they
//! ship. `row` wraps every value in a cell of its own, so no value passed to
//! it may itself be a cell: the Last request value once was a `<td>`, which
//! put a cell inside a cell (invalid HTML, doubled padding and border, and a
//! table inside a cell for screen readers). The test is skipped (with a note)
//! on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const RELAY_JS: &str = include_str!("../static/relay.js");

/// A top-level function from relay.js, up to its closing brace at column zero.
fn function_source(name: &str) -> &'static str {
    let start = format!("function {name}(");
    let at = RELAY_JS.find(&start).unwrap_or_else(|| panic!("relay.js has {start}"));
    let rest = &RELAY_JS[at..];
    let end = rest.find("\n}\n").unwrap_or_else(|| panic!("{name} has a closing brace"));
    &rest[..end + 3]
}

const PRELUDE: &str = r#"
function element(tagName) {
  return {
    tagName, children: [], textContent: '', title: '', className: '', hidden: false,
    classList: { add() {} },
    addEventListener() {},
    append(...items) { this.children.push(...items); },
    replaceChildren(...items) { this.children = items; },
    insertCell() { const cell = element('TD'); this.children.push(cell); return cell; },
    get lastElementChild() { return this.children[this.children.length - 1]; },
  };
}
globalThis.document = {
  createElement: (tag) => element(tag.toUpperCase()),
  createTextNode: (text) => ({ tagName: '#text', textContent: text, children: [] }),
};
let mySession = null;
const elements = {};
const byId = (id) => (elements[id] ??= element('TBODY'));
const time = { format: () => '10:00' };
const clientChip = () => element('SPAN');
const workerFindCell = () => element('SPAN');
const workerCacheCell = () => element('SPAN');
const speedCell = () => element('SPAN');
"#;

const CASES: &str = r#"
const worker = {
  id: 'w1', name: 'gpu-box', owner: 'doug', models: ['qwen'], busy: 0, slots: 1,
  last_request: 1766577600, cooldown_remaining_secs: 300,
};
renderWorkerTable([worker], { cooldown_minutes: 10 });
let nested = 0;
let lastRequest = null;
for (const tr of byId('worker-rows').children) {
  tr.children.forEach((td, index) => {
    nested += td.children.filter(child => child.tagName === 'TD').length;
    if (index === 4) lastRequest = td.children[0];
  });
}
console.log(`nested=${nested} last=${lastRequest.textContent}[${lastRequest.title}]`);
"#;

#[test]
fn worker_table_has_no_cell_inside_a_cell() {
    let script = format!("{PRELUDE}\n{}\n{}\n{CASES}",
        function_source("row"), function_source("renderWorkerTable"));
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the worker table test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(),
        "nested=0 last=5 min ago[Cache expires in 5 min]");
}
