//! The Worker cell of the Recent requests table, run under node with a fake
//! `document`. `activityWorkerCell` is lifted out of static/relay.js as it
//! ships, so the page's real code is what is checked.
//!
//! The hub stores the worker's id on each activity entry and, since UI-04,
//! its name too. The cell must show a name an admin can recognise: the
//! entry's own name, else the name of a connected worker with that id, else
//! a short id with the full id on hover (a worker that has since gone).
//! The test is skipped (with a note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const RELAY_JS: &str = include_str!("../static/relay.js");

fn worker_cell_source() -> &'static str {
    let start = "function activityWorkerCell(";
    let at = RELAY_JS.find(start).unwrap_or_else(|| panic!("relay.js has {start}"));
    let rest = &RELAY_JS[at..];
    let end = rest.find("\n}\n").expect("activityWorkerCell has a closing brace");
    &rest[..end + 3]
}

const CASES: &str = r#"
globalThis.document = {
  createElement: () => ({ textContent: '', title: '' }),
};
const workers = [{ id: 'u1', name: 'gpu-box' }];
const show = (cell) => typeof cell === 'string' ? cell : `${cell.textContent}[${cell.title}]`;
console.log([
  // The entry names its worker (a hub with UI-04).
  show(activityWorkerCell({ worker: 'u1', worker_name: 'gpu-box' }, [])),
  // An older hub sends only the id: look it up among connected workers.
  show(activityWorkerCell({ worker: 'u1' }, workers)),
  // A worker that has since disconnected: short id, full id on hover.
  show(activityWorkerCell({ worker: '01c44fe1-77d3-4c3f-805b-bac854653530' }, workers)),
  // No worker was ever assigned (the request failed before a lease).
  show(activityWorkerCell({ worker: '' }, workers)),
].join('|'));
"#;

#[test]
fn worker_cell_shows_the_worker_name_not_its_id() {
    let script = format!("{}\n{CASES}", worker_cell_source());
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the activity table test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim(),
        "gpu-box[u1]|gpu-box[u1]\
         |01c44fe1[01c44fe1-77d3-4c3f-805b-bac854653530 (no longer connected)]|—");
}
