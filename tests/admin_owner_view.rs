//! The console chrome for each role, run under node with fake elements.
//!
//! `applyRole` is lifted out of static/relay.js as it ships. An admin who is
//! also a listed owner (RELAY_ADMIN_OWNERS) gets the admin payload, which has
//! no my_stats, so the My stats link must not show: it would point at a
//! hidden section. The line under the title must also not promise "your own
//! stats" to an admin. A scoped owner still sees both the link and the
//! section. The test is skipped (with a note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const RELAY_JS: &str = include_str!("../static/relay.js");

/// `applyRole` from relay.js, up to its closing brace at column zero.
fn apply_role_source() -> &'static str {
    let at = RELAY_JS.find("function applyRole(").expect("relay.js has applyRole");
    let rest = &RELAY_JS[at..];
    let end = rest.find("\n}\n").expect("applyRole has a closing brace");
    &rest[..end + 3]
}

const PRELUDE: &str = r#"
let mySession = null;
let elements = {};
function element(id) {
  return { id, hidden: true, textContent: '', replaceChildren() {} };
}
const byId = (id) => (elements[id] ??= element(id));
"#;

const CASES: &str = r#"
for (const [role, owner] of [['admin', 'boss'], ['admin', null], ['user', 'doug']]) {
  elements = {};
  applyRole(role, owner);
  console.log(`${role}/${owner} nav_mystats=${!byId('nav-mystats').hidden}`
    + ` mystats=${!byId('mystats').hidden} identity=${byId('identity-line').textContent}`);
}
"#;

#[test]
fn my_stats_link_shows_only_with_its_section() {
    let script = format!("{PRELUDE}\n{}\n{CASES}", apply_role_source());
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the admin owner view test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        // An admin owner gets the admin view: no My stats link or section,
        // and the line under the title says it is the admin view.
        "admin/boss nav_mystats=false mystats=false \
         identity=Signed in as boss (admin): every owner's capacity and request activity",
        // The shared dashboard password: no owner name at all.
        "admin/null nav_mystats=false mystats=false \
         identity=Owner-prioritized capacity and request activity",
        // A scoped owner sees their own stats, link and section both.
        "user/doug nav_mystats=true mystats=true \
         identity=Signed in as doug: your own stats and capacity",
    ]);
}
