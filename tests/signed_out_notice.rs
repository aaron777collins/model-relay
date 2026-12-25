//! When the session ends while the console is open (a password reset, or a
//! sign-out elsewhere), the next /api/status poll answers 401. The page must
//! say "You were signed out" on the sign-in card, not silently drop the
//! person on the landing page (UI-15). A 401 while already signed out must
//! leave the page alone. `loadStatus`, `loggedOut` and `showSignin` are
//! lifted out of static/relay.js as it ships and run under node with fake
//! elements. The test is skipped (with a note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const RELAY_JS: &str = include_str!("../static/relay.js");

/// The source from `start` up to and including the first `close` after it.
fn lift(start: &str, close: &str) -> &'static str {
    let at = RELAY_JS.find(start).unwrap_or_else(|| panic!("relay.js has {start}"));
    let rest = &RELAY_JS[at..];
    let end = rest.find(close).unwrap_or_else(|| panic!("{start} has a closing {close:?}"));
    &rest[..end + close.len()]
}

const PRELUDE: &str = r#"
let sessionEpoch = 0;
let generation;
let mySession = { role: 'admin', owner: 'alice' };
let elements;
const byId = id => (elements[id] ??= { hidden: false, textContent: '', classList: { add() {}, remove() {} } });
const setText = (id, text) => { byId(id).textContent = text; };
function clearSessionViews() {}
function render() {}
function applyRole() {}
function showLanding() { byId('landing').hidden = false; byId('console').hidden = true; byId('signin').hidden = true; }
async function api() { const error = new Error('Sign in to view the dashboard.'); error.status = 401; throw error; }
function views() {
  return ['landing', 'console', 'signin'].filter(id => !byId(id).hidden).join(',');
}
function start(view) {
  elements = {};
  for (const id of ['landing', 'console', 'signin']) byId(id).hidden = id !== view;
}
"#;

const CASES: &str = r#"
(async () => {
  start('console');
  await loadStatus();
  console.log(`console shows=${views()} note=${byId('login-error').textContent} session=${mySession}`);

  start('signin');
  setText('login-error', '');
  await loadStatus();
  console.log(`signin shows=${views()} note=${byId('login-error').textContent}`);

  start('landing');
  await loadStatus();
  console.log(`landing shows=${views()} note=${byId('login-error').textContent}`);
})();
"#;

#[test]
fn a_session_ended_under_the_console_says_so() {
    let script = [
        PRELUDE,
        lift("function showSignin(", "\n}\n"),
        lift("function loggedOut(", "\n}\n"),
        lift("async function loadStatus(", "\n}\n"),
        CASES,
    ].join("\n");
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the signed-out notice test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        "console shows=signin note=You were signed out. Sign in again to continue. session=null",
        "signin shows=signin note=",
        "landing shows=landing note=",
    ]);
}
