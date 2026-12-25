//! The public landing page and the sign-in card, run under node with a fake
//! page, a fake clock and a fake hub.
//!
//! The page's start-up code, the poller, `refresh`, `loggedOut` and the
//! Log in buttons are lifted out of static/relay.js as it ships, so the
//! page's real code is what is checked. A signed-out visitor has no session,
//! so /api/status answers 401. The page must not poll it, and a 401 must not
//! pull the sign-in card out from under someone typing their password.
//! The test is skipped (with a note) on a machine without node.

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

fn page_source() -> String {
    let polling_on = RELAY_JS.find("\nfunction startPolling(").expect("relay.js has startPolling");
    [
        lift("function errorMessage(", "\n}\n"),
        lift("async function api(", "\n}\n"),
        lift("function showSignin(", "\n}\n"),
        lift("function loggedOut(", "\n}\n"),
        lift("function showLanding(", "\n}\n"),
        lift("for (const id of ['landing-login'", "\n}\n"),
        lift("function refresh(", "\n}\n"),
        lift("async function loadStatus(", "\n}\n"),
        lift("byId('login').addEventListener('submit'", "\n});\n"),
        lift("byId('logout').addEventListener('click'", "\n});\n"),
        // The poller and the start-up code run last, as on the real page.
        &RELAY_JS[polling_on..],
    ].join("\n")
}

/// Fake clock, fake elements, and a fake hub whose answers depend on whether
/// the visitor holds a session and take `latency` ms of fake time.
const PRELUDE: &str = r#"
let now = 0;
let timers = [];
let nextTimer = 1;
globalThis.setTimeout = (fn, ms) => {
  const id = nextTimer++;
  timers.push({ id, at: now + ms, fn });
  return id;
};
globalThis.clearTimeout = (id) => { timers = timers.filter((t) => t.id !== id); };
Date.now = () => now;
const flush = async () => { for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r)); };
async function advance(ms) {
  const end = now + ms;
  for (;;) {
    await flush();
    timers.sort((a, b) => a.at - b.at);
    const next = timers[0];
    if (!next || next.at > end) break;
    timers.shift();
    now = next.at;
    next.fn();
  }
  now = end;
  await flush();
}

let sessionEpoch = 0;
let generation;
let refreshing = null;
let mySession = null;
let loginMode = 'owner';
let elements = {};
let handlers = {};
function element(id) {
  return {
    id, hidden: false, textContent: '', value: '', disabled: false,
    classList: { add() {}, remove() {}, toggle() {} },
    focus() {},
    addEventListener(type, fn) { handlers[`${id}:${type}`] = fn; },
  };
}
const byId = (id) => (elements[id] ??= element(id));
const visibilityListeners = [];
const document = {
  hidden: false,
  addEventListener(type, fn) { if (type === 'visibilitychange') visibilityListeners.push(fn); },
};
function setText(id, value) { byId(id).textContent = value; }
function applyRole(role, owner) { mySession = { role, owner }; }
function render() {}
// Covered by tests/session_change.rs.
function clearSessionViews() {}

let session = false;
let latency = 0;
let slowPaths = {};
let calls = [];
let inFlight = 0;
const answer = (status, body) => ({ ok: status < 400, status, json: async () => body });
function route(path) {
  if (path === '/api/me') return answer(200, session ? { authenticated: true, role: 'admin' } : { authenticated: false });
  if (path === '/api/status') return session ? answer(200, {}) : answer(401, { error: { message: 'Sign in first.' } });
  if (path === '/api/login-owner') { session = true; return answer(200, {}); }
  if (path === '/api/logout') { session = false; return answer(200, {}); }
  return answer(404, {});
}
globalThis.fetch = (path) => {
  calls.push(`${now}:${path}`);
  // The hub decides when the request arrives and answers `latency` ms later.
  const response = route(path);
  const delay = slowPaths[path] ?? latency;
  inFlight += 1;
  const land = (resolve) => { inFlight -= 1; resolve(response); };
  return new Promise((resolve) => (delay ? setTimeout(() => land(resolve), delay) : land(resolve)));
};

// The page as served: the landing page up, the sign-in card and console hidden.
byId('landing').hidden = false;
byId('signin').hidden = true;
byId('console').hidden = true;
byId('login').hidden = false;
const view = () => ['landing', 'signin', 'console'].filter((id) => !byId(id).hidden).join('+');
async function signIn() {
  byId('login-email').value = 'owner@example.com';
  byId('password').value = 'correct horse';
  const button = { disabled: false };
  return handlers['login:submit']({ preventDefault() {}, submitter: button });
}
"#;

/// Runs after the page source, so the start-up code has already begun.
const CASES: &str = r#"
(async () => {
  // A signed-out visitor sits on the landing page for 30 seconds on a hub
  // that takes 1.5 s to answer.
  latency = 1500;
  await advance(30000);
  const statusCalls = calls.filter((c) => c.endsWith('/api/status')).length;
  console.log(`landing status_calls=${statusCalls} view=${view()}`);

  // They click Log in the moment a request is in flight (if one ever is),
  // then wait for it to land.
  for (let waited = 0; waited < 10000 && !inFlight; waited += 100) await advance(100);
  handlers['landing-login:click']();
  await advance(5000);
  console.log(`clicked view=${view()}`);
})();
"#;

/// A visitor who comes back with a live session cookie.
const SIGNED_IN: &str = r#"
(async () => {
  await advance(10000);
  const statusCalls = calls.filter((c) => c.endsWith('/api/status')).length;
  console.log(`returning view=${view()} role=${mySession?.role} status_calls=${statusCalls}`);
})();
"#;

/// Sign out from the console while a slow poll is in flight, then straight
/// back in before it lands.
const RELOGIN: &str = r#"
(async () => {
  slowPaths['/api/status'] = 3000;
  await advance(4000);
  for (let waited = 0; waited < 10000 && !inFlight; waited += 100) await advance(100);
  await handlers['logout:click']();
  handlers['landing-login:click']();
  const done = signIn();
  await advance(10000);
  await done;
  console.log(`relogin view=${view()} error=${JSON.stringify(byId('login-error').textContent)}`);
})();
"#;

/// Runs the page with `setup` before its start-up code and `cases` after.
fn run(setup: &str, cases: &str) -> Vec<String> {
    let script = format!("{PRELUDE}\n{setup}\n{}\n{cases}", page_source());
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the landing page test");
        return Vec::new();
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    String::from_utf8_lossy(&output.stdout).lines().map(str::to_owned).collect()
}

#[test]
fn landing_page_does_not_poll_or_close_the_sign_in_card() {
    let lines = run("", CASES);
    if lines.is_empty() { return; }
    assert_eq!(lines, [
        // Signed out: the page never asks for /api/status, so no 401s.
        "landing status_calls=0 view=landing",
        // The sign-in card stays up after Log in, whatever was in flight.
        "clicked view=signin",
    ]);
}

#[test]
fn returning_visitor_goes_straight_to_the_console() {
    let lines = run("session = true;", SIGNED_IN);
    if lines.is_empty() { return; }
    // Loaded at once, then polled every 3 seconds while the console is up.
    assert_eq!(lines, ["returning view=console role=admin status_calls=4"]);
}

#[test]
fn signing_back_in_waits_out_a_poll_in_flight() {
    let lines = run("session = true;", RELOGIN);
    if lines.is_empty() { return; }
    // The old poll is dropped, and the sign-in loads the console itself.
    assert_eq!(lines, ["relogin view=console error=\"\""]);
}
