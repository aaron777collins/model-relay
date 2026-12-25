//! The dashboard's sign-in form, run under node with a fake page and fetch.
//!
//! The submit handler, `api`, `refresh` and `loggedOut` are lifted out of
//! static/relay.js as it ships, so the page's real code is what is checked.
//! A new account has no session until its email is verified, so after a
//! sign-up the form must stay on the "check your inbox" panel instead of
//! polling /api/status, getting a 401 and jumping back to the landing page.
//! The test is skipped (with a note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const RELAY_JS: &str = include_str!("../static/relay.js");

/// The source from `start` up to and including the first `close` line
/// (a closing brace at column zero) after it.
fn lift(start: &str, close: &str) -> &'static str {
    let at = RELAY_JS.find(start).unwrap_or_else(|| panic!("relay.js has {start}"));
    let rest = &RELAY_JS[at..];
    let end = rest.find(close).unwrap_or_else(|| panic!("{start} has a closing {close:?}"));
    &rest[..end + close.len()]
}

fn page_source() -> String {
    [
        lift("function errorMessage(", "\n}\n"),
        lift("async function api(", "\n}\n"),
        lift("function loggedOut(", "\n}\n"),
        lift("function refresh(", "\n}\n"),
        lift("async function loadStatus(", "\n}\n"),
        lift("byId('login').addEventListener('submit'", "\n});\n"),
        lift("document.addEventListener('click', async event => {", "\n});\n"),
    ].join("\n")
}

/// Fake elements, a fake fetch that records each path, and the page state
/// relay.js keeps at the top level. Each case prints one line.
const PRELUDE: &str = r#"
let sessionEpoch = 0;
let generation;
let refreshing = null;
let mySession = null;
let loginMode = 'owner';
let elements;
let calls;
let routes;
let submitHandler;
let clickHandler;
function element(id, props = {}) {
  return {
    id, hidden: false, textContent: '', value: '', disabled: false, innerHTML: '',
    classList: { add() {}, remove() {} },
    addEventListener(type, fn) { if (id === 'login' && type === 'submit') submitHandler = fn; },
    // The page builds the signup-done panel with innerHTML; register the
    // message node it contains along with it.
    after(node) {
      elements[node.id] = node;
      elements['signup-done-msg'] = element('signup-done-msg');
    },
    ...props,
  };
}
const byId = (id) => elements[id];
const document = {
  createElement: () => element(''),
  addEventListener(type, fn) { if (type === 'click') clickHandler = fn; },
};
function setText(id, value) { byId(id).textContent = value; }
function applyRole(role, owner) { mySession = { role, owner }; }
function render() {}
// Covered by tests/session_change.rs.
function clearSessionViews() {}
function showLanding() {}
let bodies = {};
// The sign-in button's state each time the page calls fetch.
let disabledDuring = [];
globalThis.fetch = async (path, options) => {
  calls.push(path);
  disabledDuring.push(elements['login-submit']?.disabled);
  bodies[path] = options?.body;
  const [status, body] = routes[path] || [404, {}];
  return { ok: status < 400, status, json: async () => body };
};
function reset(mode) {
  loginMode = mode;
  mySession = null;
  calls = [];
  elements = { login: elements?.login };
  disabledDuring = [];
  for (const id of ['login', 'login-error', 'login-email', 'password', 'signup-confirm',
    'landing', 'console', 'signin', 'connection', 'signin-resend-verify',
    'login-submit']) elements[id] ??= element(id);
  elements['signin-resend-verify'].hidden = true;
  elements.login.hidden = false;
  elements.landing.hidden = true;
  elements.console.hidden = true;
  elements['login-email'].value = 'new@example.com';
  elements.password.value = 'correct horse';
  elements['signup-confirm'].value = 'correct horse';
}
const flush = () => new Promise((resolve) => setTimeout(resolve, 0));
reset('owner');
async function click(button) {
  await clickHandler({ target: { closest: () => button } });
  await flush();
}
async function submit() {
  const button = { disabled: false };
  await submitHandler({ preventDefault() {}, submitter: button });
  await flush();
  return button;
}
// A submit event with no submitter: form.requestSubmit() with no argument
// sets it to null, and Safari before 15.4 has no such property at all.
async function submitWithoutSubmitter(event) {
  await submitHandler({ preventDefault() {}, ...event });
  await flush();
}
"#;

const CASES: &str = r#"
(async () => {
  // Sign-up: the account exists but has no session until it is verified.
  reset('signup');
  routes = {
    '/api/signup': [200, { message: 'Check new@example.com for a link.' }],
    '/api/me': [200, { authenticated: false }],
    '/api/status': [401, { error: { message: 'Sign in first.' } }],
  };
  let button = await submit();
  const done = byId('signup-done');
  console.log(`signup calls=${calls.join(',')} signin_hidden=${byId('signin').hidden}`
    + ` landing_hidden=${byId('landing').hidden} done_shown=${done && !done.hidden}`
    + ` msg=${byId('signup-done-msg')?.textContent ?? ''} password=${JSON.stringify(byId('password').value)}`
    + ` button_disabled=${button.disabled}`);

  // Sign-in still resolves the role and loads the console.
  reset('owner');
  routes = {
    '/api/login-owner': [200, {}],
    '/api/me': [200, { authenticated: true, role: 'admin' }],
    '/api/status': [200, {}],
  };
  button = await submit();
  console.log(`signin calls=${calls.join(',')} console_hidden=${byId('console').hidden}`
    + ` password=${JSON.stringify(byId('password').value)} button_disabled=${button.disabled}`);

  // Sign-in before the email is verified: say so, and offer a fresh link.
  reset('owner');
  routes = {
    '/api/login-owner': [403, { error: { message: 'Please verify your email first.',
      code: 'email_not_verified' } }],
    '/api/resend-verification': [200, { message: 'Verification email sent.' }],
  };
  await submit();
  const resend = byId('signin-resend-verify');
  console.log(`unverified error=${byId('login-error').textContent} resend_shown=${!resend.hidden}`
    + ` console_hidden=${byId('console').hidden}`);
  calls = [];
  await click(resend);
  console.log(`resend calls=${calls.join(',')} body=${bodies['/api/resend-verification']}`
    + ` msg=${byId('login-error').textContent}`
    + ` button_disabled=${resend.disabled}`);

  // A wrong password does not offer the resend link.
  routes = { '/api/login-owner': [401, { error: { message: 'The email or password is not correct.' } }] };
  await submit();
  console.log(`wrong error=${byId('login-error').textContent} resend_shown=${!resend.hidden}`);

  // No submitter: the form's own button is disabled while the request runs.
  for (const [name, event] of [['null', { submitter: null }], ['missing', {}]]) {
    reset('owner');
    routes = { '/api/login-owner': [401, { error: { message: 'The email or password is not correct.' } }] };
    await submitWithoutSubmitter(event);
    console.log(`no_submitter=${name} calls=${calls.join(',')} disabled_during=${disabledDuring.join(',')}`
      + ` button_disabled=${byId('login-submit').disabled} error=${byId('login-error').textContent}`);
  }
})();
"#;

#[test]
fn signup_stays_on_the_check_your_email_panel() {
    let script = format!("{PRELUDE}\n{}\n{CASES}", page_source());
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the sign-up flow test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        // Only the sign-up call is made; the sign-in view keeps showing the
        // verify-your-email message, and the button is usable again.
        "signup calls=/api/signup signin_hidden=false landing_hidden=true done_shown=true \
         msg=Check new@example.com for a link. password=\"\" button_disabled=false",
        // Sign-in is unchanged: log in, resolve the role, load the console.
        "signin calls=/api/login-owner,/api/me,/api/status console_hidden=false \
         password=\"\" button_disabled=false",
        // Unverified: the reason shows and a resend link appears on the form.
        "unverified error=Please verify your email first. resend_shown=true console_hidden=true",
        "resend calls=/api/resend-verification body={\"email\":\"new@example.com\"} \
         msg=Verification email sent. button_disabled=false",
        "wrong error=The email or password is not correct. resend_shown=false",
        // No submitter on the event: the sign-in still runs, with the form's
        // own button disabled while it does.
        "no_submitter=null calls=/api/login-owner disabled_during=true \
         button_disabled=false error=The email or password is not correct.",
        "no_submitter=missing calls=/api/login-owner disabled_during=true \
         button_disabled=false error=The email or password is not correct.",
    ]);
}
