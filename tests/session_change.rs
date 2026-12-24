//! Signing out must leave nothing of one account for the next one in the
//! same tab. Run under node with fake elements and a fake hub.
//!
//! The key form, its "Get started" snippets, the logout button and
//! `loggedOut` are lifted out of static/relay.js as it ships, so the page's
//! real code is what is checked. An admin creates a key, which shows its
//! secret in the new-key panel and in three snippets, then signs out. The
//! next person to sign in must not see that secret, the "API key created."
//! note, the playground's bearer key and answer, or the admin's
//! communication log rows. The test is skipped (with a note) on a machine
//! without node.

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

/// The key section, from its "Get started" helpers to the key form's
/// submit handler, which is the code that puts the secret on the page.
fn key_section() -> &'static str {
    let start = RELAY_JS.find("const KEY_FALLBACK_MODEL").expect("relay.js has the key section");
    let end = RELAY_JS.find("async function removeKey(").expect("relay.js has removeKey");
    &RELAY_JS[start..end]
}

fn page_source() -> String {
    [
        lift("function loggedOut(", "\n}\n"),
        lift("function showLanding(", "\n}\n"),
        lift("function clearSessionViews(", "\n}\n"),
        lift("function setCommsOpen(", "\n}\n"),
        key_section(),
        lift("byId('logout').addEventListener('click'", "\n});\n"),
    ].join("\n")
}

const PRELUDE: &str = r#"
let sessionEpoch = 0;
let generation;
let mySession = { role: 'admin', owner: 'boss' };
let commsOpened = false;
let elements = {};
let handlers = {};
function element(id) {
  return {
    id, hidden: false, textContent: '', value: '', children: [], dataset: {},
    classList: { toggle() {} },
    setAttribute() {},
    replaceChildren(...nodes) { this.children = nodes; },
    addEventListener(type, fn) { handlers[`${id}:${type}`] = fn; },
  };
}
const byId = (id) => (elements[id] ??= element(id));
const document = { querySelectorAll: () => [], addEventListener() {} };
globalThis.location = { origin: 'https://relay.example' };
function setText(id, value) { byId(id).textContent = value; }
async function refresh() {}
async function loadComms() {}
async function api(path) {
  if (path === '/api/keys') return { ok: true, json: async () => ({ secret: 'relay-OLD-SECRET' }) };
  return { ok: true, json: async () => ({}) };
}
globalThis.fetch = async () => ({ ok: true, json: async () => ({ data: [{ id: 'm1' }] }) });

// The page as served: the new-key panel, its snippets and the answer hidden.
for (const id of ['key-secret', 'key-getstarted', 'completion', 'comms-content', 'comms-refresh']) {
  byId(id).hidden = true;
}
"#;

const CASES: &str = r#"
(async () => {
  // The admin creates a key and uses the playground and the comms log.
  await handlers['key-form:submit']({ preventDefault() {} });
  byId('bearer').value = 'relay-OLD-SECRET';
  byId('completion').hidden = false;
  byId('completion').textContent = 'the admin prompt answer';
  setCommsOpen(true);
  byId('comms-rows').replaceChildren('row from the admin log');
  console.log(`before secret=${!byId('key-secret').hidden} snippets=${!byId('key-getstarted').hidden}`
    + ` generic_has_secret=${byId('key-snippet-generic').textContent.includes('relay-OLD-SECRET')}`);

  // Sign out. Nothing on sign-in unhides these, so this is what the next
  // account sees.
  await handlers['logout:click']();
  const leaked = ['key-secret-value', 'key-snippet-pi', 'key-snippet-hermes',
    'key-snippet-generic', 'key-feedback', 'completion']
    .filter((id) => byId(id).textContent !== '');
  console.log(`after secret=${!byId('key-secret').hidden} snippets=${!byId('key-getstarted').hidden}`
    + ` completion=${!byId('completion').hidden} leaked=${leaked.join(',') || 'none'}`
    + ` bearer=${byId('bearer').value || 'empty'} comms_rows=${byId('comms-rows').children.length}`
    + ` comms_open=${!byId('comms-content').hidden} comms_loaded=${commsOpened}`);
})().catch((error) => { console.error(error); process.exit(1); });
"#;

#[test]
fn sign_out_clears_what_the_last_account_saw() {
    let script = format!("{PRELUDE}\n{}\n{CASES}", page_source());
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the session change test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        // The key was created and its secret is on the page.
        "before secret=true snippets=true generic_has_secret=true",
        // After sign out none of it is left, and the comms log will load
        // fresh for whoever opens it next.
        "after secret=false snippets=false completion=false leaked=none \
         bearer=empty comms_rows=0 comms_open=false comms_loaded=false",
    ]);
}
