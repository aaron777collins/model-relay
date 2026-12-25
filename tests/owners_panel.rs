//! The admin Owners panel, run under node with fake elements and a fake hub.
//!
//! Owners sign in with their email, so the panel must send one when it adds
//! an owner, and "Add email" must give an owner made without one a way to
//! sign in (UI-15). The form handler, `resetPassword` and `renderOwners` are
//! lifted out of static/relay.js as it ships, so the page's real code is
//! what is checked. The test is skipped (with a note) on a machine without
//! node.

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
let elements = {};
let handlers = {};
let calls = [];
let prompts = [];
function element(id) {
  return {
    id, hidden: false, textContent: '', value: '', className: '', children: [], style: {},
    append(...nodes) { this.children.push(...nodes); },
    replaceChildren(...nodes) { this.children = nodes; },
    addEventListener(type, fn) { handlers[`${id || 'el'}:${type}`] = fn; },
  };
}
const byId = id => (elements[id] ??= element(id));
const setText = (id, text) => { byId(id).textContent = text; };
const document = { createElement: () => element('') };
const row = values => ({ cells: values });
const emptyRow = (text, columns) => ({ cells: [text], columns });
const time = { format: () => 'then' };
let refreshed = 0;
const refresh = async () => { refreshed += 1; };
async function api(url, options) {
  calls.push({ url, body: JSON.parse(options.body) });
  return { ok: true };
}
const prompt = () => prompts.shift();
"#;

const CASES: &str = r#"
(async () => {
  byId('owner-name').value = 'alice';
  byId('owner-email').value = ' alice@example.com ';
  byId('owner-password').value = 'alice-password-1';
  await handlers['owner-form:submit']({ preventDefault() {} });
  console.log(`create ${calls[0].url} ${JSON.stringify(calls[0].body)}`);
  console.log(`cleared ${['owner-name', 'owner-email', 'owner-password'].every(id => byId(id).value === '')}`);
  console.log(`feedback ${byId('owner-feedback').textContent}`);

  renderOwners([{ name: 'alice', email: 'alice@example.com', created_at: 1 },
                { name: 'dana', created_at: 1 }]);
  const [alice, dana] = byId('owner-rows').children;
  console.log(`alice ${alice.cells[1].textContent} | ${alice.cells[3].children[0].textContent}`);
  console.log(`dana ${dana.cells[1].textContent} | ${dana.cells[3].children[0].textContent}`);

  calls = [];
  prompts = ['dana@example.com', 'dana-password-2'];
  await resetPassword('dana', undefined);
  console.log(`add_email ${calls[0].url} ${JSON.stringify(calls[0].body)} refreshed=${refreshed}`);

  calls = [];
  prompts = ['alice-password-2'];
  await resetPassword('alice', 'alice@example.com');
  console.log(`reset ${JSON.stringify(calls[0].body)}`);

  calls = [];
  prompts = [null];
  await resetPassword('dana', undefined);
  console.log(`cancelled calls=${calls.length}`);
})();
"#;

#[test]
fn owners_panel_gives_every_owner_a_sign_in_email() {
    let script = [
        PRELUDE,
        lift("function renderOwners(", "\n}\n"),
        lift("async function resetPassword(", "\n}\n"),
        lift("byId('owner-form').addEventListener('submit'", "\n});\n"),
        CASES,
    ].join("\n");
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the owners panel test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        r#"create /api/owners {"name":"alice","email":"alice@example.com","password":"alice-password-1"}"#,
        "cleared true",
        "feedback Owner added. They sign in as alice@example.com.",
        "alice alice@example.com | Reset password",
        "dana None, so they cannot sign in | Add email",
        r#"add_email /api/owners/dana/password {"password":"dana-password-2","email":"dana@example.com"} refreshed=2"#,
        r#"reset {"password":"alice-password-2"}"#,
        "cancelled calls=0",
    ]);
}
