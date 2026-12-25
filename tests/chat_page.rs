//! The dashboard chat page's script, run under node.
//!
//! `readAnswer` is lifted out of static/chat.html as it ships and fed fake
//! stream readers. The other tests run the page's whole script against a
//! small fake DOM and a stubbed `fetch`, so the page's real code is what is
//! checked. Each test is skipped (with a note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const CHAT_HTML: &str = include_str!("../static/chat.html");

/// The `readAnswer` function from chat.html, from its first line to the
/// closing brace at the same indent.
fn read_answer_source() -> &'static str {
    let start = CHAT_HTML.find("    async function readAnswer(")
        .expect("chat.html defines readAnswer");
    let rest = &CHAT_HTML[start..];
    let end = rest.find("\n    }\n").expect("readAnswer has a closing brace");
    &rest[..end + "\n    }".len()]
}

/// Each case feeds readAnswer a list of reads and prints one line:
/// `<name> events=<n> ok` or `<name> events=<n> threw <name>: <message>`.
const HARNESS: &str = r#"
const enc = new TextEncoder();
function reader(steps) {
  let i = 0;
  return {
    cancelled: false,
    async read() {
      const step = steps[i++];
      if (step === undefined) return { done: true };
      if (step instanceof Error) throw step;
      return { done: false, value: enc.encode(step) };
    },
    async cancel() { this.cancelled = true; },
  };
}
function abortError() {
  const error = new Error('The user aborted a request.');
  error.name = 'AbortError';
  return error;
}
const delta = 'data: {"choices":[{"delta":{"content":"hi"}}]}\n\n';
const cases = {
  complete: [delta, 'data: [DONE]\n\n'],
  error_event: [delta,
    'data: {"error":{"message":"The machine owner recalled this machine.","type":"relay_error","code":"preempted"}}\n\n'],
  dropped: [delta, new TypeError('network error')],
  stopped: [delta, abortError()],
};
(async () => {
  for (const [name, steps] of Object.entries(cases)) {
    let events = 0;
    try {
      await readAnswer(reader(steps), () => { events += 1; });
      console.log(`${name} events=${events} ok`);
    } catch (error) {
      console.log(`${name} events=${events} threw ${error.name}: ${error.message}`);
    }
  }
})();
"#;

/// Runs a script under node and returns its stdout, or None (with a note)
/// when node is not installed.
fn run_node(script: &str) -> Option<String> {
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the chat page test");
        return None;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

#[test]
fn chat_page_reports_an_answer_that_fails_partway() {
    let script = format!("{}\n{HARNESS}", read_answer_source());
    let Some(stdout) = run_node(&script) else { return };
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        "complete events=1 ok",
        "error_event events=1 threw Error: The machine owner recalled this machine.",
        "dropped events=1 threw Error: The connection dropped before the answer finished.",
        "stopped events=1 threw AbortError: The user aborted a request.",
    ]);
}

/// The page's whole inline script, as it ships.
fn page_script() -> &'static str {
    let start = CHAT_HTML.find("<script>").expect("chat.html has a script") + "<script>".len();
    let end = CHAT_HTML[start..].find("</script>").expect("the script is closed");
    &CHAT_HTML[start..start + end]
}

/// Just enough DOM for chat.html: elements made on first lookup by id,
/// `<option>`s, and a `fetch` that the test sets with `setFetch`. Every
/// request is recorded in `requests` as `{ path, body }`.
const FAKE_DOM: &str = r#"
class El {
  constructor(tag) {
    Object.assign(this, { tagName: tag, children: [], parent: null, textContent: '',
      className: '', hidden: false, disabled: false, value: '', title: '',
      style: {}, scrollTop: 0, scrollHeight: 0 });
  }
  append(...kids) { for (const kid of kids) { kid.parent = this; this.children.push(kid); } }
  replaceChildren(...kids) { this.children = []; this.append(...kids); }
  remove() {
    if (!this.parent) return;
    this.parent.children = this.parent.children.filter(child => child !== this);
    this.parent = null;
  }
  addEventListener() {}
  get options() { return this.children.filter(child => child instanceof Option); }
}
class Option extends El {
  constructor(text, value) { super('option'); this.textContent = text; this.value = value; }
}
const elements = {};
const docListeners = {};
globalThis.document = {
  body: new El('body'),
  hidden: false,
  getElementById: id => (elements[id] ??= new El(id)),
  createElement: tag => new El(tag),
  addEventListener: (type, fn) => (docListeners[type] ??= []).push(fn),
};
globalThis.location = { search: SEARCH };
globalThis.window = {};
// Intervals are recorded, not run: a test calls `tick()` to fire them.
const intervals = [];
globalThis.setInterval = (fn, ms) => intervals.push({ fn, ms });
const tick = () => intervals.forEach(interval => interval.fn());
const settle = () => new Promise(resolve => setTimeout(resolve, 20));
const requests = [];
let handler = () => new Response('{}');
const setFetch = fn => { handler = fn; };
globalThis.fetch = async (path, options = {}) => {
  requests.push({ path, body: options.body ? JSON.parse(options.body) : null });
  return handler(path, options);
};
const json = value => new Response(JSON.stringify(value), {
  headers: { 'Content-Type': 'application/json' } });
const sse = events => new Response(
  events.map(event => `data: ${JSON.stringify(event)}\n\n`).join('') + 'data: [DONE]\n\n',
  { headers: { 'Content-Type': 'text/event-stream' } });
"#;

/// The fake DOM, the page script and a test body, as one node script.
fn page_harness(search: &str, body: &str) -> String {
    format!("const SEARCH = {search:?};\n{FAKE_DOM}\n{}\n(async () => {{\n{body}\n}})();\n",
        page_script())
}

#[test]
fn pinned_chat_lists_only_the_models_its_machine_serves() {
    let script = page_harness("?worker=w1&name=Box", r#"
setFetch(path => {
  if (path === '/v1/models') return json({ data: [{ id: 'model-a' }, { id: 'model-b' }] });
  if (path === '/api/status') return json({ workers: [{ id: 'w1', models: ['model-a'] }] });
  return json({});
});
await loadModels();
console.log(byId('model').options.map(option => option.value).join(','));
"#);
    let Some(stdout) = run_node(&script) else { return };
    assert_eq!(stdout.trim(), "model-a");
}

#[test]
fn chat_keeps_no_empty_assistant_turn_in_its_history() {
    let script = page_harness("", r#"
const say = async (text, answer) => {
  setFetch(path => path === '/v1/chat/completions' ? answer() : json({ data: [], workers: [] }));
  byId('prompt').value = text;
  await send();
};
const log = () => byId('log').children.map(child => `${child.className}: ${child.textContent}`);

// A reasoning-only answer has no content to keep.
await say('first', () => sse([{ choices: [{ delta: { reasoning_content: 'thinking' } }] }]));
console.log('after empty:', JSON.stringify(history));
await say('second', () => sse([{ choices: [{ delta: { content: 'hello' } }] }]));
const sent = requests.filter(r => r.path === '/v1/chat/completions').at(-1).body.messages;
console.log('second sent:', JSON.stringify(sent));
console.log('after reply:', JSON.stringify(history));

// An error event mid-stream shows as an error and drops the user turn.
await say('third', () => sse([{ error: { message: 'boom' } }]));
console.log('after error:', JSON.stringify(history));
console.log('last bubble:', log().at(-1));
"#);
    let Some(stdout) = run_node(&script) else { return };
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        "after empty: []",
        r#"second sent: [{"role":"user","content":"second"}]"#,
        r#"after reply: [{"role":"user","content":"second"},{"role":"assistant","content":"hello"}]"#,
        r#"after error: [{"role":"user","content":"second"},{"role":"assistant","content":"hello"}]"#,
        "last bubble: msg error: boom",
    ]);
}

#[test]
fn pinned_chat_polls_status_gently_and_not_while_hidden() {
    let script = page_harness("?worker=w1&name=Box", r#"
setFetch(path => {
  if (path === '/v1/models') return json({ data: [{ id: 'model-a' }] });
  if (path === '/api/status') return json({ workers: [{ id: 'w1', models: ['model-a'], cache: {} }] });
  return json({});
});
await settle();
const polls = () => requests.filter(r => r.path === '/api/status').length;
const before = polls();
console.log('interval ms:', intervals.map(interval => interval.ms).join(','));
document.hidden = true;
for (let i = 0; i < 5; i++) tick();
await settle();
console.log('hidden polls:', polls() - before);
document.hidden = false;
(docListeners.visibilitychange || []).forEach(fn => fn());
await settle();
console.log('shown polls:', polls() - before);
tick();
await settle();
console.log('visible tick polls:', polls() - before);
"#);
    let Some(stdout) = run_node(&script) else { return };
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        // One status build every 10 seconds is plenty for a cache strip.
        "interval ms: 10000",
        // A hidden window does not poll, and catches up when shown.
        "hidden polls: 0",
        "shown polls: 1",
        "visible tick polls: 2",
    ]);
}

#[test]
fn unpinned_chat_does_not_poll_status() {
    let script = page_harness("", r#"
await settle();
console.log('intervals:', intervals.length);
"#);
    let Some(stdout) = run_node(&script) else { return };
    assert_eq!(stdout.trim(), "intervals: 0");
}
