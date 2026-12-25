//! The dashboard's /api/status poller, run under node with fake timers.
//!
//! `startPolling` is lifted out of static/relay.js as it ships, so the page's
//! real code is what is checked. Each status build costs the hub lock time,
//! so a hidden tab must not poll and a slow hub must be polled less often.
//! The test is skipped (with a note) on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const RELAY_JS: &str = include_str!("../static/relay.js");

/// The `startPolling` function from relay.js, from its first line to the
/// closing brace at column zero.
fn start_polling_source() -> &'static str {
    let start = RELAY_JS.find("\nfunction startPolling(")
        .expect("relay.js defines startPolling");
    let rest = &RELAY_JS[start..];
    let end = rest[1..].find("\n}\n").expect("startPolling has a closing brace") + 1;
    &rest[..end + "\n}".len()]
}

/// Fake clock, fake document and fake refresh. Each case prints one line.
const HARNESS: &str = r#"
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
const flush = () => new Promise((resolve) => setImmediate(resolve));
async function advance(ms) {
  const end = now + ms;
  for (;;) {
    timers.sort((a, b) => a.at - b.at);
    const next = timers[0];
    if (!next || next.at > end) break;
    timers.shift();
    now = next.at;
    next.fn();
    await flush();
  }
  now = end;
}

let document;
let panels;
let starts;
let refreshMs;
let selected;
const byId = (id) => panels[id];
const setText = (id, value) => { panels[id].textContent = value; };
function refresh() {
  starts.push(now);
  return new Promise((resolve) => (refreshMs ? setTimeout(resolve, refreshMs) : resolve()));
}
// `view` is the panel on show: the console, the sign-in card or the landing page.
function reset({ hidden = false, view = 'console', slowMs = 0 } = {}) {
  now = 0;
  timers = [];
  starts = [];
  refreshMs = slowMs;
  selected = false;
  panels = { console: { hidden: view !== 'console' }, signin: { hidden: view !== 'signin' },
    connection: { textContent: 'Live' } };
  const listeners = {};
  const fire = (type) => (listeners[type] || []).forEach((fn) => fn());
  document = {
    hidden,
    addEventListener(type, fn) { (listeners[type] ??= []).push(fn); },
    getSelection: () => ({ isCollapsed: !selected }),
    async setHidden(value) {
      this.hidden = value;
      fire('visibilitychange');
      await flush();
    },
    fire,
  };
}

(async () => {
  reset();
  startPolling();
  await advance(30000);
  console.log(`visible calls=${starts.length}`);

  reset({ hidden: true });
  startPolling();
  await advance(30000);
  console.log(`hidden calls=${starts.length}`);
  await document.setHidden(false);
  console.log(`shown calls=${starts.length}`);
  await document.setHidden(true);
  await advance(30000);
  console.log(`hidden_again calls=${starts.length}`);

  reset({ view: 'signin' });
  startPolling();
  await advance(30000);
  console.log(`signin_panel calls=${starts.length}`);

  reset({ view: 'landing' });
  startPolling();
  await advance(30000);
  console.log(`landing calls=${starts.length}`);

  // A tick that lands mid-click or mid-selection waits, so the rebuilt
  // tables neither swallow the click nor clear the selection.
  reset();
  startPolling();
  document.fire('pointerdown');
  await advance(9000);
  console.log(`pressed calls=${starts.length}`);
  document.fire('pointerup');
  await advance(3000);
  console.log(`released calls=${starts.length}`);

  reset();
  startPolling();
  document.fire('pointerdown');
  await advance(30000);
  console.log(`stuck_press calls=${starts.length}`);

  reset();
  startPolling();
  selected = true;
  await advance(9000);
  console.log(`selected calls=${starts.length} label=${panels.connection.textContent}`);
  selected = false;
  await advance(3000);
  console.log(`unselected calls=${starts.length}`);

  reset({ slowMs: 5000 });
  startPolling();
  await advance(60000);
  console.log(`slow starts=${starts.join(',')}`);
})();
"#;

#[test]
fn dashboard_polling_rests_while_the_tab_is_hidden() {
    let script = format!("{}\n{HARNESS}", start_polling_source());
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the dashboard polling test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        // A shown tab polls every 3 seconds.
        "visible calls=10",
        // A hidden tab does not poll, refreshes the moment it is shown,
        // and stops again when hidden.
        "hidden calls=0",
        "shown calls=1",
        "hidden_again calls=1",
        // The sign-in form is up: nothing to poll for (unchanged behaviour).
        "signin_panel calls=0",
        // Signed out on the landing page: /api/status would only answer 401.
        "landing calls=0",
        // The pointer is down: no refresh until it is let go.
        "pressed calls=0",
        "released calls=1",
        // A press whose release never arrives holds polling 10 seconds at most.
        "stuck_press calls=7",
        // Text is selected: polling waits, and the status chip says why.
        "selected calls=0 label=Paused while text is selected",
        "unselected calls=1",
        // A 5 second status build pushes the next poll 15 seconds out.
        "slow starts=3000,23000,43000",
    ]);
}
