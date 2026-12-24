//! The dashboard chat page's stream reader, run under node.
//!
//! `readAnswer` is lifted out of static/chat.html as it ships and fed fake
//! stream readers, so the page's real code is what is checked. The test is
//! skipped (with a note) on a machine without node.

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

#[test]
fn chat_page_reports_an_answer_that_fails_partway() {
    let script = format!("{}\n{HARNESS}", read_answer_source());
    let child = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn();
    let Ok(mut child) = child else {
        eprintln!("node is not installed; skipping the chat page test");
        return;
    };
    child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "node ran the harness: {}",
        String::from_utf8_lossy(&output.stderr));
    let lines: Vec<&str> = stdout.lines().collect();
    assert_eq!(lines, [
        "complete events=1 ok",
        "error_event events=1 threw Error: The machine owner recalled this machine.",
        "dropped events=1 threw Error: The connection dropped before the answer finished.",
        "stopped events=1 threw AbortError: The user aborted a request.",
    ]);
}
