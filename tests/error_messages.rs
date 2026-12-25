//! How each page turns a failed hub answer into the text it shows, run under
//! node.
//!
//! The hub sends {"error": {"message": ...}}, but some answers used to send
//! {"error": "<text>"}. Each page must show the text in both cases instead of
//! a generic "Request failed". `errorMessage` is lifted out of relay.js,
//! chat.html and reset.html as they ship. The test is skipped (with a note)
//! on a machine without node.

use std::io::Write;
use std::process::{Command, Stdio};

const PAGES: [(&str, &str); 3] = [
    ("relay.js", include_str!("../static/relay.js")),
    ("chat.html", include_str!("../static/chat.html")),
    ("reset.html", include_str!("../static/reset.html")),
];

/// `function errorMessage(` up to the closing brace at the same indent.
fn error_message_source(page: &str, source: &'static str) -> &'static str {
    let at = source.find("function errorMessage(")
        .unwrap_or_else(|| panic!("{page} defines errorMessage"));
    let line_start = source[..at].rfind('\n').map_or(0, |i| i + 1);
    let indent = &source[line_start..at];
    let close = format!("\n{indent}}}");
    let end = source[at..].find(&close)
        .unwrap_or_else(|| panic!("{page} errorMessage has a closing brace")) + at;
    &source[at..end + close.len()]
}

const CASES: &str = r#"
console.log([
  errorMessage({ error: { message: 'Sign in first.' } }, 'Request failed (401).'),
  errorMessage({ ok: false, error: 'Please verify your email first.' }, 'Request failed (403).'),
  errorMessage(null, 'Request failed (502).'),
  errorMessage({ error: {} }, 'Request failed (500).'),
  errorMessage({ error: '' }, 'Request failed (500).'),
].join('|'));
"#;

#[test]
fn every_page_shows_the_hub_error_text_in_either_shape() {
    for (page, source) in PAGES {
        let script = format!("{}\n{CASES}", error_message_source(page, source));
        let child = Command::new("node").arg("-")
            .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
            .spawn();
        let Ok(mut child) = child else {
            eprintln!("node is not installed; skipping the error message test");
            return;
        };
        child.stdin.take().unwrap().write_all(script.as_bytes()).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "{page}: node ran the harness: {}",
            String::from_utf8_lossy(&output.stderr));
        assert_eq!(String::from_utf8_lossy(&output.stdout).trim(),
            "Sign in first.|Please verify your email first.|Request failed (502).\
             |Request failed (500).|Request failed (500).",
            "{page}");
    }
}
