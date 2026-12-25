//! The worker download page (static/downloads.html).
//!
//! The page's inline script runs under node with a fake page, a fake hub and
//! a fake clipboard. The commands it shows must name the file the download
//! buttons actually save, Linux and macOS must be told to make that file
//! runnable, Copy must not say "Copied" when the copy failed, and an empty
//! release list must not show "latest version ?".
//!
//! The page header is also loaded in headless Chrome at phone width with the
//! real static/relay.css, and must keep at least one readable nav link.
//!
//! Each test is skipped (with a note) on a machine without node or Chrome.
//! Set CHROME to point at a browser in an odd place.

use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

const DOWNLOADS_HTML: &str = include_str!("../static/downloads.html");
const RELAY_CSS: &str = include_str!("../static/relay.css");

/// The text between `start` and the next `end` in the page.
fn between(start: &str, end: &str) -> &'static str {
    let at = DOWNLOADS_HTML.find(start).unwrap_or_else(|| panic!("downloads.html has {start}")) + start.len();
    let rest = &DOWNLOADS_HTML[at..];
    &rest[..rest.find(end).unwrap_or_else(|| panic!("{start} is followed by {end}"))]
}

/// A fake page holding the page's own command text, the fake hub answering
/// /api/worker-release with `manifest`, and a clipboard that rejects every
/// write when `clipboard_fails`.
fn prelude(manifest: &str, clipboard_fails: bool) -> String {
    let win = serde_json::to_string(between("<code id=\"cmd-win\" class=\"cmd-code\">", "</code>")).unwrap();
    let unix = serde_json::to_string(between("<code id=\"cmd-unix\" class=\"cmd-code\">", "</code>")).unwrap();
    format!(r#"
globalThis.window = globalThis;
globalThis.setTimeout = () => 0;
const flush = async () => {{ for (let i = 0; i < 20; i++) await new Promise((r) => setImmediate(r)); }};
function element(tag, id) {{
  return {{
    tagName: tag, id, textContent: '', innerHTML: '', className: '', href: '', hidden: false,
    attrs: {{}}, dataset: {{}}, children: [], listeners: {{}},
    setAttribute(name, value) {{ this.attrs[name] = String(value); }},
    getAttribute(name) {{ return this.attrs[name] ?? null; }},
    appendChild(child) {{ this.children.push(child); return child; }},
    append(...items) {{ this.children.push(...items); }},
    addEventListener(type, fn) {{ (this.listeners[type] ??= []).push(fn); }},
    click() {{ for (const fn of this.listeners.click ?? []) fn({{ preventDefault() {{}} }}); }},
    querySelector(selector) {{ return selector === 'code' ? this.children[0] : null; }},
  }};
}}
const ids = {{}};
const made = (tag, id, text) => {{ const el = element(tag, id); el.textContent = text ?? ''; ids[id] = el; return el; }};
made('DIV', 'dl-grid');
made('SPAN', 'dl-latest', 'checking versions...');
const tabs = ['win', 'unix'].map((os) => {{
  const tab = element('BUTTON'); tab.dataset.os = os; tab.attrs['aria-pressed'] = String(os === 'win'); return tab;
}});
const cmds = [['win', {win}], ['unix', {unix}]].map(([os, text]) => {{
  const box = element('DIV'); box.hidden = os !== 'win';
  box.children.push(made('CODE', 'cmd-' + os, text));
  return box;
}});
const copies = ['win', 'unix'].map((os) => {{
  const button = element('BUTTON'); button.textContent = 'Copy'; button.dataset.target = 'cmd-' + os; return button;
}});
globalThis.document = {{
  getElementById: (id) => ids[id] ?? null,
  createElement: (tag) => element(tag.toUpperCase()),
  querySelectorAll: (selector) => ({{ '.os-tabs button': tabs, '.cmd': cmds, '.copy': copies }})[selector] ?? [],
  createRange: () => ({{ selectNodeContents() {{}} }}),
  execCommand: () => true,
}};
globalThis.getSelection = () => ({{ removeAllRanges() {{}}, addRange() {{}} }});
let copied = null;
Object.defineProperty(globalThis, 'navigator', {{ configurable: true, value: {{ clipboard: {{
  writeText: (text) => {clipboard} }} }} }});
globalThis.fetch = async (url) => ({{ ok: true, status: 200, json: async () => ({manifest}) }});
const buttons = () => ids['dl-grid'].children.map((card) => card.children.find((c) => c.className === 'dl-btn'));
"#, clipboard = if clipboard_fails {
        "Promise.reject(new Error('denied'))"
    } else {
        "{ copied = text; return Promise.resolve(); }"
    })
}

/// Runs the page's script after `prelude` and then `checks` under node, and
/// returns what the checks printed, or None without node.
fn run_page(prelude: &str, checks: &str) -> Option<String> {
    let script = between("<script>", "</script>");
    let program = format!("{prelude}\n{script}\n(async () => {{ await flush();\n{checks}\n}})();");
    let Ok(mut child) = Command::new("node").arg("-")
        .stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped())
        .spawn()
    else {
        eprintln!("node is not installed; skipping the download page test");
        return None;
    };
    child.stdin.take().unwrap().write_all(program.as_bytes()).unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "node ran the page: {}", String::from_utf8_lossy(&output.stderr));
    Some(String::from_utf8_lossy(&output.stdout).into_owned())
}

const MANIFEST: &str = r#"{ latest: '1.2.3', targets: [
  { platform: 'windows-x86_64', version: '1.2.3', url: '/releases/relay-worker-1.2.3-windows-x86_64.exe', sha256: 'aa' },
  { platform: 'linux-x86_64', version: '1.2.3', url: '/releases/relay-worker-1.2.3-linux-x86_64', sha256: 'bb' },
  { platform: 'macos-aarch64', version: '1.2.3', url: '/releases/relay-worker-1.2.3-macos-aarch64', sha256: 'cc' },
] }"#;

#[test]
fn commands_name_the_downloaded_file_and_make_it_runnable() {
    let checks = r#"
console.log(JSON.stringify({ win: ids['cmd-win'].textContent, unix: ids['cmd-unix'].textContent }));
// A Mac user who presses the macOS button gets the Mac file in the command.
buttons().find((b) => b.href.endsWith('macos-aarch64')).click();
console.log(JSON.stringify({ unix: ids['cmd-unix'].textContent, unixShown: !cmds[1].hidden }));
"#;
    let Some(out) = run_page(&prelude(MANIFEST, false), checks) else { return };
    let mut lines = out.lines();
    let first: serde_json::Value = serde_json::from_str(lines.next().expect("first result")).unwrap();
    let win = first["win"].as_str().unwrap();
    let unix = first["unix"].as_str().unwrap();
    assert!(win.starts_with(".\\relay-worker-1.2.3-windows-x86_64.exe "),
        "the Windows command runs the file the button saves: {win}");
    assert!(unix.starts_with("chmod +x ./relay-worker-1.2.3-linux-x86_64\n"),
        "the Linux/macOS command first makes the file runnable: {unix}");
    assert!(unix.contains("\n./relay-worker-1.2.3-linux-x86_64 \\\n"),
        "the Linux/macOS command runs the file the button saves: {unix}");
    for cmd in [win, unix] {
        assert!(cmd.contains("--server wss://openmytoken.com/worker") && cmd.contains("--backend http://127.0.0.1:11434/v1"),
            "the command keeps its arguments: {cmd}");
    }

    let second: serde_json::Value = serde_json::from_str(lines.next().expect("second result")).unwrap();
    let unix = second["unix"].as_str().unwrap();
    assert!(unix.starts_with("chmod +x ./relay-worker-1.2.3-macos-aarch64\n"),
        "after the macOS download the command uses the Mac file: {unix}");
    assert_eq!(second["unixShown"], true, "the Linux/macOS command is shown after a Mac download");
}

#[test]
fn copy_does_not_say_copied_when_the_clipboard_refuses() {
    let checks = r#"
copies[0].click(); await flush();
console.log(copies[0].textContent);
"#;
    let Some(out) = run_page(&prelude(MANIFEST, true), checks) else { return };
    let label = out.trim();
    assert_ne!(label, "Copied", "a refused clipboard write is not reported as copied");
    assert!(label.to_lowercase().contains("fail") || label.to_lowercase().contains("could not"),
        "the button says the copy failed: {label}");

    let Some(out) = run_page(&prelude(MANIFEST, false), &format!("{checks}\nconsole.log(copied);")) else { return };
    let mut lines = out.lines();
    assert_eq!(lines.next(), Some("Copied"), "a copy that worked says so");
    assert!(lines.next().unwrap_or("").starts_with(".\\relay-worker-1.2.3-windows-x86_64.exe"),
        "the copied text is the command shown");
}

#[test]
fn an_empty_release_list_shows_no_question_mark_version() {
    let checks = r#"
const latest = ids['dl-latest'];
console.log(JSON.stringify({ latest: latest.textContent, hidden: latest.hidden, grid: ids['dl-grid'].innerHTML }));
"#;
    let Some(out) = run_page(&prelude("{ targets: [] }", false), checks) else { return };
    let result: serde_json::Value = serde_json::from_str(out.trim()).unwrap();
    let latest = result["latest"].as_str().unwrap();
    assert!(!latest.contains('?') && (latest.is_empty() || result["hidden"] == true),
        "with no builds the header shows no version: {result}");
    assert!(result["grid"].as_str().unwrap().contains("No worker builds are published yet"));
}

/// A Chrome or Chromium that runs, or None.
fn find_chrome() -> Option<PathBuf> {
    let mut candidates: Vec<PathBuf> = std::env::var_os("CHROME").map(PathBuf::from).into_iter().collect();
    candidates.extend([
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
        "/Applications/Chromium.app/Contents/MacOS/Chromium",
        "google-chrome",
        "google-chrome-stable",
        "chromium",
        "chromium-browser",
    ].map(PathBuf::from));
    candidates.into_iter().find(|path| {
        Command::new(path).arg("--version").output().map(|out| out.status.success()).unwrap_or(false)
    })
}

/// The page header in a 375 px frame with the real stylesheet. The page
/// prints each nav link's text, size and colours inside `<pre id="nav-result">`.
fn nav_harness() -> String {
    let header = format!("<header class=\"landing-nav\">{}</header>",
        between("<header class=\"landing-nav\">", "</header>"));
    let page = serde_json::to_string(&format!(
        "<!doctype html><html><head><meta charset=\"utf-8\"><style>{RELAY_CSS}</style></head>\
         <body><div class=\"landing\">{header}</div></body></html>")).unwrap();
    format!(r#"<!doctype html><html><head><meta charset="utf-8"></head><body style="margin:0">
<script>
const frame = document.createElement('iframe');
frame.style.cssText = 'width:375px;height:700px;border:0;display:block';
frame.onload = () => {{
  const doc = frame.contentDocument;
  const rgb = (css) => css.match(/[\d.]+/g).map(Number);
  const luminance = (css) => {{
    const [r, g, b] = rgb(css).slice(0, 3).map((v) => {{ v /= 255; return v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4; }});
    return 0.2126 * r + 0.7152 * g + 0.0722 * b;
  }};
  const opaque = (css) => {{ const v = rgb(css); return v.length < 4 || v[3] > 0; }};
  const links = [...doc.querySelectorAll('.landing-nav nav a')].map((a) => {{
    const box = a.getBoundingClientRect();
    const style = frame.contentWindow.getComputedStyle(a);
    // A link without a background of its own sits on the white header.
    const background = opaque(style.backgroundColor) ? style.backgroundColor : 'rgb(255, 255, 255)';
    const [hi, lo] = [luminance(style.color), luminance(background)].sort((x, y) => y - x);
    return {{ text: a.textContent, width: box.width, height: box.height,
      color: style.color, background, contrast: (hi + 0.05) / (lo + 0.05) }};
  }});
  const out = document.createElement('pre');
  out.id = 'nav-result';
  out.textContent = JSON.stringify(links);
  document.body.append(out);
}};
frame.srcdoc = {page};
document.body.append(frame);
</script></body></html>"#)
}

fn measure_nav(chrome: &Path, page: &Path) -> serde_json::Value {
    let profile = std::env::temp_dir().join(format!("relay-downloads-profile-{}", std::process::id()));
    let out = Command::new(chrome)
        .args(["--headless=new", "--disable-gpu", "--no-sandbox", "--no-first-run",
            "--disable-extensions", "--force-device-scale-factor=1", "--window-size=800,800",
            "--virtual-time-budget=5000", "--dump-dom"])
        .arg(format!("--user-data-dir={}", profile.display()))
        .arg(format!("file://{}", page.display()))
        .output()
        .expect("chrome runs");
    let _ = std::fs::remove_dir_all(&profile);
    let dom = String::from_utf8_lossy(&out.stdout);
    let marker = "<pre id=\"nav-result\">";
    let start = dom.find(marker).unwrap_or_else(|| panic!("no nav result in the page: {dom}")) + marker.len();
    let end = dom[start..].find("</pre>").expect("the result has a closing tag") + start;
    serde_json::from_str(&dom[start..end]).expect("the result is JSON")
}

#[test]
fn a_phone_still_sees_a_readable_nav_link() {
    let Some(chrome) = find_chrome() else {
        eprintln!("Chrome is not installed; skipping the download page nav test");
        return;
    };
    let page = std::env::temp_dir().join(format!("relay-downloads-nav-{}.html", std::process::id()));
    std::fs::write(&page, nav_harness()).expect("write the test page");
    let links = measure_nav(&chrome, &page);
    let _ = std::fs::remove_file(&page);
    let visible: Vec<_> = links.as_array().expect("a list of links").iter()
        .filter(|link| link["width"].as_f64().unwrap_or(0.0) > 0.0 && link["height"].as_f64().unwrap_or(0.0) > 0.0)
        .collect();
    assert!(!visible.is_empty(), "at 375 px the header shows at least one nav link: {links}");
    for link in visible {
        assert!(link["contrast"].as_f64().unwrap_or(0.0) >= 4.5, "a visible nav link is readable: {link}");
    }
}
