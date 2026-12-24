//! The dashboard's sticky header, measured in headless Chrome.
//!
//! The real sidebar markup from static/index.html and the real
//! static/relay.css are put on a test page with every nav link shown, as an
//! admin sees them. The page is loaded in a frame of each window size, since
//! headless Chrome will not open a window as narrow as a phone. At each size
//! the header must stay short, and a jump to a section must leave the
//! section's top below the header instead of under it. The test is skipped
//! (with a note) on a machine without Chrome or Chromium. Set CHROME to point
//! at a browser in an odd place.

use std::path::{Path, PathBuf};
use std::process::Command;

const INDEX_HTML: &str = include_str!("../static/index.html");
const RELAY_CSS: &str = include_str!("../static/relay.css");

/// Window sizes to check: a phone, then common laptop and desktop widths.
const SIZES: [(u32, u32); 4] = [(375, 812), (1024, 900), (1280, 900), (1440, 900)];

/// The dashboard's `<aside class="sidebar">` with every nav link shown.
fn sidebar_markup() -> String {
    let start = INDEX_HTML.find("<aside class=\"sidebar\">").expect("index.html has the sidebar");
    let rest = &INDEX_HTML[start..];
    let end = rest.find("</aside>").expect("the sidebar has a closing tag") + "</aside>".len();
    rest[..end].replace(" hidden>", ">")
}

/// The dashboard page: the sidebar and one tall section per nav link.
fn dashboard_page() -> String {
    let sections: String = ["capacity", "mystats", "cache", "workers", "comms", "owners", "keys",
        "ledger", "contribution", "playground", "activity"]
        .iter()
        .map(|id| format!(
            "<section id=\"{id}\" class=\"panel\"><div class=\"section-header\"><h2>{id}</h2></div>\
             <div style=\"height:1200px\"></div></section>"))
        .collect();
    format!("<!doctype html><html><head><meta charset=\"utf-8\"><style>{RELAY_CSS}</style></head>\
        <body><div id=\"console\" class=\"layout\">{sidebar}<main id=\"overview\">{sections}</main>\
        </div></body></html>", sidebar = sidebar_markup())
}

/// A page that loads the dashboard in a frame of each size, jumps to #keys
/// and prints what it measured as JSON inside `<pre id="layout-result">`.
fn harness_page() -> String {
    let page = serde_json::to_string(&dashboard_page()).expect("page as a JS string");
    let sizes = serde_json::to_string(&SIZES).expect("sizes as JSON");
    format!(r#"<!doctype html><html><head><meta charset="utf-8"></head><body style="margin:0">
<script>
const page = {page};
const load = ([width, height]) => new Promise((done) => {{
  const frame = document.createElement('iframe');
  frame.style.cssText = `width:${{width}}px;height:${{height}}px;border:0;display:block`;
  frame.onload = () => done(frame);
  frame.srcdoc = page;
  document.body.append(frame);
}});
(async () => {{
  const results = [];
  for (const size of {sizes}) {{
    const frame = await load(size);
    const doc = frame.contentDocument;
    const bar = doc.querySelector('.sidebar');
    const top = (el) => Math.round(el.getBoundingClientRect().top);
    const header = bar.getBoundingClientRect();
    const target = doc.getElementById('keys');
    target.scrollIntoView({{ behavior: 'instant', block: 'start' }});
    results.push({{
      width: frame.contentWindow.innerWidth,
      headerHeight: Math.round(header.height),
      brandTop: top(bar.querySelector('.brand')),
      navTop: top(bar.querySelector('nav')),
      signOutTop: top(doc.getElementById('logout')),
      sectionTop: top(target),
      headerBottom: Math.round(bar.getBoundingClientRect().bottom),
    }});
    frame.remove();
  }}
  const out = document.createElement('pre');
  out.id = 'layout-result';
  out.textContent = JSON.stringify(results);
  document.body.append(out);
}})();
</script></body></html>"#)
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

#[derive(Debug, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Layout {
    width: i64,
    header_height: i64,
    brand_top: i64,
    nav_top: i64,
    sign_out_top: i64,
    section_top: i64,
    header_bottom: i64,
}

/// Loads `page` in headless Chrome and returns one `Layout` per size.
fn measure(chrome: &Path, page: &Path) -> Vec<Layout> {
    let profile = std::env::temp_dir().join(format!("relay-layout-profile-{}", std::process::id()));
    let out = Command::new(chrome)
        .args(["--headless=new", "--disable-gpu", "--no-sandbox", "--no-first-run",
            "--disable-extensions", "--force-device-scale-factor=1", "--window-size=1500,1000",
            "--virtual-time-budget=5000", "--dump-dom"])
        .arg(format!("--user-data-dir={}", profile.display()))
        .arg(format!("file://{}", page.display()))
        .output()
        .expect("chrome runs");
    let _ = std::fs::remove_dir_all(&profile);
    let dom = String::from_utf8_lossy(&out.stdout);
    let marker = "<pre id=\"layout-result\">";
    let start = dom.find(marker).unwrap_or_else(|| panic!("no layout result in the page: {dom}")) + marker.len();
    let end = dom[start..].find("</pre>").expect("the result has a closing tag") + start;
    serde_json::from_str(&dom[start..end]).expect("the result is JSON")
}

#[test]
fn sticky_header_stays_short_and_never_covers_a_section() {
    let Some(chrome) = find_chrome() else {
        eprintln!("Chrome is not installed; skipping the dashboard layout test");
        return;
    };
    let page = std::env::temp_dir().join(format!("relay-layout-{}.html", std::process::id()));
    std::fs::write(&page, harness_page()).expect("write the test page");
    let layouts = measure(&chrome, &page);
    let _ = std::fs::remove_file(&page);
    assert_eq!(layouts.len(), SIZES.len(), "one result per size: {layouts:?}");

    let mut failures = Vec::new();
    for ((width, _), layout) in SIZES.into_iter().zip(&layouts) {
        assert_eq!(layout.width, i64::from(width), "the frame is {width} px wide: {layout:?}");
        // A desktop header is one row: brand, nav and Sign out side by side.
        // A phone gives the nav a row of its own under the brand.
        let desktop = width > 740;
        let limit = if desktop { 72 } else { 100 };
        if layout.header_height > limit {
            failures.push(format!("{width} px: the header is {} px tall, over {limit}: {layout:?}",
                layout.header_height));
        }
        if desktop && (layout.nav_top > layout.brand_top + 20 || layout.sign_out_top > layout.brand_top + 20) {
            failures.push(format!("{width} px: the header wrapped onto a second row: {layout:?}"));
        }
        if !desktop && layout.sign_out_top > layout.brand_top + 20 {
            failures.push(format!("{width} px: Sign out is not beside the brand: {layout:?}"));
        }
        if layout.section_top < layout.header_bottom {
            failures.push(format!("{width} px: after a jump to #keys the section top is at {} px, under \
                the header's bottom at {} px: {layout:?}", layout.section_top, layout.header_bottom));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}
