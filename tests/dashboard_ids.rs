//! Every element a page script looks up by id exists.
//!
//! The dashboard script finds its elements with `byId('x')`, the other pages
//! with `document.getElementById('x')`. A lookup whose id was renamed or
//! dropped from the markup returns null, and the script throws the first
//! time it touches the element, which can leave a whole panel blank. This
//! test reads each page with its scripts and checks that every literal id
//! the scripts look up is defined: as an `id="x"` attribute in the markup,
//! in markup the script builds, or by a script setting `.id = 'x'`. The
//! downloads page's copy buttons name their target in `data-target`, so
//! those ids are checked too. Ids built at run time (`"cmd-" + os`) are not
//! literals and are left out.

const INDEX_HTML: &str = include_str!("../static/index.html");
const RELAY_JS: &str = include_str!("../static/relay.js");
const CHAT_HTML: &str = include_str!("../static/chat.html");
const RESET_HTML: &str = include_str!("../static/reset.html");
const DOWNLOADS_HTML: &str = include_str!("../static/downloads.html");

/// The quoted strings that follow each `needle` in `text`, such as the `x`
/// in `byId('x')`. With `word_start`, a match only counts at the start of a
/// word, so `id=` does not match inside `data-id=`. With `close`, the string
/// must be followed by that character, so `getElementById("cmd-" + os)` is
/// not read as a lookup of "cmd-".
fn quoted_after<'a>(text: &'a str, needle: &str, word_start: bool, close: Option<char>)
    -> Vec<&'a str> {
    let mut found = Vec::new();
    let mut from = 0;
    while let Some(at) = text[from..].find(needle).map(|at| from + at) {
        from = at + needle.len();
        let before = text[..at].chars().next_back();
        if word_start && before.is_some_and(|c| c.is_alphanumeric() || c == '-' || c == '_') {
            continue;
        }
        let rest = text[from..].trim_start();
        let Some(quote) = rest.chars().next().filter(|c| *c == '\'' || *c == '"') else { continue };
        let Some(end) = rest[1..].find(quote).map(|end| 1 + end) else { continue };
        let after = rest[end + 1..].trim_start().chars().next();
        if close.is_none() || after == close {
            found.push(&rest[1..end]);
        }
    }
    found
}

/// The literal ids the page's scripts look up.
fn looked_up(page: &str) -> Vec<&str> {
    let mut ids = quoted_after(page, "byId(", false, Some(')'));
    ids.extend(quoted_after(page, "getElementById(", false, Some(')')));
    ids.extend(quoted_after(page, "data-target=", true, None));
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// The ids the page's markup and scripts define.
fn defined(page: &str) -> Vec<&str> {
    let mut ids = quoted_after(page, "id=", true, None);
    ids.extend(quoted_after(page, ".id =", false, None));
    ids.extend(quoted_after(page, ".id=", false, None));
    ids
}

/// The ids `page` looks up but never defines.
fn missing(page: &str) -> Vec<&str> {
    let defined = defined(page);
    looked_up(page).into_iter().filter(|id| !defined.contains(id)).collect()
}

#[test]
fn every_id_the_page_scripts_look_up_exists() {
    let dashboard = format!("{INDEX_HTML}\n{RELAY_JS}");
    for (name, page, at_least) in [
        ("index.html with relay.js", dashboard.as_str(), 50),
        ("chat.html", CHAT_HTML, 5),
        ("reset.html", RESET_HTML, 3),
        ("downloads.html", DOWNLOADS_HTML, 1),
    ] {
        let used = looked_up(page);
        assert!(used.len() >= at_least,
            "{name}: found only {} lookups, so the scan is broken: {used:?}", used.len());
        assert_eq!(missing(page), Vec::<&str>::new(), "{name} looks up ids it never defines");
    }
}

#[test]
fn the_scan_finds_lookups_and_definitions_in_each_form() {
    let page = r#"<div id="a"></div><p data-id="b"></p>
        <button data-target="c">copy</button><code id='c'></code>
        <script>byId('a'); byId("b"); document.getElementById('d');
        const e = document.createElement('p'); e.id = 'd';
        byId(name); byId('h-' + n); el.innerHTML = `<span id="f"></span>`; byId('f'); byId('g');</script>"#;
    assert_eq!(looked_up(page), vec!["a", "b", "c", "d", "f", "g"]);
    // b is only a data-id, and g is never defined anywhere.
    assert_eq!(missing(page), vec!["b", "g"]);
}
