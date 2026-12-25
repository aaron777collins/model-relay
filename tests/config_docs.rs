//! Settings a self-hoster has to know about are written down, and the public
//! URL setting behaves the way the docs say.

use std::fs;
use std::path::PathBuf;

use relay::app::{public_url_from_vars, DEFAULT_PUBLIC_URL};

fn read(relative: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(relative);
    fs::read_to_string(&path).unwrap_or_else(|err| panic!("cannot read {}: {err}", path.display()))
}

/// Without these a self-hosted hub emails links to openmytoken.com, or has
/// no way to learn that mail can be turned on.
const MAIL_AND_URL_SETTINGS: [&str; 6] = [
    "RELAY_PUBLIC_URL",
    "RELAY_SMTP_USER",
    "RELAY_SMTP_PASSWORD",
    "RELAY_SMTP_HOST",
    "RELAY_SMTP_PORT",
    "RELAY_MAIL_FROM",
];

#[test]
fn env_example_lists_the_public_url_and_mail_settings() {
    let text = read(".env.example");
    let missing: Vec<&str> =
        MAIL_AND_URL_SETTINGS.into_iter().filter(|name| !text.contains(name)).collect();
    assert!(missing.is_empty(), ".env.example does not mention {missing:?}");
}

#[test]
fn setup_guide_lists_the_public_url_and_mail_settings() {
    let text = read("docs/HOW-TO-SETUP-A-SERVER.md");
    let missing: Vec<&str> = MAIL_AND_URL_SETTINGS
        .into_iter()
        .filter(|name| !text.contains(&format!("`{name}`")))
        .collect();
    assert!(missing.is_empty(), "docs/HOW-TO-SETUP-A-SERVER.md does not mention {missing:?}");
}

fn url(value: Option<&str>) -> String {
    public_url_from_vars(|name| {
        assert_eq!(name, "RELAY_PUBLIC_URL");
        value.map(str::to_string)
    })
}

#[test]
fn public_url_is_honoured_and_tidied() {
    assert_eq!(url(Some("https://relay.example.org")), "https://relay.example.org");
    assert_eq!(url(Some(" https://relay.example.org/ ")), "https://relay.example.org");
}

#[test]
fn blank_public_url_falls_back_to_the_default() {
    assert_eq!(url(None), DEFAULT_PUBLIC_URL);
    assert_eq!(url(Some("   ")), DEFAULT_PUBLIC_URL);
    assert_eq!(DEFAULT_PUBLIC_URL, "https://openmytoken.com");
}
