use relay::owners::Registry;

fn temp_path(tag: &str) -> std::path::PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!("model-relay-test-{tag}-{}.json", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

#[test]
fn create_resolve_persist_delete() {
    let path = temp_path("crud");
    let registry = Registry::open(&path).unwrap();
    let owner = registry.create("  Alice  ", "first-strong-pass").unwrap();
    assert_eq!(owner.name, "alice");
    assert!(registry.resolve("first-strong-pass").is_some());
    assert!(registry.resolve("wrong-password").is_none());
    assert!(registry.resolve("").is_none());
    assert_eq!(registry.list().len(), 1);

    let reopened = Registry::open(&path).unwrap();
    assert!(reopened.resolve("first-strong-pass").is_some());
    assert_eq!(reopened.list()[0].name, "alice");

    reopened.delete("alice").unwrap();
    assert!(reopened.resolve("first-strong-pass").is_none());
    assert!(reopened.list().is_empty());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn validation_and_password_reset() {
    let path = temp_path("validation");
    let registry = Registry::open(&path).unwrap();
    assert!(registry.create("bob", "short").is_err());
    assert!(registry.create("", "a-long-enough-pass").is_err());
    assert!(registry.create("bad name!", "a-long-enough-pass").is_err());
    assert!(registry.create("bob", "a-long-enough-pass").is_ok());

    assert!(registry.resolve("a-long-enough-pass").is_some());
    registry.reset_password("bob", "rotated-strong-pass").unwrap();
    assert!(registry.resolve("a-long-enough-pass").is_none());
    assert!(registry.resolve("rotated-strong-pass").is_some());

    assert!(registry.delete("nobody").is_err());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn duplicate_name_and_password_rejected() {
    let path = temp_path("duplicates");
    let registry = Registry::open(&path).unwrap();
    registry.create("carol", "carol-password-1").unwrap();
    assert!(registry.create("carol", "carol-password-2").is_err());
    assert!(registry.create("dave", "carol-password-1").is_err());
    assert!(registry.reset_password("dave", "carol-password-1").is_err());
    let _ = std::fs::remove_file(&path);
}