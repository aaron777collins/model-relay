use relay::keys::KeyRegistry;
use relay::usage::UsageStore;

fn temp_path(tag: &str, ext: &str) -> std::path::PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!("model-relay-test-{tag}-{}.{}", std::process::id(), ext));
    let _ = std::fs::remove_file(&path);
    path
}

#[test]
fn create_resolve_revoke_persist() {
    let keys_path = temp_path("keys", "json");
    let registry = KeyRegistry::open(&keys_path).unwrap();
    let (key, secret) = registry.create("alice", Some("  laptop  ")).unwrap();
    assert_eq!(key.owner, "alice");
    assert_eq!(key.label, "laptop");
    assert!(secret.starts_with("relay-"));
    assert_eq!(secret.len(), "relay-".len() + 64);

    let resolved = registry.resolve(&secret).unwrap();
    assert_eq!(resolved.0, key.key_id);
    assert_eq!(resolved.1, "alice");
    assert!(registry.resolve("relay-wrong").is_none());
    assert!(registry.resolve("").is_none());

    let reopened = KeyRegistry::open(&keys_path).unwrap();
    assert!(reopened.resolve(&secret).is_some());
    assert_eq!(reopened.list().len(), 1);

    reopened.revoke(&key.key_id).unwrap();
    assert!(reopened.resolve(&secret).is_none());
    assert!(reopened.revoke(&key.key_id).is_err());
    assert!(reopened.list().is_empty());
    let _ = std::fs::remove_file(&keys_path);
}

#[test]
fn limits_and_label_validation() {
    let path = temp_path("keylimits", "json");
    let registry = KeyRegistry::open(&path).unwrap();
    let long_label = "x".repeat(relay::protocol::MAX_KEY_LABEL + 1);
    assert!(registry.create("bob", Some(&long_label)).is_err());
    assert!(registry.create("bob", Some("bad\u{0}label")).is_err());
    let control = String::from_utf8(vec![0x01]).unwrap();
    assert!(registry.create("bob", Some(&control)).is_err());
    let max_label = "x".repeat(relay::protocol::MAX_KEY_LABEL);
    assert!(registry.create("bob", Some(&max_label)).is_ok());

    for index in 1..relay::protocol::MAX_KEYS_PER_OWNER {
        assert!(registry.create("bob", None).is_ok(), "key {index} should be allowed");
    }
    assert!(registry.create("bob", None).is_err());
    assert!(registry.create("carol", None).is_ok());
    assert_eq!(registry.list().len(), relay::protocol::MAX_KEYS_PER_OWNER + 1);
    let _ = std::fs::remove_file(&path);
}

#[test]
fn delete_for_owner_reports_removed_ids() {
    let path = temp_path("keycascade", "json");
    let registry = KeyRegistry::open(&path).unwrap();
    let (_, _) = registry.create("alice", None).unwrap();
    let (second, _) = registry.create("alice", None).unwrap();
    registry.create("bob", None).unwrap();
    let removed = registry.delete_for_owner("alice");
    assert_eq!(removed.len(), 2);
    assert!(removed.contains(&second.key_id));
    assert_eq!(registry.list().len(), 1);
    assert!(registry.delete_for_owner("nobody").is_empty());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn usage_records_totals_forget_and_persist() {
    let path = temp_path("usage", "json");
    let store = UsageStore::open(&path).unwrap();
    store.record("key-a", Some(100), 20, Some(40));
    store.record("key-a", Some(50), 5, None);
    store.record("key-b", None, 7, None);

    let snapshot = store.snapshot();
    let entry = &snapshot["key-a"];
    assert_eq!(entry.requests, 2);
    assert_eq!(entry.prompt_tokens, 150);
    assert_eq!(entry.completion_tokens, 25);
    assert_eq!(entry.cached_tokens, 40);
    assert_eq!(entry.total_tokens(), 175);
    assert!(entry.last_used_at > 0.0);
    assert_eq!(snapshot["key-b"].prompt_tokens, 0);

    store.forget(&["key-a".to_string()]);
    let snapshot = store.snapshot();
    assert!(!snapshot.contains_key("key-a"));
    assert_eq!(snapshot.len(), 1);

    // Records stay in memory until the saver flushes them.
    assert!(!path.exists(), "record wrote the usage file inline");
    store.flush().unwrap();
    assert_eq!(store.disk_writes(), 1);
    let reopened = UsageStore::open(&path).unwrap();
    let snapshot = reopened.snapshot();
    assert_eq!(snapshot["key-b"].completion_tokens, 7);
    let _ = std::fs::remove_file(&path);
}

// An empty usage file, as a power cut can leave, used to stop relayd from
// starting. Usage is statistics: it starts empty and the file is kept aside.
#[test]
fn a_corrupt_usage_file_starts_empty() {
    let path = temp_path("usage-corrupt", "json");
    let _ = std::fs::remove_file(relay::persist::backup_path(&path));
    std::fs::write(&path, b"").unwrap();
    let usage = UsageStore::open(&path).expect("a corrupt usage file must not block startup");
    assert!(usage.snapshot().is_empty());
    assert!(!path.exists(), "the bad file must be moved aside");
}

// Keys are authoritative: a corrupt file falls back to the copy kept by the
// previous write, and fails only when that is unreadable too.
#[test]
fn a_corrupt_key_file_opens_from_its_backup() {
    let path = temp_path("keys-backup", "json");
    let backup = relay::persist::backup_path(&path);
    let _ = std::fs::remove_file(&backup);
    let registry = KeyRegistry::open(&path).unwrap();
    let (_, first) = registry.create("alice", Some("first")).unwrap();
    let (_, second) = registry.create("alice", Some("second")).unwrap();
    drop(registry);
    std::fs::write(&path, b"{\"ab").unwrap();
    let reopened = KeyRegistry::open(&path).expect("the backup must be used");
    assert!(reopened.resolve(&first).is_some(), "the backup holds the first key");
    assert!(reopened.resolve(&second).is_none(), "the second key came after the backup");
    drop(reopened);

    std::fs::write(&path, b"{").unwrap();
    std::fs::write(&backup, b"{").unwrap();
    assert!(KeyRegistry::open(&path).is_err(), "with no good copy the registry must refuse to open");
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&backup);
}

// A lookup saves `last_used_at` at most once a minute, and nothing wrote the
// rest, so a restart lost the last minute of "last used" times. The saver and
// relayd's shutdown now flush them.
#[test]
fn a_flush_saves_last_used_times_a_lookup_held_back() {
    use relay::persist::Flush;
    let path = temp_path("keys-last-used", "json");
    let registry = KeyRegistry::open(&path).unwrap();
    let (key, secret) = registry.create("alice", Some("laptop")).unwrap();
    // Just saved by `create`, so this lookup does not write the file.
    registry.resolve(&secret).unwrap();
    let on_disk = || KeyRegistry::open(&path).unwrap().list()[0].last_used_at;
    assert_eq!(on_disk(), None);

    registry.flush().unwrap();
    let saved = on_disk().expect("the flush must save the lookup time");
    assert_eq!(Some(saved), registry.list().iter().find(|k| k.key_id == key.key_id).unwrap().last_used_at);
    let _ = std::fs::remove_file(&path);
}
