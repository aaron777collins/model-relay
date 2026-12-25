use std::sync::Arc;

use relay::owners::Registry;

fn temp_path(tag: &str) -> std::path::PathBuf {
    let mut path = std::env::temp_dir();
    path.push(format!("model-relay-test-{tag}-{}.json", std::process::id()));
    let _ = std::fs::remove_file(&path);
    path
}

#[test]
fn create_persist_delete() {
    let path = temp_path("crud");
    let registry = Registry::open(&path).unwrap();
    let owner = registry.create("  Alice  ", "first-strong-pass").unwrap();
    assert_eq!(owner.name, "alice");
    // Admin-created accounts carry no email and are legacy-trusted.
    assert_eq!(registry.get("alice").unwrap().email, None);
    assert_eq!(registry.list().len(), 1);

    let reopened = Registry::open(&path).unwrap();
    assert_eq!(reopened.get("alice").unwrap().name, "alice");
    assert_eq!(reopened.list()[0].name, "alice");

    reopened.delete("alice").unwrap();
    assert!(reopened.get("alice").is_none());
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

    assert!(registry.find_by_email("bob@example.com").is_none());
    registry.reset_password("bob", "rotated-strong-pass").unwrap();
    assert!(registry.get("bob").is_some());

    assert!(registry.delete("nobody").is_err());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn duplicate_name_rejected() {
    let path = temp_path("duplicates");
    let registry = Registry::open(&path).unwrap();
    registry.create("carol", "carol-password-1").unwrap();
    assert!(registry.create("carol", "carol-password-2").is_err());
    assert!(registry.reset_password("dave", "carol-password-1").is_err());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn signup_verify_and_email_login() {
    let path = temp_path("signup");
    let registry = Registry::open(&path).unwrap();
    // Email signup: unverified, no session yet.
    let (owner, token, _code) = registry.signup("Test.User@example.com", "signup-pass-123").unwrap();
    assert_eq!(owner.email.as_deref(), Some("test.user@example.com"));
    assert_eq!(owner.email_verified, Some(false));
    assert_eq!(owner.name, "test.user");
    // Duplicate email rejected.
    assert!(registry.signup("test.user@example.com", "another-pass-123").is_err());
    // Unverified accounts cannot log in.
    assert!(registry.login("test.user@example.com", "signup-pass-123").is_none());
    assert!(registry.email_needs_verification("test.user@example.com"));
    // Verification token works once, then is spent.
    let verified = registry.verify_email(&token).unwrap();
    assert_eq!(verified.email_verified, Some(true));
    assert!(registry.verify_email(&token).is_err());
    // Now login works.
    let (logged_in, session) = registry.login("test.user@example.com", "signup-pass-123").unwrap();
    assert_eq!(logged_in.name, "test.user");
    assert!(registry.resolve_session(&session).is_some());
    // Wrong password rejected; unknown email neutral.
    assert!(registry.login("test.user@example.com", "wrong-password").is_none());
    assert!(registry.login("nobody@example.com", "signup-pass-123").is_none());
    assert!(!registry.email_needs_verification("nobody@example.com"));
    let _ = std::fs::remove_file(&path);
}

#[test]
fn forgot_password_flow() {
    let path = temp_path("forgot");
    let registry = Registry::open(&path).unwrap();
    let (owner, token, _code) = registry.signup("frank@example.com", "frank-pass-1234").unwrap();
    registry.verify_email(&token).unwrap();
    // Issue a reset token.
    let (reset_token, mail) = registry.issue_password_reset("frank@example.com").unwrap();
    assert_eq!(mail, "frank@example.com");
    // Old password still works until the reset is applied.
    assert!(registry.login("frank@example.com", "frank-pass-1234").is_some());
    // Reset with the token.
    let reset = registry.reset_password_with_token(&reset_token, "new-frank-pass-9").unwrap();
    assert_eq!(reset.name, owner.name);
    // Old password dead, new password live, token spent.
    assert!(registry.login("frank@example.com", "frank-pass-1234").is_none());
    assert!(registry.login("frank@example.com", "new-frank-pass-9").is_some());
    assert!(registry.reset_password_with_token(&reset_token, "again-pass-1234").is_err());
    // Anti-enumeration: unknown email gets a dummy token, not an error.
    let (dummy, _) = registry.issue_password_reset("ghost@example.com").unwrap();
    assert!(registry.reset_password_with_token(&dummy, "whatever-pass-1").is_err());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn legacy_accounts_unaffected_by_verification() {
    let path = temp_path("legacy");
    let registry = Registry::open(&path).unwrap();
    // Admin-created account (no email, email_verified None): legacy-trusted.
    registry.create("doug", "legacy-pass-1234").unwrap();
    assert!(!registry.email_needs_verification("doug@example.com"));
    // Login by email only works for accounts WITH an email; the legacy
    // account has none, so email login fails cleanly (no panic, no lockout
    // of the master dashboard password path).
    assert!(registry.login("doug@example.com", "legacy-pass-1234").is_none());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn agent_code_verification_flow() {
    let path = temp_path("agent-code");
    let registry = Registry::open(&path).unwrap();
    // Signup returns token + 6-digit code.
    let (owner, token, code) = registry.signup("Agent.User@example.com", "agent-pass-123").unwrap();
    assert_eq!(code.len(), 6);
    assert!(code.chars().all(|c| c.is_ascii_digit()));
    // Malformed codes rejected without touching the attempt counter.
    assert!(registry.verify_email_code("agent.user@example.com", "12345").is_err());
    assert!(registry.verify_email_code("agent.user@example.com", "12345a").is_err());
    // Unknown email behaves like a bad code (anti-enumeration).
    assert!(registry.verify_email_code("ghost@example.com", code.as_str()).is_err());
    // Wrong code rejected; each wrong guess counts.
    assert!(registry.verify_email_code("agent.user@example.com", "000000").is_err());
    // Right code verifies, is one-shot, and login now works.
    let verified = registry.verify_email_code("agent.user@example.com", code.as_str()).unwrap();
    assert_eq!(verified.name, owner.name);
    assert_eq!(verified.email_verified, Some(true));
    assert!(registry.verify_email_code("agent.user@example.com", code.as_str()).is_err());
    assert!(registry.login("agent.user@example.com", "agent-pass-123").is_some());
    // The emailed LINK is still usable after code verification (one-shot).
    let by_link = registry.verify_email(&token).unwrap();
    assert_eq!(by_link.email_verified, Some(true));
    let _ = std::fs::remove_file(&path);
}

#[test]
fn agent_code_attempt_limit() {
    let path = temp_path("agent-attempts");
    let registry = Registry::open(&path).unwrap();
    let (_, _, code) = registry.signup("Brute@example.com", "brute-pass-123").unwrap();
    // Five wrong codes exhaust the attempt budget...
    for i in 0..5 {
        let wrong = format!("{:06}", (code.parse::<u32>().unwrap() + i + 1) % 1_000_000);
        assert!(registry.verify_email_code("brute@example.com", &wrong).is_err());
    }
    // ...so even the RIGHT code is now dead: request a new email instead.
    assert!(registry.verify_email_code("brute@example.com", &code).is_err());
    // A resend mints a fresh code and resets the counter.
    let (_, new_code, _) = registry.resend_verification("brute").unwrap();
    assert_ne!(new_code, code);
    assert!(registry.verify_email_code("brute@example.com", &new_code).is_ok());
    let _ = std::fs::remove_file(&path);
}
#[test]
fn a_second_device_does_not_sign_out_the_first() {
    let path = temp_path("two-devices");
    let registry = Registry::open(&path).unwrap();
    let (_, token, _) = registry.signup("gina@example.com", "gina-pass-1234").unwrap();
    registry.verify_email(&token).unwrap();
    let (_, laptop) = registry.login("gina@example.com", "gina-pass-1234").unwrap();
    let (_, phone) = registry.login("gina@example.com", "gina-pass-1234").unwrap();
    assert_eq!(registry.resolve_session(&laptop).map(|o| o.name).as_deref(), Some("gina"),
        "signing in on the phone must not end the laptop's session");
    assert_eq!(registry.resolve_session(&phone).map(|o| o.name).as_deref(), Some("gina"));
    // Sessions survive a restart.
    let reopened = Registry::open(&path).unwrap();
    assert!(reopened.resolve_session(&laptop).is_some());
    assert!(reopened.resolve_session(&phone).is_some());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_session_from_an_older_hub_still_signs_in() {
    // Older hubs stored one `session_hash` per owner. A hub upgraded in
    // place must keep that sign-in alive, and must write the list form back.
    let path = temp_path("legacy-session");
    let registry = Registry::open(&path).unwrap();
    let (_, token, _) = registry.signup("hank@example.com", "hank-pass-1234").unwrap();
    registry.verify_email(&token).unwrap();
    let (_, session) = registry.login("hank@example.com", "hank-pass-1234").unwrap();
    drop(registry);
    let mut data: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let record = data["hank"].as_object_mut().unwrap();
    let hash = record.remove("sessions").unwrap()[0].clone();
    record.insert("session_hash".into(), hash);
    std::fs::write(&path, data.to_string()).unwrap();

    let upgraded = Registry::open(&path).unwrap();
    assert_eq!(upgraded.resolve_session(&session).map(|o| o.name).as_deref(), Some("hank"));
    upgraded.login("hank@example.com", "hank-pass-1234").unwrap();
    let written = std::fs::read_to_string(&path).unwrap();
    assert!(!written.contains("session_hash"), "the old field is not written back");
    assert!(upgraded.resolve_session(&session).is_some(), "the old session survives a new sign-in");
    let _ = std::fs::remove_file(&path);
}

#[test]
fn sessions_are_capped_and_logout_ends_only_one() {
    let path = temp_path("session-cap");
    let registry = Registry::open(&path).unwrap();
    let (_, token, _) = registry.signup("iris@example.com", "iris-pass-1234").unwrap();
    registry.verify_email(&token).unwrap();
    let tokens: Vec<String> = (0..9)
        .map(|_| registry.login("iris@example.com", "iris-pass-1234").unwrap().1)
        .collect();
    assert!(registry.resolve_session(&tokens[0]).is_none(), "the ninth sign-in ends the oldest");
    assert!(tokens[1..].iter().all(|t| registry.resolve_session(t).is_some()));

    registry.end_session(&tokens[1]);
    assert!(registry.resolve_session(&tokens[1]).is_none());
    assert!(registry.resolve_session(&tokens[2]).is_some(), "other devices stay signed in");

    // A password reset still ends every session.
    registry.reset_password("iris", "iris-new-pass-1").unwrap();
    assert!(tokens[2..].iter().all(|t| registry.resolve_session(t).is_none()));
    let _ = std::fs::remove_file(&path);
}

#[test]
fn admin_created_owner_signs_in_with_the_email_given() {
    let path = temp_path("admin-email");
    let registry = Registry::open(&path).unwrap();
    let owner = registry.create_with_email("alice", "alice-pass-123", Some(" Alice@Example.com ")).unwrap();
    assert_eq!(owner.email.as_deref(), Some("alice@example.com"));
    assert!(registry.login("alice@example.com", "alice-pass-123").is_some());
    assert!(registry.create_with_email("alice2", "alice-pass-123", Some("alice@example.com")).is_err(),
        "two accounts cannot share an email");

    // An owner made without an email gets one through the admin reset.
    registry.create("bob", "bob-pass-1234").unwrap();
    assert!(registry.reset_password_with_email("bob", "bob-pass-5678", Some("alice@example.com")).is_err());
    registry.reset_password_with_email("bob", "bob-pass-5678", Some("bob@example.com")).unwrap();
    assert!(registry.login("bob@example.com", "bob-pass-5678").is_some());
    let _ = std::fs::remove_file(&path);
}

// The owner file is authoritative: a corrupt one (empty after a power cut,
// say) falls back to the copy kept by the previous write.
#[test]
fn a_corrupt_owner_file_opens_from_its_backup() {
    let path = temp_path("owners-backup");
    let backup = relay::persist::backup_path(&path);
    let _ = std::fs::remove_file(&backup);
    let registry = Registry::open(&path).unwrap();
    registry.create("alice", "first-strong-pass").unwrap();
    registry.create("bob", "second-strong-pass").unwrap();
    drop(registry);
    std::fs::write(&path, b"").unwrap();
    let reopened = Registry::open(&path).expect("the backup must be used");
    assert!(reopened.get("alice").is_some(), "the backup holds alice");
    assert!(reopened.get("bob").is_none(), "bob came after the backup");
    drop(reopened);

    std::fs::write(&path, b"{").unwrap();
    std::fs::write(&backup, b"{").unwrap();
    assert!(Registry::open(&path).is_err(), "with no good copy the registry must refuse to open");
    let _ = std::fs::remove_file(&path);
    let _ = std::fs::remove_file(&backup);
}

/// Runs `work` on another thread and counts the session checks this thread
/// gets through meanwhile. A check takes microseconds, so thousands fit in
/// one password hash; a hash that holds the registry lock lets almost none
/// through. A count, unlike the longest wait, does not trip when one file
/// sync is slow on a busy machine.
fn session_checks_during(registry: &Arc<Registry>, work: impl FnOnce(&Registry) + Send + 'static) -> usize {
    let worker_registry = registry.clone();
    let worker = std::thread::spawn(move || work(&worker_registry));
    let mut checks = 0;
    while !worker.is_finished() {
        registry.resolve_session("not-a-session");
        checks += 1;
    }
    worker.join().unwrap();
    checks
}

#[test]
fn password_hashing_does_not_hold_up_session_checks() {
    // ST-13: every request that checks a session cookie waits on the
    // registry lock. PBKDF2 must run with that lock released, or one
    // sign-in stalls the whole dashboard and worker registration with it.
    const ENOUGH: usize = 1_000;
    let path = temp_path("hash-outside-lock");
    let registry = Arc::new(Registry::open(&path).unwrap());
    registry.create_with_email("ivy", "ivy-password-1", Some("ivy@example.com")).unwrap();

    let checks = session_checks_during(&registry, |r| {
        for _ in 0..3 {
            r.login("ivy@example.com", "ivy-password-1").unwrap();
        }
    });
    assert!(checks >= ENOUGH, "only {checks} session checks got through during three sign-ins");

    let checks = session_checks_during(&registry, |r| {
        r.create_with_email("jo", "jo-password-12", Some("jo@example.com")).unwrap();
    });
    assert!(checks >= ENOUGH, "only {checks} session checks got through while an owner was created");

    let checks = session_checks_during(&registry, |r| {
        r.signup("kim@example.com", "kim-password-1").unwrap();
    });
    assert!(checks >= ENOUGH, "only {checks} session checks got through during a signup");

    let checks = session_checks_during(&registry, |r| {
        r.reset_password_with_email("ivy", "ivy-password-2", None).unwrap();
    });
    assert!(checks >= ENOUGH, "only {checks} session checks got through during an admin password reset");

    let (token, _) = registry.issue_password_reset("ivy@example.com").unwrap();
    let checks = session_checks_during(&registry, move |r| {
        r.reset_password_with_token(&token, "ivy-password-3").unwrap();
    });
    assert!(checks >= ENOUGH, "only {checks} session checks got through during a password reset");
    assert!(registry.login("ivy@example.com", "ivy-password-3").is_some());
    let _ = std::fs::remove_file(&path);
}

#[test]
fn a_legacy_hash_signs_in_and_is_upgraded() {
    // Records written before the `rounds` field were hashed at 600k rounds.
    // They must still sign in, and the first sign-in re-hashes them at the
    // current work factor.
    let path = temp_path("legacy-rounds");
    let registry = Registry::open(&path).unwrap();
    registry.create_with_email("lee", "lee-password-1", Some("lee@example.com")).unwrap();
    drop(registry);
    let mut data: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let record = data["lee"].as_object_mut().unwrap();
    let salt = record["salt"].as_str().unwrap().to_string();
    record.insert("digest".into(), pbkdf2_hex("lee-password-1", &salt, 600_000).into());
    record.remove("rounds");
    std::fs::write(&path, data.to_string()).unwrap();

    let registry = Registry::open(&path).unwrap();
    assert!(registry.login("lee@example.com", "wrong-password-1").is_none());
    assert!(registry.login("lee@example.com", "lee-password-1").is_some());
    let written: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(written["lee"]["upgraded_digest"], pbkdf2_hex("lee-password-1", &salt, 100_000),
        "the legacy hash is upgraded on sign-in");
    let registry = Registry::open(&path).unwrap();
    assert!(registry.login("lee@example.com", "wrong-password-1").is_none());
    assert!(registry.login("lee@example.com", "lee-password-1").is_some());
    let _ = std::fs::remove_file(&path);
}

fn pbkdf2_hex(password: &str, salt: &str, rounds: u32) -> String {
    let mut digest = [0u8; 32];
    pbkdf2::pbkdf2_hmac::<sha2::Sha256>(password.as_bytes(), salt.as_bytes(), rounds, &mut digest);
    hex::encode(digest)
}

#[test]
fn an_upgraded_legacy_record_still_signs_in_after_a_rollback() {
    // A hub built before the `rounds` field reads only `salt` and `digest`
    // and checks them at 600k rounds. Upgrading a legacy record on sign-in
    // must leave that pair intact, or rolling the hub back locks the
    // account out until its password is reset.
    let path = temp_path("legacy-rollback");
    let registry = Registry::open(&path).unwrap();
    registry.create_with_email("kim", "kim-password-1", Some("kim@example.com")).unwrap();
    drop(registry);
    let mut data: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    let record = data["kim"].as_object_mut().unwrap();
    let salt = record["salt"].as_str().unwrap().to_string();
    let legacy = pbkdf2_hex("kim-password-1", &salt, 600_000);
    record.insert("digest".into(), legacy.clone().into());
    record.remove("rounds");
    std::fs::write(&path, data.to_string()).unwrap();

    assert!(Registry::open(&path).unwrap().login("kim@example.com", "kim-password-1").is_some());
    let written: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert_eq!(written["kim"]["salt"], salt.as_str(), "the older hub needs the same salt");
    assert_eq!(written["kim"]["digest"], legacy.as_str(), "the older hub checks this digest at 600k rounds");
    assert!(written["kim"].get("rounds").is_none(), "the digest is still the 600k one");

    // A password reset replaces both digests: the old password stops working.
    let registry = Registry::open(&path).unwrap();
    registry.reset_password("kim", "kim-password-2").unwrap();
    let written: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
    assert!(written["kim"].get("upgraded_digest").is_none());
    assert!(registry.login("kim@example.com", "kim-password-1").is_none());
    assert!(registry.login("kim@example.com", "kim-password-2").is_some());
    let _ = std::fs::remove_file(&path);
}
