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