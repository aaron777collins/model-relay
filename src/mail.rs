//! Transactional email for OpenMyToken: verification links and password
//! resets. Sends via SMTP through Resend (smtp.resend.com:587 STARTTLS).
//! Config comes from env (RELAY_SMTP_USER / RELAY_SMTP_PASSWORD /
//! RELAY_MAIL_FROM / RELAY_PUBLIC_URL); when the SMTP credentials are unset,
//! mail sending is disabled and callers degrade gracefully (signup still
//! works, links just don't arrive).

use lettre::message::Mailbox;
use lettre::transport::smtp::authentication::Credentials;
use lettre::transport::smtp::client::Tls;
use lettre::{Message, SmtpTransport, Transport};

/// Everything needed to send mail.
#[derive(Clone)]
pub struct Mailer {
    from: Mailbox,
    credentials: Credentials,
    public_url: String,
}

impl Mailer {
    /// Build from the process environment. See [`Mailer::from_vars`].
    pub fn from_env() -> Result<Option<Self>, String> {
        Self::from_vars(|name| std::env::var(name).ok())
    }

    /// Build from settings looked up by name. Ok(None) means mail is off
    /// because the SMTP user or password is blank, and mail features then
    /// degrade to no-ops. Err means a setting is present but unusable, and
    /// says which one.
    pub fn from_vars(get: impl Fn(&str) -> Option<String>) -> Result<Option<Self>, String> {
        let set = |name: &str| get(name).filter(|value| !value.trim().is_empty());
        let (Some(user), Some(password)) = (set("RELAY_SMTP_USER"), set("RELAY_SMTP_PASSWORD")) else {
            return Ok(None);
        };
        let from = set("RELAY_MAIL_FROM").unwrap_or_else(|| "noreply@openmytoken.com".to_string());
        let from = from
            .parse::<Mailbox>()
            .map_err(|err| format!("RELAY_MAIL_FROM {from:?} is not a valid address: {err}"))?;
        let public_url = set("RELAY_PUBLIC_URL").unwrap_or_else(|| "https://openmytoken.com".to_string());
        Ok(Some(Self { from, credentials: Credentials::new(user, password), public_url }))
    }

    /// Base URL for email links (no trailing slash).
    pub fn public_url(&self) -> &str {
        self.public_url.trim_end_matches('/')
    }

    async fn send(&self, to: &str, subject: &str, text: &str) -> Result<(), String> {
        let to: Mailbox = to.parse().map_err(|e| format!("bad recipient: {e}"))?;
        let email = Message::builder()
            .from(self.from.clone())
            .to(to)
            .subject(subject)
            .body(text.to_string())
            .map_err(|e| format!("build: {e}"))?;
        let transport = SmtpTransport::builder_dangerous("smtp.resend.com")
            .port(587)
            // Resend's SMTP endpoint REQUIRES STARTTLS before auth; without
            // this the server rejects with 538 "Must issue a STARTTLS first".
            .tls(Tls::Required(lettre::transport::smtp::client::TlsParameters::new_rustls(
                "smtp.resend.com".to_string()).expect("valid hostname")))
            .credentials(self.credentials.clone())
            .build();
        // lettre's send is blocking; run it on a blocking task so a slow
        // SMTP server never stalls the request handler.
        let transport = transport.clone();
        tokio::task::spawn_blocking(move || transport.send(&email))
            .await
            .map_err(|e| format!("task: {e}"))?
            .map_err(|e| format!("send: {e}"))?;
        Ok(())
    }

    /// Email a verification link + 6-digit code.
    pub async fn send_verification(&self, to: &str, _name: &str, link: &str, code: &str) -> Result<(), String> {
        let text = format!(
            "Welcome to OpenMyToken!\n\nConfirm your email address to activate your account:\n\n{link}\n\nYour verification code (valid 1 hour, in case you are signing up through an AI agent): {code}\n\n             This link expires in 24 hours. If you did not create an OpenMyToken account, you can ignore this email.\n"
        );
        self.send(to, "Verify your OpenMyToken email", &text).await
    }

    /// Email a password-reset link.
    pub async fn send_password_reset(&self, to: &str, link: &str) -> Result<(), String> {
        let text = format!(
            "You (or someone) asked to reset your OpenMyToken password.\n\nSet a new password here:\n\n{link}\n\n\\\n             This link expires in 24 hours. If you did not request this, you can ignore this email — your password stays unchanged.\n"
        );
        self.send(to, "Reset your OpenMyToken password", &text).await
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let map: HashMap<String, String> =
            pairs.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect();
        move |name| map.get(name).cloned()
    }

    #[test]
    fn mail_is_off_without_credentials() {
        assert!(Mailer::from_vars(vars(&[])).unwrap().is_none());
        let only_user = vars(&[("RELAY_SMTP_USER", "resend")]);
        assert!(Mailer::from_vars(only_user).unwrap().is_none());
    }

    #[test]
    fn valid_settings_turn_mail_on() {
        let mailer = Mailer::from_vars(vars(&[
            ("RELAY_SMTP_USER", "resend"),
            ("RELAY_SMTP_PASSWORD", "secret"),
            ("RELAY_MAIL_FROM", "Relay <noreply@example.org>"),
        ]))
        .unwrap()
        .expect("mail on");
        assert_eq!(mailer.from.email.to_string(), "noreply@example.org");
    }

    #[test]
    fn bad_from_address_is_reported_not_treated_as_missing_credentials() {
        let err = Mailer::from_vars(vars(&[
            ("RELAY_SMTP_USER", "resend"),
            ("RELAY_SMTP_PASSWORD", "secret"),
            ("RELAY_MAIL_FROM", "not an email"),
        ]))
        .err()
        .expect("a bad RELAY_MAIL_FROM is an error");
        assert!(err.contains("RELAY_MAIL_FROM"), "{err}");
        assert!(err.contains("not an email"), "{err}");
    }
}
