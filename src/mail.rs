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
    /// Build from environment. Returns None when the SMTP credentials are
    /// not configured (mail features degrade to no-ops).
    pub fn from_env() -> Option<Self> {
        let user = std::env::var("RELAY_SMTP_USER").ok().filter(|v| !v.trim().is_empty())?;
        let password = std::env::var("RELAY_SMTP_PASSWORD").ok().filter(|v| !v.trim().is_empty())?;
        let from = std::env::var("RELAY_MAIL_FROM")
            .unwrap_or_else(|_| "noreply@openmytoken.com".to_string());
        let from = from.parse::<Mailbox>().ok()?;
        let public_url = std::env::var("RELAY_PUBLIC_URL")
            .unwrap_or_else(|_| "https://openmytoken.com".to_string());
        Some(Self { from, credentials: Credentials::new(user, password), public_url })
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