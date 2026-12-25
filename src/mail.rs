//! Transactional email for OpenMyToken: verification links and password
//! resets, sent over SMTP. The default server is Resend
//! (smtp.resend.com:587, STARTTLS); RELAY_SMTP_HOST and RELAY_SMTP_PORT
//! point it elsewhere, and port 465 uses implicit TLS. Credentials come from
//! RELAY_SMTP_USER / RELAY_SMTP_PASSWORD and the sender from RELAY_MAIL_FROM.
//! When the credentials are unset, mail sending is disabled and callers
//! degrade gracefully (signup still works, links just don't arrive).

use lettre::message::Mailbox;
use lettre::transport::smtp::authentication::Credentials;
use lettre::transport::smtp::client::{Tls, TlsParameters};
use lettre::{Message, SmtpTransport, Transport};

/// Everything needed to send mail.
#[derive(Clone)]
pub struct Mailer {
    from: Mailbox,
    host: String,
    port: u16,
    transport: SmtpTransport,
}

const DEFAULT_SMTP_HOST: &str = "smtp.resend.com";
const DEFAULT_SMTP_PORT: u16 = 587;
/// The port where SMTP servers expect TLS from the first byte.
const IMPLICIT_TLS_PORT: u16 = 465;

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
        let host = set("RELAY_SMTP_HOST")
            .map(|host| host.trim().to_string())
            .unwrap_or_else(|| DEFAULT_SMTP_HOST.to_string());
        let port = match set("RELAY_SMTP_PORT") {
            None => DEFAULT_SMTP_PORT,
            Some(raw) => raw.trim().parse::<u16>().ok().filter(|port| *port != 0).ok_or_else(|| {
                format!("RELAY_SMTP_PORT {raw:?} is not a port number (1 to 65535)")
            })?,
        };
        let tls = TlsParameters::new_rustls(host.clone())
            .map_err(|err| format!("RELAY_SMTP_HOST {host:?} is not a valid host name: {err}"))?;
        // Resend's SMTP endpoint REQUIRES STARTTLS before auth; without it
        // the server rejects with 538 "Must issue a STARTTLS first".
        let tls = if port == IMPLICIT_TLS_PORT { Tls::Wrapper(tls) } else { Tls::Required(tls) };
        let transport = SmtpTransport::builder_dangerous(&host)
            .port(port)
            .tls(tls)
            .credentials(Credentials::new(user, password))
            .build();
        Ok(Some(Self { from, host, port, transport }))
    }

    /// The SMTP server mail goes to, as host:port, for the startup log.
    pub fn server(&self) -> String {
        format!("{}:{}", self.host, self.port)
    }

    async fn send(&self, to: &str, subject: &str, text: &str) -> Result<(), String> {
        let to: Mailbox = to.parse().map_err(|e| format!("bad recipient: {e}"))?;
        let email = Message::builder()
            .from(self.from.clone())
            .to(to)
            .subject(subject)
            .body(text.to_string())
            .map_err(|e| format!("build: {e}"))?;
        // lettre's send is blocking; run it on a blocking task so a slow
        // SMTP server never stalls the request handler.
        let transport = self.transport.clone();
        tokio::task::spawn_blocking(move || transport.send(&email))
            .await
            .map_err(|e| format!("task: {e}"))?
            .map_err(|e| format!("send: {e}"))?;
        Ok(())
    }

    /// Email a verification link + 6-digit code.
    pub async fn send_verification(&self, to: &str, _name: &str, link: &str, code: &str) -> Result<(), String> {
        self.send(to, "Verify your OpenMyToken email", &verification_body(link, code)).await
    }

    /// Email a password-reset link.
    pub async fn send_password_reset(&self, to: &str, link: &str) -> Result<(), String> {
        self.send(to, "Reset your OpenMyToken password", &reset_body(link)).await
    }
}

/// The plain-text body of the verification email.
fn verification_body(link: &str, code: &str) -> String {
    format!(
        concat!(
            "Welcome to OpenMyToken!\n\n",
            "Confirm your email address to activate your account:\n\n",
            "{link}\n\n",
            "Your verification code (valid 1 hour, in case you are signing up through an AI agent): {code}\n\n",
            "This link expires in 24 hours. If you did not create an OpenMyToken account, you can ignore this email.\n",
        ),
        link = link,
        code = code,
    )
}

/// The plain-text body of the password-reset email.
fn reset_body(link: &str) -> String {
    format!(
        concat!(
            "You (or someone) asked to reset your OpenMyToken password.\n\n",
            "Set a new password here:\n\n",
            "{link}\n\n",
            "This link expires in 24 hours. If you did not request this, you can ignore this email ",
            "and your password stays unchanged.\n",
        ),
        link = link,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn vars(pairs: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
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
        let mailer = Mailer::from_vars(with_creds(&[("RELAY_MAIL_FROM", "Relay <noreply@example.org>")]))
        .unwrap()
        .expect("mail on");
        assert_eq!(mailer.from.email.to_string(), "noreply@example.org");
    }

    /// Valid SMTP credentials plus `extra`.
    fn with_creds(extra: &[(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        let mut pairs = vec![("RELAY_SMTP_USER", "resend"), ("RELAY_SMTP_PASSWORD", "secret")];
        pairs.extend_from_slice(extra);
        vars(&pairs)
    }

    #[test]
    fn smtp_host_and_port_default_to_resend() {
        let mailer = Mailer::from_vars(with_creds(&[])).unwrap().expect("mail on");
        assert_eq!((mailer.host.as_str(), mailer.port), ("smtp.resend.com", 587));
    }

    #[test]
    fn smtp_host_and_port_can_be_set() {
        let mailer = Mailer::from_vars(with_creds(&[
            ("RELAY_SMTP_HOST", " mail.example.org "),
            ("RELAY_SMTP_PORT", "2525"),
        ]))
        .unwrap()
        .expect("mail on");
        assert_eq!((mailer.host.as_str(), mailer.port), ("mail.example.org", 2525));
    }

    #[test]
    fn bad_smtp_port_is_reported() {
        for port in ["smtp", "0", "70000"] {
            let err = Mailer::from_vars(with_creds(&[("RELAY_SMTP_PORT", port)]))
                .err()
                .expect("a bad port is an error");
            assert!(err.contains("RELAY_SMTP_PORT"), "{err}");
        }
    }

    #[test]
    fn bad_from_address_is_reported_not_treated_as_missing_credentials() {
        let err = Mailer::from_vars(with_creds(&[("RELAY_MAIL_FROM", "not an email")]))
        .err()
        .expect("a bad RELAY_MAIL_FROM is an error");
        assert!(err.contains("RELAY_MAIL_FROM"), "{err}");
        assert!(err.contains("not an email"), "{err}");
    }

    /// Checks a plain-text email body: no stray backslash line, no line
    /// indented by leftover source whitespace, and the expiry note in its
    /// own paragraph.
    fn assert_clean_body(body: &str, expiry: &str) {
        for line in body.lines() {
            assert_ne!(line.trim(), "\\", "stray backslash line in:\n{body}");
            assert!(!line.starts_with(' '), "indented line {line:?} in:\n{body}");
        }
        assert!(body.contains(&format!("\n\n{expiry}")), "expiry note not in its own paragraph:\n{body}");
    }

    #[test]
    fn verification_body_is_clean_text() {
        let body = verification_body("https://example.org/verify?t=abc", "123456");
        assert!(body.contains("\n\nhttps://example.org/verify?t=abc\n\n"), "{body}");
        assert!(body.contains("123456"), "{body}");
        assert_clean_body(&body, "This link expires in 24 hours.");
    }

    #[test]
    fn reset_body_is_clean_text() {
        let body = reset_body("https://example.org/reset?t=abc");
        assert!(body.contains("\n\nhttps://example.org/reset?t=abc\n\n"), "{body}");
        assert_clean_body(&body, "This link expires in 24 hours.");
        assert!(!body.contains('\u{2014}'), "no em dashes in mail text:\n{body}");
    }
}
