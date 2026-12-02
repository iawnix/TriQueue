use crate::model::{Notification, Task};
use crate::store::Store;
use anyhow::{Context, Result, bail};
use lettre::message::{Mailbox, header::ContentType};
use lettre::transport::smtp::authentication::Credentials;
use lettre::{Address, AsyncSmtpTransport, AsyncTransport, Message, Tokio1Executor};
use std::collections::{HashMap, VecDeque};
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

pub const MAX_NOTIFICATION_ATTEMPTS: u32 = 5;
const RETRY_BACKOFF_SECONDS: [u64; 4] = [30, 120, 600, 1800];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SmtpTlsMode {
    StartTls,
    Smtps,
    None,
}

#[derive(Debug, Clone)]
pub struct SmtpConfig {
    pub host: String,
    pub port: u16,
    pub tls: SmtpTlsMode,
    pub username: Option<String>,
    pub password: Option<String>,
    pub from: String,
    pub admin_emails: Vec<String>,
    pub allowed_domains: Vec<String>,
    pub max_per_recipient_per_minute: usize,
}

impl SmtpConfig {
    pub fn from_env() -> Result<Option<Self>> {
        let host = std::env::var("TRI_SMTP_HOST")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());
        let Some(host) = host else {
            return Ok(None);
        };
        let tls = match std::env::var("TRI_SMTP_TLS")
            .unwrap_or_else(|_| "starttls".into())
            .trim()
            .to_ascii_lowercase()
            .as_str()
        {
            "" | "starttls" => SmtpTlsMode::StartTls,
            "smtps" | "tls" | "implicit" => SmtpTlsMode::Smtps,
            "none" | "plain" => SmtpTlsMode::None,
            other => {
                bail!("invalid TRI_SMTP_TLS value {other:?}; expected starttls, smtps, or none")
            }
        };
        let default_port = match tls {
            SmtpTlsMode::StartTls => 587,
            SmtpTlsMode::Smtps => 465,
            SmtpTlsMode::None => 25,
        };
        let port = match std::env::var("TRI_SMTP_PORT") {
            Ok(raw) if !raw.trim().is_empty() => {
                raw.trim().parse::<u16>().context("invalid TRI_SMTP_PORT")?
            }
            _ => default_port,
        };
        let username = std::env::var("TRI_SMTP_USER")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty());
        let password = std::env::var("TRI_SMTP_PASS")
            .ok()
            .filter(|v| !v.is_empty());
        let from = std::env::var("TRI_SMTP_FROM")
            .ok()
            .map(|v| v.trim().to_owned())
            .filter(|v| !v.is_empty())
            .or_else(|| username.clone())
            .context("TRI_SMTP_FROM (or TRI_SMTP_USER) is required when TRI_SMTP_HOST is set")?;
        let _ =
            Mailbox::from_str(&from).with_context(|| format!("invalid TRI_SMTP_FROM {from:?}"))?;
        let allowed_domains = allowed_domains_from_env();
        let mut admin_emails = Vec::new();
        if let Ok(raw) = std::env::var("TRI_ADMIN_EMAILS") {
            for part in raw.split(',') {
                let trimmed = part.trim();
                if !trimmed.is_empty() {
                    admin_emails.push(validate_email(trimmed, &allowed_domains)?);
                }
            }
        }
        let max_per_recipient_per_minute = std::env::var("TRI_MAIL_RATE_LIMIT")
            .ok()
            .and_then(|v| v.trim().parse::<usize>().ok())
            .filter(|&n| n > 0)
            .unwrap_or(20);
        Ok(Some(Self {
            host,
            port,
            tls,
            username,
            password,
            from,
            admin_emails,
            allowed_domains,
            max_per_recipient_per_minute,
        }))
    }
}

pub fn allowed_domains_from_env() -> Vec<String> {
    std::env::var("TRI_MAIL_ALLOWED_DOMAINS")
        .ok()
        .map(|raw| {
            raw.split(',')
                .map(|part| part.trim().trim_start_matches('@').to_ascii_lowercase())
                .filter(|part| !part.is_empty())
                .collect()
        })
        .unwrap_or_default()
}

pub fn validate_email(raw: &str, allowed_domains: &[String]) -> Result<String> {
    let trimmed = raw.trim();
    crate::api_ensure!(
        !trimmed.is_empty(),
        invalid_request,
        "email must not be empty"
    );
    crate::api_ensure!(
        !trimmed.bytes().any(|b| b < 0x20 || b == 0x7f),
        invalid_request,
        "email contains invalid control characters"
    );
    let address = Address::from_str(trimmed).map_err(|error| {
        crate::protocol::ApiError::invalid_request(format!("invalid email {trimmed:?}: {error}"))
    })?;
    if !allowed_domains.is_empty() {
        let domain = address.domain().to_ascii_lowercase();
        crate::api_ensure!(
            allowed_domains.iter().any(|allowed| allowed == &domain),
            invalid_request,
            "email domain {domain:?} is not in TRI_MAIL_ALLOWED_DOMAINS"
        );
    }
    Ok(address.to_string())
}

pub fn sanitize_header(value: &str) -> String {
    let cleaned: String = value
        .chars()
        .map(|c| {
            if c.is_control() || c == '\r' || c == '\n' {
                ' '
            } else {
                c
            }
        })
        .collect();
    let collapsed = cleaned.split_whitespace().collect::<Vec<_>>().join(" ");
    collapsed.chars().take(180).collect()
}

pub fn retry_delay_seconds(attempts: u32) -> u64 {
    let index = attempts.saturating_sub(1) as usize;
    RETRY_BACKOFF_SECONDS
        .get(index)
        .copied()
        .unwrap_or(*RETRY_BACKOFF_SECONDS.last().unwrap())
}

pub fn format_task_email(task: &Task, event_kind: &str) -> (String, String) {
    let label = match event_kind {
        "begin" => "STARTED",
        "end" => "DONE",
        "cancel" => "CANCELLED",
        "fail" => match task.state {
            crate::model::TaskState::TimedOut => "TIMED OUT",
            crate::model::TaskState::Lost => "LOST",
            crate::model::TaskState::Blocked => "BLOCKED",
            _ => "FAILED",
        },
        other => other,
    };
    let node = task.node.as_deref().unwrap_or("--");
    let elapsed = crate::format_elapsed(task.started_at.as_deref(), task.finished_at.as_deref());
    let name = sanitize_header(&task.spec.name);
    let subject = sanitize_header(&format!(
        "[TriQueue] Task #{} ({name}) {label} on {node} ({elapsed})",
        task.id
    ));
    let mut lines = vec![
        format!("Task ID:     {}", task.id),
        format!("Name:        {}", task.spec.name),
        format!("Owner:       {}", task.owner.as_deref().unwrap_or("--")),
        format!("Event:       {event_kind}"),
        format!("State:       {}", task.state),
        format!("Attempt:     {}", task.attempt),
        format!("Node:        {node}"),
        format!(
            "Resources:   {} CPU ({}), {} GPU ({}), {}",
            task.spec.requested_cpu,
            task.assigned_cpus.as_deref().unwrap_or("--"),
            task.spec.requested_gpus,
            task.assigned_gpus.as_deref().unwrap_or("--"),
            crate::output::format_bytes(task.spec.requested_mem_bytes)
        ),
        format!("Elapsed:     {elapsed}"),
    ];
    if let Some(code) = task.exit_code {
        lines.push(format!("Exit Code:   {code}"));
    }
    if let Some(reason) = &task.completion_reason {
        lines.push(format!("Reason:      {reason}"));
    }
    if let Some(error) = &task.error {
        lines.push(format!("Error:       {error}"));
    }
    lines.push(format!(
        "Command:     {}",
        crate::command_to_string(&task.spec.command)
    ));
    lines.push(format!("Stdout Log:  {}", task.stdout_path));
    lines.push(format!("Stderr Log:  {}", task.stderr_path));
    (subject, lines.join("\n") + "\n")
}

pub fn format_quarantine_email(task: &Task) -> (String, String) {
    let node = task.node.as_deref().unwrap_or("unknown");
    let subject = sanitize_header(&format!(
        "[TriQueue ALERT] Node {node} quarantined (Task #{} lease expired)",
        task.id
    ));
    let body = format!(
        "TriQueue detected an expired task lease and quarantined node {node}.\n\n\
         Task ID:     {}\n\
         Name:        {}\n\
         Owner:       {}\n\
         Attempt:     {}\n\
         State:       {}\n\
         Node:        {node}\n\
         CPUs:        {}\n\
         GPUs:        {}\n\
         Memory:      {}\n\n\
         Resources remain reserved and {node} will not receive new tasks until the\n\
         node reconnects with a matching heartbeat/completion or an administrator\n\
         confirms the execution has stopped:\n\n\
           tri admin confirm-stopped {} --attempt {} --reason \"<verification details>\"\n",
        task.id,
        task.spec.name,
        task.owner.as_deref().unwrap_or("--"),
        task.attempt,
        task.state,
        task.assigned_cpus.as_deref().unwrap_or("--"),
        task.assigned_gpus.as_deref().unwrap_or("--"),
        crate::output::format_bytes(task.spec.requested_mem_bytes),
        task.id,
        task.attempt
    );
    (subject, body)
}

pub struct Mailer {
    config: SmtpConfig,
    transport: AsyncSmtpTransport<Tokio1Executor>,
}

impl Mailer {
    pub fn new(config: SmtpConfig) -> Result<Self> {
        let mut builder = match config.tls {
            SmtpTlsMode::StartTls => {
                AsyncSmtpTransport::<Tokio1Executor>::starttls_relay(&config.host)
                    .with_context(|| format!("configuring STARTTLS relay {}", config.host))?
            }
            SmtpTlsMode::Smtps => AsyncSmtpTransport::<Tokio1Executor>::relay(&config.host)
                .with_context(|| format!("configuring SMTPS relay {}", config.host))?,
            SmtpTlsMode::None => {
                AsyncSmtpTransport::<Tokio1Executor>::builder_dangerous(&config.host)
            }
        };
        builder = builder
            .port(config.port)
            .timeout(Some(Duration::from_secs(15)));
        if let Some(username) = &config.username {
            builder = builder.credentials(Credentials::new(
                username.clone(),
                config.password.clone().unwrap_or_default(),
            ));
        }
        Ok(Self {
            config,
            transport: builder.build(),
        })
    }

    pub fn config(&self) -> &SmtpConfig {
        &self.config
    }

    pub async fn send(&self, recipient: &str, subject: &str, body: &str) -> Result<()> {
        let from = Mailbox::from_str(&self.config.from)
            .with_context(|| format!("invalid From mailbox {:?}", self.config.from))?;
        let to = Mailbox::from_str(recipient)
            .with_context(|| format!("invalid recipient mailbox {recipient:?}"))?;
        let message = Message::builder()
            .from(from)
            .to(to)
            .subject(sanitize_header(subject))
            .header(ContentType::TEXT_PLAIN)
            .body(body.to_owned())
            .context("building email message")?;
        self.transport
            .send(message)
            .await
            .with_context(|| format!("sending email to {recipient} via {}", self.config.host))?;
        Ok(())
    }
}

#[derive(Default)]
pub struct RateLimiter {
    sent_at: HashMap<String, VecDeque<u64>>,
}

impl RateLimiter {
    pub fn allow(&mut self, recipient: &str, now: u64, max_per_minute: usize) -> bool {
        let history = self.sent_at.entry(recipient.to_owned()).or_default();
        while history
            .front()
            .is_some_and(|&ts| now.saturating_sub(ts) >= 60)
        {
            history.pop_front();
        }
        if history.len() >= max_per_minute {
            return false;
        }
        history.push_back(now);
        true
    }
}

pub async fn process_due_batch<F, Fut>(
    store: &Store,
    now: u64,
    max_per_recipient_per_minute: usize,
    rate_limiter: &mut RateLimiter,
    mut send_fn: F,
) -> Result<usize>
where
    F: FnMut(&Notification) -> Fut,
    Fut: std::future::Future<Output = Result<()>>,
{
    let due = store.due_notifications(now, 10)?;
    let mut processed = 0usize;
    for notif in due {
        if !rate_limiter.allow(&notif.recipient, now, max_per_recipient_per_minute) {
            store.defer_notification(notif.id, now + 60)?;
            continue;
        }
        match send_fn(&notif).await {
            Ok(()) => {
                store.mark_notification_sent(notif.id, now)?;
            }
            Err(error) => {
                let next_attempts = notif.attempts.saturating_add(1);
                let next_retry = now + retry_delay_seconds(next_attempts);
                store.mark_notification_failure(
                    notif.id,
                    next_attempts,
                    next_retry,
                    &error.to_string(),
                )?;
                tracing::warn!(
                    notification = notif.id,
                    recipient = %notif.recipient,
                    attempt = next_attempts,
                    %error,
                    "email delivery failed"
                );
            }
        }
        processed += 1;
    }
    Ok(processed)
}

pub async fn run_outbox_worker(store: Arc<Store>, mailer: Arc<Mailer>) {
    let mut interval = tokio::time::interval(Duration::from_secs(2));
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut rate_limiter = RateLimiter::default();
    let max_rate = mailer.config().max_per_recipient_per_minute;
    loop {
        interval.tick().await;
        let now = crate::now_seconds();
        if let Err(error) = process_due_batch(&store, now, max_rate, &mut rate_limiter, |notif| {
            let mailer = mailer.clone();
            let recipient = notif.recipient.clone();
            let subject = notif.subject.clone();
            let body = notif.body.clone();
            async move { mailer.send(&recipient, &subject, &body).await }
        })
        .await
        {
            tracing::warn!(%error, "notification outbox worker iteration failed");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_emails_and_sanitizes_headers() {
        assert_eq!(
            validate_email("alice@lab.edu", &["lab.edu".into()]).unwrap(),
            "alice@lab.edu"
        );
        assert!(validate_email("alice@evil.com", &["lab.edu".into()]).is_err());
        assert!(validate_email("alice@lab.edu\r\nBcc: victim@lab.edu", &[]).is_err());
        assert!(validate_email("not-an-email", &[]).is_err());
        assert_eq!(sanitize_header("job\r\nBcc: x\tname"), "job Bcc: x name");
    }

    #[test]
    fn rate_limiter_enforces_per_minute_quota() {
        let mut limiter = RateLimiter::default();
        assert!(limiter.allow("a@lab.edu", 100, 2));
        assert!(limiter.allow("a@lab.edu", 110, 2));
        assert!(!limiter.allow("a@lab.edu", 120, 2));
        assert!(limiter.allow("b@lab.edu", 120, 2));
        assert!(limiter.allow("a@lab.edu", 160, 2));
    }
}
