use crate::config::Config;
use lettre::message::header::ContentType;
use lettre::transport::smtp::authentication::Credentials;
use lettre::{Message, SmtpTransport, Transport};
use rusqlite::{params, Connection};
use std::time::Duration;

pub enum Flush {
    Done,
    Failed,
}

pub fn send_html(cfg: &Config, subject: &str, html: &str) -> Result<(), String> {
    let (Some(user), Some(pass), Some(to)) = (&cfg.smtp_user, &cfg.smtp_pass, &cfg.mail_to) else {
        return Err("SMTP not configured (need SMTP_USER, SMTP_PASS)".into());
    };
    let from = cfg.mail_from.clone().unwrap_or_else(|| user.clone());

    let email = Message::builder()
        .from(from.parse().map_err(|e| format!("bad MAIL_FROM: {e}"))?)
        .to(to.parse().map_err(|e| format!("bad MAIL_TO: {e}"))?)
        .subject(subject)
        .header(ContentType::TEXT_HTML)
        .body(html.to_string())
        .map_err(|e| e.to_string())?;

    let mailer = SmtpTransport::relay(&cfg.smtp_host)
        .map_err(|e| e.to_string())?
        .credentials(Credentials::new(user.clone(), pass.clone()))
        .timeout(Some(Duration::from_secs(30)))
        .build();

    mailer.send(&email).map(|_| ()).map_err(|e| e.to_string())
}

fn pending(conn: &Connection) -> rusqlite::Result<Vec<(i64, String, String)>> {
    let mut st = conn.prepare("SELECT id,subject,body FROM outbox WHERE sent_ts IS NULL ORDER BY id")?;
    let rows = st
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

/// Try to send everything queued. Stops at the first failure (probably no network).
pub fn flush_outbox(conn: &Connection, cfg: &Config) -> Flush {
    let rows = match pending(conn) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("[pulse] outbox read failed: {e}");
            return Flush::Failed;
        }
    };
    for (id, subject, body) in rows {
        match send_html(cfg, &subject, &body) {
            Ok(()) => {
                let now = chrono::Utc::now().timestamp();
                let _ = conn.execute("UPDATE outbox SET sent_ts=?1 WHERE id=?2", params![now, id]);
                eprintln!("[pulse] sent: {subject}");
            }
            Err(e) => {
                let _ = conn.execute(
                    "UPDATE outbox SET attempts=attempts+1, last_error=?1 WHERE id=?2",
                    params![e, id],
                );
                eprintln!("[pulse] send failed (will retry): {e}");
                return Flush::Failed;
            }
        }
    }
    Flush::Done
}
