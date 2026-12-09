use crate::{db, sys};
use rusqlite::{params, Connection};
use std::process::Command;

/// Called once at startup. If the last run never wrote its clean-shutdown flag,
/// something killed us: either the whole machine died, or just this daemon.
pub fn check_previous_run(conn: &Connection) {
    // None = first ever run, "1" = stopped cleanly
    if db::meta_get(conn, "clean_shutdown").as_deref() != Some("0") {
        return;
    }
    let prev_boot = db::meta_get(conn, "boot_id");
    let rebooted = prev_boot.as_deref() != Some(sys::boot_id().as_str());

    let last_ts = conn
        .query_row("SELECT MAX(ts) FROM samples", [], |r| r.get::<_, Option<i64>>(0))
        .ok()
        .flatten();
    let ts = last_ts.unwrap_or_else(|| chrono::Utc::now().timestamp());

    let mut detail = String::new();
    if let Some(t) = last_ts {
        let last = conn.query_row(
            "SELECT cpu,mem_pct,swap_pct,temp FROM samples WHERE ts=?1",
            params![t],
            |r| {
                Ok((
                    r.get::<_, f64>(0)?,
                    r.get::<_, f64>(1)?,
                    r.get::<_, f64>(2)?,
                    r.get::<_, Option<f64>>(3)?,
                ))
            },
        );
        if let Ok((cpu, mem, swap, temp)) = last {
            detail.push_str(&format!(
                "Last sample before it stopped: CPU {cpu:.0}%, RAM {mem:.0}%, swap {swap:.0}%"
            ));
            if let Some(tc) = temp {
                detail.push_str(&format!(", hottest sensor {tc:.0}°C"));
            }
            detail.push('\n');
        }
        if let Ok(mut st) = conn.prepare("SELECT name,cpu,rss_kb FROM top_procs WHERE ts=?1 ORDER BY cpu DESC") {
            if let Ok(rows) = st.query_map(params![t], |r| {
                Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?, r.get::<_, i64>(2)?))
            }) {
                let parts: Vec<String> = rows
                    .flatten()
                    .map(|(n, c, r)| format!("{n} {c:.0}% / {} MB", r / 1024))
                    .collect();
                if !parts.is_empty() {
                    detail.push_str(&format!("Busiest then: {}\n", parts.join("; ")));
                }
            }
        }
    }

    let kind;
    if rebooted {
        kind = "system_crash";
        detail.push_str(
            "The machine went down without a clean shutdown (freeze, kernel panic, power loss or hard reset).\n",
        );
        let errs = journal(&["-b", "-1", "-p", "err", "-n", "25", "--no-pager", "-q"]);
        if !errs.trim().is_empty() {
            detail.push_str("\nErrors logged during the previous boot:\n");
            detail.push_str(&errs);
        } else {
            detail.push_str(
                "\n(No previous-boot journal found. Make it persistent: sudo mkdir -p /var/log/journal && sudo systemctl restart systemd-journald)\n",
            );
        }
        let sus = suspicious(&journal(&["-k", "-b", "-1", "--no-pager", "-q"]));
        if !sus.is_empty() {
            detail.push_str("\nSuspicious kernel lines (OOM / throttling / hardware):\n");
            detail.push_str(&sus.join("\n"));
            detail.push('\n');
        }
    } else {
        kind = "daemon_crash";
        detail.push_str("pulse exited uncleanly (killed or crashed) and was restarted. The machine itself stayed up.\n");
    }

    let _ = db::insert_event(conn, ts, kind, &detail);
    eprintln!("[pulse] recorded event: {kind}");
}

fn journal(args: &[&str]) -> String {
    match Command::new("journalctl").args(args).output() {
        Ok(o) => String::from_utf8_lossy(&o.stdout).into_owned(),
        Err(e) => format!("(journalctl unavailable: {e})"),
    }
}

fn suspicious(log: &str) -> Vec<String> {
    const NEEDLES: [&str; 8] = [
        "out of memory",
        "oom-kill",
        "killed process",
        "throttl",
        "machine check",
        "hardware error",
        "gpu hang",
        "nvrm: xid",
    ];
    let v: Vec<String> = log
        .lines()
        .filter(|l| {
            let l = l.to_lowercase();
            NEEDLES.iter().any(|n| l.contains(n))
        })
        .map(|l| l.to_string())
        .collect();
    let skip = v.len().saturating_sub(8);
    v.into_iter().skip(skip).collect()
}
