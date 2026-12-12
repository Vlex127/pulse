use crate::{db, sys};
use rusqlite::{params, Connection};
use std::process::Command;

/// Called once at startup. Reconciles the previous run's shutdown state,
/// updates `boots` history, and classifies any gap since the last sample.
pub fn init_boot_session(conn: &Connection, gap_limit: i64) -> rusqlite::Result<()> {
    let now = chrono::Utc::now().timestamp();
    let cur_boot = sys::boot_id();
    let uptime = sys::read_uptime_secs();
    reconcile_startup(conn, now, &cur_boot, uptime, gap_limit, true)
}

pub fn touch_boot_session(conn: &Connection, boot_id: &str, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE boots SET last_seen_ts=?1 WHERE boot_id=?2",
        params![now, boot_id],
    )?;
    Ok(())
}

pub fn record_boot_suspend(conn: &Connection, boot_id: &str, suspend_secs: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE boots SET suspend_count=suspend_count+1, suspend_secs=suspend_secs+?1 WHERE boot_id=?2",
        params![suspend_secs.max(0), boot_id],
    )?;
    Ok(())
}

pub fn finish_boot_session(conn: &Connection, boot_id: &str, now: i64) -> rusqlite::Result<()> {
    conn.execute(
        "UPDATE boots SET last_seen_ts=?1, ended_ts=?1, end_reason='clean_shutdown' WHERE boot_id=?2",
        params![now, boot_id],
    )?;
    Ok(())
}

fn reconcile_startup(
    conn: &Connection,
    now: i64,
    cur_boot: &str,
    uptime_secs: Option<u64>,
    gap_limit: i64,
    use_journal: bool,
) -> rusqlite::Result<()> {
    let clean_flag = db::meta_get(conn, "clean_shutdown");
    let prev_boot = db::meta_get(conn, "boot_id");
    let last_sample_ts = conn
        .query_row("SELECT MAX(ts) FROM samples", [], |r| r.get::<_, Option<i64>>(0))
        .ok()
        .flatten();
    let kernel_boot_ts = uptime_secs
        .map(|u| now.saturating_sub(u as i64).min(now))
        .unwrap_or(now);

    match clean_flag.as_deref() {
        Some("0") => {
            let rebooted = prev_boot.as_deref() != Some(cur_boot);
            record_unclean_event(conn, now, last_sample_ts, rebooted, use_journal);

            if rebooted {
                if let Some(ref pb) = prev_boot {
                    conn.execute(
                        "UPDATE boots
                         SET ended_ts=COALESCE(ended_ts, ?1, last_seen_ts), end_reason='system_crash'
                         WHERE boot_id=?2 AND ended_ts IS NULL",
                        params![last_sample_ts, pb],
                    )?;
                }
                if let Some(prev_ts) = last_sample_ts {
                    if now > prev_ts {
                        let _ = db::insert_gap(
                            conn,
                            prev_ts,
                            now,
                            cur_boot,
                            "system_crash",
                            "Machine went down without a clean shutdown before this boot",
                        );
                    }
                }
                upsert_active_boot(conn, cur_boot, kernel_boot_ts, now, false, false)?;
            } else {
                upsert_active_boot(conn, cur_boot, kernel_boot_ts, now, false, true)?;
                if let Some(prev_ts) = last_sample_ts {
                    if now - prev_ts > gap_limit {
                        let _ = db::insert_gap(
                            conn,
                            prev_ts,
                            now,
                            cur_boot,
                            "daemon_failure",
                            "pulse exited uncleanly and restarted within the same boot",
                        );
                    }
                }
            }
        }
        Some("1") => {
            let rebooted = prev_boot.as_deref() != Some(cur_boot);
            if rebooted {
                if let Some(ref pb) = prev_boot {
                    conn.execute(
                        "UPDATE boots
                         SET ended_ts=COALESCE(ended_ts, last_seen_ts), end_reason='clean_shutdown'
                         WHERE boot_id=?1 AND ended_ts IS NULL",
                        params![pb],
                    )?;
                }
                let prev_end = prev_boot
                    .as_deref()
                    .and_then(|pb| {
                        conn.query_row(
                            "SELECT COALESCE(ended_ts, last_seen_ts) FROM boots WHERE boot_id=?1",
                            params![pb],
                            |r| r.get::<_, i64>(0),
                        )
                        .ok()
                    })
                    .or(last_sample_ts);
                if let Some(start_ts) = prev_end {
                    if now - start_ts > gap_limit {
                        let _ = db::insert_gap(
                            conn,
                            start_ts,
                            now,
                            cur_boot,
                            "clean_shutdown",
                            "Machine shut down cleanly between boots",
                        );
                    }
                }
                upsert_active_boot(conn, cur_boot, kernel_boot_ts, now, false, false)?;
            } else {
                upsert_active_boot(conn, cur_boot, kernel_boot_ts, now, true, false)?;
                if let Some(prev_ts) = last_sample_ts {
                    if now - prev_ts > gap_limit {
                        let _ = db::insert_gap(
                            conn,
                            prev_ts,
                            now,
                            cur_boot,
                            "daemon_stopped",
                            "pulse was stopped cleanly and later restarted within the same boot",
                        );
                    }
                }
            }
        }
        _ => {
            upsert_active_boot(conn, cur_boot, kernel_boot_ts, now, false, false)?;
        }
    }
    Ok(())
}

fn upsert_active_boot(
    conn: &Connection,
    boot_id: &str,
    kernel_boot_ts: i64,
    now: i64,
    inc_restart: bool,
    inc_failure: bool,
) -> rusqlite::Result<()> {
    let restart_delta = i64::from(inc_restart);
    let failure_delta = i64::from(inc_failure);
    conn.execute(
        "INSERT INTO boots(boot_id,kernel_boot_ts,first_seen_ts,last_seen_ts,ended_ts,end_reason,daemon_restarts,daemon_failures)
         VALUES (?1,?2,?3,?3,NULL,'running',?4,?5)
         ON CONFLICT(boot_id) DO UPDATE SET
           kernel_boot_ts=MIN(boots.kernel_boot_ts, excluded.kernel_boot_ts, boots.first_seen_ts),
           last_seen_ts=MAX(boots.last_seen_ts, excluded.last_seen_ts),
           ended_ts=NULL,
           end_reason='running',
           daemon_restarts=boots.daemon_restarts + excluded.daemon_restarts,
           daemon_failures=boots.daemon_failures + excluded.daemon_failures",
        params![boot_id, kernel_boot_ts, now, restart_delta, failure_delta],
    )?;
    Ok(())
}

fn record_unclean_event(
    conn: &Connection,
    now: i64,
    last_ts: Option<i64>,
    rebooted: bool,
    use_journal: bool,
) {
    let ts = last_ts.unwrap_or(now);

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
        if use_journal {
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

#[cfg(test)]
mod tests {
    use super::*;

    fn setup_db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        conn
    }

    #[test]
    fn clean_shutdown_then_reboot_records_clean_boot_and_gap() {
        let conn = setup_db();
        reconcile_startup(&conn, 1_000, "boot-a", Some(100), 90, false).unwrap();
        db::meta_set(&conn, "boot_id", "boot-a").unwrap();
        db::meta_set(&conn, "clean_shutdown", "1").unwrap();
        finish_boot_session(&conn, "boot-a", 1_500).unwrap();

        reconcile_startup(&conn, 2_000, "boot-b", Some(30), 90, false).unwrap();

        let (reason, ended): (String, Option<i64>) = conn
            .query_row(
                "SELECT end_reason, ended_ts FROM boots WHERE boot_id='boot-a'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(reason, "clean_shutdown");
        assert_eq!(ended, Some(1_500));

        let gap_kind: String = conn
            .query_row(
                "SELECT kind FROM monitoring_gaps WHERE boot_id='boot-b'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(gap_kind, "clean_shutdown");
        let crashes: i64 = conn
            .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(crashes, 0);
    }

    #[test]
    fn unclean_same_boot_records_daemon_crash_and_failure_gap() {
        let conn = setup_db();
        reconcile_startup(&conn, 1_000, "boot-a", Some(100), 90, false).unwrap();
        db::meta_set(&conn, "boot_id", "boot-a").unwrap();
        db::meta_set(&conn, "clean_shutdown", "0").unwrap();
        conn.execute(
            "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
             VALUES (1200, 10.0, 40.0, 0.0, 0.5, NULL, 0, 0)",
            [],
        )
        .unwrap();

        reconcile_startup(&conn, 1_500, "boot-a", Some(600), 90, false).unwrap();

        let event_kind: String = conn
            .query_row("SELECT kind FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(event_kind, "daemon_crash");

        let (failures, reason): (i64, String) = conn
            .query_row(
                "SELECT daemon_failures, end_reason FROM boots WHERE boot_id='boot-a'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(failures, 1);
        assert_eq!(reason, "running");

        let gap_kind: String = conn
            .query_row("SELECT kind FROM monitoring_gaps", [], |r| r.get(0))
            .unwrap();
        assert_eq!(gap_kind, "daemon_failure");
    }

    #[test]
    fn unclean_different_boot_records_system_crash() {
        let conn = setup_db();
        reconcile_startup(&conn, 1_000, "boot-a", Some(100), 90, false).unwrap();
        db::meta_set(&conn, "boot_id", "boot-a").unwrap();
        db::meta_set(&conn, "clean_shutdown", "0").unwrap();
        conn.execute(
            "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
             VALUES (1200, 88.0, 92.0, 10.0, 6.2, 84.0, 0, 0)",
            [],
        )
        .unwrap();

        reconcile_startup(&conn, 1_600, "boot-b", Some(20), 90, false).unwrap();

        let event_kind: String = conn
            .query_row("SELECT kind FROM events", [], |r| r.get(0))
            .unwrap();
        assert_eq!(event_kind, "system_crash");

        let old_reason: String = conn
            .query_row(
                "SELECT end_reason FROM boots WHERE boot_id='boot-a'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(old_reason, "system_crash");
    }

    #[test]
    fn wal_on_disk_recovers_samples_and_records_crash_after_abrupt_drop() {
        let dir = std::env::temp_dir().join(format!(
            "pulse-crash-test-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let db_path = dir.join("pulse.db");

        // Simulate boot-1 writing samples in WAL mode and dying without clean_shutdown=1
        {
            let conn = db::open(&db_path).unwrap();
            reconcile_startup(&conn, 10_000, "boot-1", Some(120), 90, false).unwrap();
            db::meta_set(&conn, "boot_id", "boot-1").unwrap();
            db::meta_set(&conn, "clean_shutdown", "0").unwrap();
            for i in 0..5 {
                conn.execute(
                    "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
                     VALUES (?1, 45.0, 82.0, 12.0, 2.5, 76.0, 1000, 500)",
                    params![10_010 + i * 10],
                )
                .unwrap();
            }
            // Drop connection abruptly without finish_boot_session or clean_shutdown=1
        }

        // Reopen on boot-2 after unexpected reboot
        {
            let conn = db::open(&db_path).unwrap();
            reconcile_startup(&conn, 10_400, "boot-2", Some(30), 90, false).unwrap();

            let sample_cnt: i64 = conn
                .query_row("SELECT COUNT(*) FROM samples", [], |r| r.get(0))
                .unwrap();
            assert_eq!(sample_cnt, 5, "all committed WAL samples must survive abrupt reboot");

            let crash_cnt: i64 = conn
                .query_row(
                    "SELECT COUNT(*) FROM events WHERE kind='system_crash'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(crash_cnt, 1);

            let gap_kind: String = conn
                .query_row(
                    "SELECT kind FROM monitoring_gaps WHERE boot_id='boot-2'",
                    [],
                    |r| r.get(0),
                )
                .unwrap();
            assert_eq!(gap_kind, "system_crash");

            let (b1_reason, b2_reason): (String, String) = (
                conn.query_row(
                    "SELECT end_reason FROM boots WHERE boot_id='boot-1'",
                    [],
                    |r| r.get(0),
                )
                .unwrap(),
                conn.query_row(
                    "SELECT end_reason FROM boots WHERE boot_id='boot-2'",
                    [],
                    |r| r.get(0),
                )
                .unwrap(),
            );
            assert_eq!(b1_reason, "system_crash");
            assert_eq!(b2_reason, "running");
        }

        let _ = std::fs::remove_dir_all(&dir);
    }
}
