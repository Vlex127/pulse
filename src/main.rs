mod baseline;
mod collector;
mod config;
mod crash;
mod dashboard;
mod db;
mod group;
mod mailer;
mod report;
mod serve;
mod style;
mod sys;

use config::Config;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

fn main() {
    let cfg = Config::from_env();
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.first().map(|s| s.as_str()) {
        None | Some("run") => cmd_run(cfg),
        Some("report") => cmd_report(cfg, args.get(1).cloned()),
        Some("weekly-report") => cmd_weekly_report(cfg, args.get(1).cloned()),
        Some("monthly-report") => cmd_monthly_report(cfg, args.get(1).cloned()),
        Some("dashboard") => cmd_dashboard(cfg, args.get(1).cloned()),
        Some("serve") => cmd_serve(cfg, args.get(1).cloned()),
        Some("test-mail") => cmd_test_mail(cfg),
        Some("status") => cmd_status(cfg),
        _ => {
            eprintln!(
                "pulse - tiny PC monitor\n\n\
                 usage:\n  pulse run                       collect + queue + email (this is what systemd runs)\n  \
                  pulse report [YYYY-MM-DD]       print a day's HTML report to stdout (default: today)\n  \
                  pulse weekly-report [YYYY-Www]  print a week's intelligence HTML report (default: this week)\n  \
                  pulse monthly-report [YYYY-MM]  print a month's HTML report (default: this month)\n  \
                  pulse dashboard [RANGE]         export self-contained interactive HTML (24h|7d|30d|90d|all|YYYY-MM-DD)\n  \
                  pulse serve [ADDR]              optional loopback-only web UI (127.0.0.1:PORT or [::1]:PORT)\n  \
                  pulse test-mail                 send a test email using your SMTP settings\n  \
                 pulse status                    show DB stats and pending emails"
            );
        }
    }
}

fn cmd_run(cfg: Config) {
    let running = Arc::new(AtomicBool::new(true));
    {
        let r = running.clone();
        ctrlc::set_handler(move || r.store(false, Ordering::SeqCst)).expect("failed to set signal handler");
    }

    // Reporter thread, restarted if it ever panics.
    let reporter = {
        let c = cfg.clone();
        let r = running.clone();
        thread::spawn(move || {
            while r.load(Ordering::SeqCst) {
                let (c2, r2) = (c.clone(), r.clone());
                let res = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
                    report::run_reporter(c2, r2)
                }));
                if res.is_err() {
                    eprintln!("[pulse] reporter panicked, restarting in 5s");
                    thread::sleep(Duration::from_secs(5));
                } else {
                    break;
                }
            }
        })
    };

    // Collector on the main thread; if the DB breaks, keep retrying instead of exiting.
    while running.load(Ordering::SeqCst) {
        match collector::run(&cfg, running.clone()) {
            Ok(()) => break,
            Err(e) => {
                eprintln!("[pulse] collector error: {e}; retrying in 5s");
                thread::sleep(Duration::from_secs(5));
            }
        }
    }
    running.store(false, Ordering::SeqCst);
    let _ = reporter.join();
}

fn cmd_report(cfg: Config, day: Option<String>) {
    let conn = db::open_for_read(&cfg.db_path).expect("can't open db (set PULSE_DB?)");
    let day = day.unwrap_or_else(|| chrono::Local::now().format("%Y-%m-%d").to_string());
    match report::build_day(&conn, &cfg, &day) {
        Ok(Some((subject, html))) => {
            eprintln!("Subject: {subject}");
            println!("{html}");
        }
        Ok(None) => eprintln!("no samples for {day}"),
        Err(e) => {
            eprintln!("report failed: {e}");
            std::process::exit(1);
        }
    }
}

fn cmd_weekly_report(cfg: Config, week: Option<String>) {
    let conn = db::open_for_read(&cfg.db_path).expect("can't open db (set PULSE_DB?)");
    let week = week.unwrap_or_else(|| chrono::Local::now().format("%G-W%V").to_string());
    match report::build_week(&conn, &cfg, &week) {
        Ok(Some((subject, html))) => {
            eprintln!("Subject: {subject}");
            println!("{html}");
        }
        Ok(None) => eprintln!("no samples for {week} (expected YYYY-Www)"),
        Err(e) => {
            eprintln!("weekly report failed: {e}");
            std::process::exit(1);
        }
    }
}

fn cmd_monthly_report(cfg: Config, month: Option<String>) {
    let conn = db::open_for_read(&cfg.db_path).expect("can't open db (set PULSE_DB?)");
    let month = month.unwrap_or_else(|| chrono::Local::now().format("%Y-%m").to_string());
    match report::build_month(&conn, &cfg, &month) {
        Ok(Some((subject, html))) => {
            eprintln!("Subject: {subject}");
            println!("{html}");
        }
        Ok(None) => eprintln!("no samples for {month}"),
        Err(e) => {
            eprintln!("monthly report failed: {e}");
            std::process::exit(1);
        }
    }
}

fn cmd_dashboard(cfg: Config, range: Option<String>) {
    let conn = db::open_for_read(&cfg.db_path).expect("can't open db (set PULSE_DB?)");
    let range = range.unwrap_or_else(|| "24h".to_string());
    match dashboard::build_dashboard(&conn, &cfg, &range) {
        Ok(Some((title, html))) => {
            eprintln!("Dashboard: {title}");
            println!("{html}");
        }
        Ok(None) => eprintln!("no samples for range {range}"),
        Err(e) => {
            eprintln!("dashboard failed: {e}");
            std::process::exit(1);
        }
    }
}

fn cmd_serve(cfg: Config, addr: Option<String>) {
    let running = Arc::new(AtomicBool::new(true));
    {
        let r = running.clone();
        ctrlc::set_handler(move || r.store(false, Ordering::SeqCst)).expect("failed to set signal handler");
    }
    if let Err(e) = serve::run(&cfg, addr, running) {
        eprintln!("serve failed: {e}");
        std::process::exit(1);
    }
}

fn cmd_test_mail(cfg: Config) {
    match mailer::send_html(&cfg, "[pulse] test email", "<p>pulse can send mail.</p>") {
        Ok(()) => println!("sent to {}", cfg.mail_to.clone().unwrap_or_default()),
        Err(e) => {
            eprintln!("failed: {e}");
            std::process::exit(1);
        }
    }
}

fn cmd_status(cfg: Config) {
    let conn = db::open_for_read(&cfg.db_path).expect("can't open db (set PULSE_DB?)");
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM samples", [], |r| r.get(0))
        .unwrap_or(0);
    let last = conn
        .query_row("SELECT MAX(ts) FROM samples", [], |r| r.get::<_, Option<i64>>(0))
        .ok()
        .flatten();
    let queued: i64 = conn
        .query_row("SELECT COUNT(*) FROM outbox WHERE sent_ts IS NULL", [], |r| r.get(0))
        .unwrap_or(0);
    let events: i64 = conn
        .query_row("SELECT COUNT(*) FROM events", [], |r| r.get(0))
        .unwrap_or(0);
    println!("db:            {}", cfg.db_path.display());
    println!("samples:       {count}");
    match last {
        Some(ts) => println!("last sample:   {} ago", fmt_ago(chrono::Utc::now().timestamp() - ts)),
        None => println!("last sample:   never"),
    }
    println!("events logged: {events}");
    println!("emails queued: {queued}");
    let today = chrono::Local::now().format("%Y-%m-%d").to_string();
    let (down, up) = db::daily_usage(&conn, &today);
    println!(
        "data today:    {:.1} MB down / {:.1} MB up",
        down as f64 / 1_048_576.0,
        up as f64 / 1_048_576.0
    );
    if let Some(up_secs) = sys::read_uptime_secs() {
        println!("boot uptime:   {}", fmt_ago(up_secs as i64));
    }
    if let Ok((reason, restarts, failures, suspends)) = conn.query_row(
        "SELECT end_reason, daemon_restarts, daemon_failures, suspend_count
         FROM boots ORDER BY id DESC LIMIT 1",
        [],
        |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?, r.get::<_, i64>(2)?, r.get::<_, i64>(3)?)),
    ) {
        println!(
            "boot state:    {reason} (restarts: {restarts}, failures: {failures}, suspends: {suspends})"
        );
    }
    let proc_ev: i64 = conn
        .query_row("SELECT COUNT(*) FROM proc_events", [], |r| r.get(0))
        .unwrap_or(0);
    let anomalies: i64 = conn
        .query_row("SELECT COUNT(*) FROM anomalies", [], |r| r.get(0))
        .unwrap_or(0);
    println!("proc events:   {proc_ev}");
    println!("anomalies:     {anomalies}");
    println!("smtp ready:    {}", cfg.mail_ready());
}

fn fmt_ago(secs: i64) -> String {
    if secs < 120 {
        format!("{secs}s")
    } else if secs < 7200 {
        format!("{}m", secs / 60)
    } else {
        format!("{}h", secs / 3600)
    }
}
