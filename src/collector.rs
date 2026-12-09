use crate::{config::Config, crash, db, group, sys};
use chrono::{DateTime, Local};
use rusqlite::{params, Connection};
use std::cmp::Ordering as Cmp;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const CLK_TCK: f64 = 100.0; // USER_HZ, 100 on virtually every Linux box

struct State {
    prev_cpu: Option<sys::CpuTimes>,
    prev_procs: HashMap<u32, u64>,
    prev_net: (u64, u64),
    prev_time: Instant,
    last_spike: i64,
}

/// Runs until `running` flips to false. Returns Err only if the DB can't be opened.
pub fn run(cfg: &Config, running: Arc<AtomicBool>) -> rusqlite::Result<()> {
    let mut conn = db::open(&cfg.db_path)?;

    // Was the previous run killed without a clean shutdown? Record why.
    crash::check_previous_run(&conn);
    db::meta_set(&conn, "clean_shutdown", "0")?;
    db::meta_set(&conn, "boot_id", &sys::boot_id())?;

    let mut st = State {
        prev_cpu: sys::read_cpu_times(),
        prev_procs: sys::read_procs().into_iter().map(|p| (p.pid, p.ticks)).collect(),
        prev_net: sys::read_net(),
        prev_time: Instant::now(),
        last_spike: 0,
    };

    eprintln!("[pulse] collector started, sampling every {}s -> {}", cfg.sample_secs, cfg.db_path.display());

    while running.load(Ordering::SeqCst) {
        sleep_while_running(cfg.sample_secs, &running);
        if !running.load(Ordering::SeqCst) {
            break;
        }
        if let Err(e) = tick(cfg, &mut conn, &mut st) {
            eprintln!("[pulse] sample failed: {e}");
        }
    }

    // Reached on SIGTERM/SIGINT => this is how we tell "clean stop" from "crash".
    db::meta_set(&conn, "clean_shutdown", "1")?;
    eprintln!("[pulse] collector stopped cleanly");
    Ok(())
}

fn sleep_while_running(secs: u64, running: &AtomicBool) {
    for _ in 0..secs {
        if !running.load(Ordering::SeqCst) {
            return;
        }
        thread::sleep(Duration::from_secs(1));
    }
}

fn tick(cfg: &Config, conn: &mut Connection, st: &mut State) -> rusqlite::Result<()> {
    let now = Instant::now();
    let dt = now.duration_since(st.prev_time).as_secs_f64().max(0.001);
    st.prev_time = now;
    let ts = chrono::Utc::now().timestamp();

    // --- CPU % across all cores ---
    let cur = sys::read_cpu_times();
    let cpu = match (&st.prev_cpu, &cur) {
        (Some(a), Some(b)) => {
            let total = b.total.saturating_sub(a.total) as f64;
            let idle = b.idle.saturating_sub(a.idle) as f64;
            if total > 0.0 {
                ((total - idle) / total * 100.0).clamp(0.0, 100.0)
            } else {
                0.0
            }
        }
        _ => 0.0,
    };
    st.prev_cpu = cur;

    // --- per-process CPU (summed by name, 100% = one full core) ---
    let procs = sys::read_procs();
    let mut by_name: HashMap<String, (f64, u64)> = HashMap::new();
    let mut next_prev: HashMap<u32, u64> = HashMap::with_capacity(procs.len());
    for p in &procs {
        let delta = match st.prev_procs.get(&p.pid) {
            Some(&t) => p.ticks.saturating_sub(t),
            None => p.ticks, // new process: everything it used happened this interval
        };
        next_prev.insert(p.pid, p.ticks);
        let pct = delta as f64 / (CLK_TCK * dt) * 100.0;
        let e = by_name.entry(group::canonical(&p.name)).or_insert((0.0, 0));
        e.0 += pct;
        e.1 += p.rss_kb;
    }
    st.prev_procs = next_prev;

    // keep top 5 by CPU + top 3 by RAM (so memory hogs show up even when idle)
    let mut all: Vec<(String, f64, u64)> = by_name.into_iter().map(|(n, (c, r))| (n, c, r)).collect();
    all.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(Cmp::Equal));
    let mut top: Vec<(String, f64, u64)> = all.iter().take(5).cloned().collect();
    all.sort_by(|a, b| b.2.cmp(&a.2));
    for m in all.into_iter().take(3) {
        if !top.iter().any(|t| t.0 == m.0) {
            top.push(m);
        }
    }

    let mem = sys::read_mem();
    let load = sys::read_load1();
    let temp = sys::read_temp();
    let (rx, tx) = sys::read_net();
    let down = if rx >= st.prev_net.0 {
        (rx - st.prev_net.0) as i64
    } else {
        0
    };
    let up = if tx >= st.prev_net.1 {
        (tx - st.prev_net.1) as i64
    } else {
        0
    };
    st.prev_net = (rx, tx);
    let day = DateTime::from_timestamp(ts, 0)
        .map(|d| d.with_timezone(&Local).format("%Y-%m-%d").to_string())
        .unwrap_or_default();

    let txn = conn.transaction()?;
    txn.execute(
        "INSERT OR REPLACE INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8)",
        params![ts, cpu, mem.mem_pct, mem.swap_pct, load, temp, rx as i64, tx as i64],
    )?;
    for (name, c, rss) in &top {
        txn.execute(
            "INSERT INTO top_procs(ts,name,cpu,rss_kb) VALUES (?1,?2,?3,?4)",
            params![ts, name, c, *rss as i64],
        )?;
    }
    db::add_usage(&txn, &day, down, up, ts)?;
    txn.commit()?;

    // --- spike snapshot (60s cooldown so a long spike isn't 360 rows) ---
    let mut reasons: Vec<String> = Vec::new();
    if cpu >= cfg.cpu_spike {
        reasons.push(format!("CPU {cpu:.0}%"));
    }
    if mem.mem_pct >= cfg.mem_spike {
        reasons.push(format!("RAM {:.0}%", mem.mem_pct));
    }
    if let Some(t) = temp {
        if t >= cfg.temp_spike {
            reasons.push(format!("temp {t:.0}°C"));
        }
    }
    if !reasons.is_empty() && ts - st.last_spike >= 60 {
        db::insert_spike(conn, ts, &reasons.join(", "), &fmt_top(&top))?;
        st.last_spike = ts;
    }
    Ok(())
}

fn fmt_top(top: &[(String, f64, u64)]) -> String {
    top.iter()
        .map(|(n, c, r)| format!("{n} {c:.0}% / {} MB", r / 1024))
        .collect::<Vec<_>>()
        .join("; ")
}
