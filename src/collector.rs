use crate::{config::Config, crash, db, group, sys};
use chrono::{DateTime, Local};
use rusqlite::{params, Connection};
use std::cmp::Ordering as Cmp;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

const CLK_TCK: f64 = 100.0; // USER_HZ, 100 on virtually every Linux box

struct TrackedProc {
    raw_name: String,
    canonical: String,
    identity: Option<String>,
    first_seen_ts: i64,
    last_reported_rss_kb: u64,
    peak_rss_kb: u64,
    peak_cpu: f64,
    logged_start: bool,
    preexisting: bool,
    last_growth_ts: i64,
}

struct State {
    boot_id: String,
    prev_cpu: Option<sys::CpuTimes>,
    prev_procs: HashMap<(u32, u64), u64>,
    tracked_procs: HashMap<(u32, u64), TrackedProc>,
    group_rss_baseline: HashMap<String, (u64, i64)>,
    prev_net: (u64, u64),
    prev_time: Instant,
    prev_ts: i64,
    prev_uptime: Option<u64>,
    last_spike: i64,
    last_boot_touch: i64,
}

/// Runs until `running` flips to false. Returns Err only if the DB can't be opened.
pub fn run(cfg: &Config, running: Arc<AtomicBool>) -> rusqlite::Result<()> {
    let mut conn = db::open(&cfg.db_path)?;
    let gap_limit = (cfg.sample_secs * 3).max(90) as i64;
    let now_ts = chrono::Utc::now().timestamp();
    let cur_boot = sys::boot_id();

    // Reconcile the previous run and start/resume this boot's lifecycle record.
    crash::init_boot_session(&conn, gap_limit)?;
    db::meta_set(&conn, "clean_shutdown", "0")?;
    db::meta_set(&conn, "boot_id", &cur_boot)?;

    let initial_procs = sys::read_procs();
    let mut st = init_state(cur_boot, now_ts, &initial_procs);

    eprintln!(
        "[pulse] collector started, sampling every {}s -> {}",
        cfg.sample_secs,
        cfg.db_path.display()
    );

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
    let end_ts = chrono::Utc::now().timestamp();
    let _ = crash::finish_boot_session(&conn, &st.boot_id, end_ts);
    db::meta_set(&conn, "clean_shutdown", "1")?;
    eprintln!("[pulse] collector stopped cleanly");
    Ok(())
}

fn init_state(boot_id: String, now_ts: i64, initial_procs: &[sys::ProcStat]) -> State {
    let mut prev_procs = HashMap::with_capacity(initial_procs.len());
    let mut tracked_procs = HashMap::with_capacity(initial_procs.len());
    let mut group_totals: HashMap<String, u64> = HashMap::new();
    for p in initial_procs {
        let key = (p.pid, p.start_ticks);
        prev_procs.insert(key, p.ticks);
        let canon = group::canonical(&p.name);
        *group_totals.entry(canon.clone()).or_insert(0) += p.rss_kb;
        tracked_procs.insert(
            key,
            TrackedProc {
                raw_name: p.name.clone(),
                canonical: canon,
                identity: None,
                first_seen_ts: now_ts,
                last_reported_rss_kb: p.rss_kb,
                peak_rss_kb: p.rss_kb,
                peak_cpu: 0.0,
                logged_start: false,
                preexisting: true,
                last_growth_ts: now_ts,
            },
        );
    }
    let group_rss_baseline = group_totals
        .into_iter()
        .map(|(k, v)| (k, (v, now_ts)))
        .collect();

    State {
        boot_id,
        prev_cpu: sys::read_cpu_times(),
        prev_procs,
        tracked_procs,
        group_rss_baseline,
        prev_net: sys::read_net(),
        prev_time: Instant::now(),
        prev_ts: now_ts,
        prev_uptime: sys::read_uptime_secs(),
        last_spike: 0,
        last_boot_touch: now_ts,
    }
}

fn sleep_while_running(secs: u64, running: &AtomicBool) {
    for _ in 0..secs {
        if !running.load(Ordering::SeqCst) {
            return;
        }
        thread::sleep(Duration::from_secs(1));
    }
}

fn classify_runtime_gap(
    mono_dt: f64,
    prev_ts: i64,
    ts: i64,
    prev_uptime: Option<u64>,
    uptime_now: Option<u64>,
    gap_limit: i64,
) -> Option<(&'static str, i64)> {
    let wall_dt = ts - prev_ts;
    if wall_dt <= gap_limit {
        return None;
    }
    if let (Some(pu), Some(nu)) = (prev_uptime, uptime_now) {
        let uptime_dt = nu.saturating_sub(pu) as f64;
        let sleep_delta = uptime_dt - mono_dt;
        if sleep_delta >= 60.0 {
            return Some(("suspend", sleep_delta.round() as i64));
        }
    }
    if mono_dt > gap_limit as f64 {
        return Some(("stall", 0));
    }
    None
}

fn tick(cfg: &Config, conn: &mut Connection, st: &mut State) -> rusqlite::Result<()> {
    let now = Instant::now();
    let dt = now.duration_since(st.prev_time).as_secs_f64().max(0.001);
    st.prev_time = now;
    let ts = chrono::Utc::now().timestamp();
    let uptime_now = sys::read_uptime_secs();
    let gap_limit = (cfg.sample_secs * 3).max(90) as i64;

    if let Some((kind, extra_secs)) =
        classify_runtime_gap(dt, st.prev_ts, ts, st.prev_uptime, uptime_now, gap_limit)
    {
        if kind == "suspend" {
            let detail = format!("System suspended for ~{}m", (extra_secs / 60).max(1));
            let _ = db::insert_gap(conn, st.prev_ts, ts, &st.boot_id, "suspend", &detail);
            let _ = crash::record_boot_suspend(conn, &st.boot_id, extra_secs);
        } else {
            let _ = db::insert_gap(
                conn,
                st.prev_ts,
                ts,
                &st.boot_id,
                "stall",
                "Collector loop stalled while the system remained awake",
            );
        }
    }
    st.prev_ts = ts;
    st.prev_uptime = uptime_now;

    if ts - st.last_boot_touch >= 60 {
        let _ = crash::touch_boot_session(conn, &st.boot_id, ts);
        st.last_boot_touch = ts;
    }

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

    // --- per-process CPU (summed by name, 100% = one full core) & lifecycle ---
    let procs = sys::read_procs();
    let by_name = update_process_lifecycle(conn, cfg, st, &procs, ts, dt, sys::read_cmdline);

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

fn update_process_lifecycle<F>(
    conn: &Connection,
    cfg: &Config,
    st: &mut State,
    procs: &[sys::ProcStat],
    ts: i64,
    dt: f64,
    cmdline_fn: F,
) -> HashMap<String, (f64, u64)>
where
    F: Fn(u32) -> Option<Vec<String>>,
{
    let mut by_name: HashMap<String, (f64, u64)> = HashMap::new();
    let mut next_prev: HashMap<(u32, u64), u64> = HashMap::with_capacity(procs.len());
    let mut seen: HashSet<(u32, u64)> = HashSet::with_capacity(procs.len());
    let rss_thresh_kb = cfg.proc_rss_mb * 1024;
    let growth_thresh_kb = cfg.proc_growth_mb * 1024;

    for p in procs {
        let key = (p.pid, p.start_ticks);
        seen.insert(key);
        let delta = match st.prev_procs.get(&key) {
            Some(&t) => p.ticks.saturating_sub(t),
            None => p.ticks,
        };
        next_prev.insert(key, p.ticks);
        let pct = delta as f64 / (CLK_TCK * dt) * 100.0;
        let canon = group::canonical(&p.name);
        let e = by_name.entry(canon.clone()).or_insert((0.0, 0));
        e.0 += pct;
        e.1 += p.rss_kb;

        let tp = st.tracked_procs.entry(key).or_insert_with(|| TrackedProc {
            raw_name: p.name.clone(),
            canonical: canon.clone(),
            identity: None,
            first_seen_ts: ts,
            last_reported_rss_kb: p.rss_kb,
            peak_rss_kb: p.rss_kb,
            peak_cpu: pct,
            logged_start: false,
            preexisting: false,
            last_growth_ts: 0,
        });
        tp.peak_rss_kb = tp.peak_rss_kb.max(p.rss_kb);
        tp.peak_cpu = tp.peak_cpu.max(pct);

        if !tp.logged_start && !tp.preexisting {
            let rss_heavy = p.rss_kb >= rss_thresh_kb;
            let cpu_burst = pct >= cfg.proc_cpu_pct * 2.0;
            let sustained = (ts - tp.first_seen_ts) >= cfg.proc_min_life_secs as i64
                && (tp.peak_cpu >= cfg.proc_cpu_pct || tp.peak_rss_kb >= rss_thresh_kb / 2);
            if rss_heavy || cpu_burst || sustained {
                let id = tp
                    .identity
                    .get_or_insert_with(|| group::process_identity(&p.name, cmdline_fn(p.pid).as_deref()))
                    .clone();
                let detail = format!("Started ({id}): {pct:.0}% CPU, {} MB RAM", p.rss_kb / 1024);
                let _ = db::insert_proc_event(
                    conn,
                    tp.first_seen_ts,
                    &st.boot_id,
                    p.pid,
                    p.start_ticks,
                    &tp.canonical,
                    &tp.raw_name,
                    &id,
                    "start",
                    pct,
                    p.rss_kb,
                    None,
                    None,
                    &detail,
                );
                tp.logged_start = true;
                tp.last_reported_rss_kb = p.rss_kb;
                tp.last_growth_ts = ts;
            }
        } else if (tp.logged_start || (tp.preexisting && tp.peak_rss_kb >= rss_thresh_kb))
            && ts - tp.last_growth_ts >= 300
        {
            let abs_gain = p.rss_kb.saturating_sub(tp.last_reported_rss_kb);
            let pct_gain = if tp.last_reported_rss_kb > 0 {
                abs_gain as f64 / tp.last_reported_rss_kb as f64 * 100.0
            } else {
                0.0
            };
            if abs_gain >= growth_thresh_kb && pct_gain >= cfg.proc_growth_pct {
                let id = tp
                    .identity
                    .get_or_insert_with(|| group::process_identity(&p.name, cmdline_fn(p.pid).as_deref()))
                    .clone();
                let detail = format!(
                    "Memory grew {} MB -> {} MB (+{} MB)",
                    tp.last_reported_rss_kb / 1024,
                    p.rss_kb / 1024,
                    abs_gain / 1024
                );
                let _ = db::insert_proc_event(
                    conn,
                    ts,
                    &st.boot_id,
                    p.pid,
                    p.start_ticks,
                    &tp.canonical,
                    &tp.raw_name,
                    &id,
                    "growth",
                    pct,
                    p.rss_kb,
                    Some(tp.last_reported_rss_kb),
                    Some((ts - tp.first_seen_ts).max(0)),
                    &detail,
                );
                tp.last_reported_rss_kb = p.rss_kb;
                tp.last_growth_ts = ts;
            }
        }
    }
    st.prev_procs = next_prev;

    let disappeared: Vec<(u32, u64)> = st
        .tracked_procs
        .keys()
        .filter(|k| !seen.contains(k))
        .copied()
        .collect();
    for key in disappeared {
        if let Some(tp) = st.tracked_procs.remove(&key) {
            if tp.logged_start || (tp.preexisting && tp.peak_rss_kb >= rss_thresh_kb) {
                let dur = (ts - tp.first_seen_ts).max(1);
                let id = tp.identity.unwrap_or_else(|| tp.raw_name.clone());
                let detail = format!(
                    "Exited after {}m ({id}): peak {} MB RAM, {:.0}% CPU",
                    (dur / 60).max(1),
                    tp.peak_rss_kb / 1024,
                    tp.peak_cpu
                );
                let _ = db::insert_proc_event(
                    conn,
                    ts,
                    &st.boot_id,
                    key.0,
                    key.1,
                    &tp.canonical,
                    &tp.raw_name,
                    &id,
                    "stop",
                    tp.peak_cpu,
                    tp.peak_rss_kb,
                    None,
                    Some(dur),
                    &detail,
                );
            }
        }
    }

    let group_thresh_kb = growth_thresh_kb * 2;
    for (canon, (cpu_sum, rss_sum)) in &by_name {
        if *rss_sum < group_thresh_kb {
            if let Some((base_rss, _)) = st.group_rss_baseline.get_mut(canon) {
                if *rss_sum < *base_rss / 2 {
                    *base_rss = *rss_sum;
                }
            }
            continue;
        }
        match st.group_rss_baseline.get_mut(canon) {
            None => {
                st.group_rss_baseline.insert(canon.clone(), (*rss_sum, ts));
            }
            Some((base_rss, last_ts)) => {
                if ts - *last_ts >= 300 {
                    let abs_gain = rss_sum.saturating_sub(*base_rss);
                    let pct_gain = if *base_rss > 0 {
                        abs_gain as f64 / *base_rss as f64 * 100.0
                    } else {
                        0.0
                    };
                    if abs_gain >= group_thresh_kb && pct_gain >= cfg.proc_growth_pct {
                        let id = format!("{canon} (group)");
                        let detail = format!(
                            "{canon} total RAM grew {} MB -> {} MB (+{} MB)",
                            *base_rss / 1024,
                            *rss_sum / 1024,
                            abs_gain / 1024
                        );
                        let _ = db::insert_proc_event(
                            conn,
                            ts,
                            &st.boot_id,
                            0,
                            0,
                            canon,
                            canon,
                            &id,
                            "growth",
                            *cpu_sum,
                            *rss_sum,
                            Some(*base_rss),
                            None,
                            &detail,
                        );
                        *base_rss = *rss_sum;
                        *last_ts = ts;
                    }
                }
            }
        }
    }

    by_name
}

fn fmt_top(top: &[(String, f64, u64)]) -> String {
    top.iter()
        .map(|(n, c, r)| format!("{n} {c:.0}% / {} MB", r / 1024))
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cfg() -> Config {
        Config {
            db_path: std::path::PathBuf::from(":memory:"),
            sample_secs: 10,
            retention_days: 30,
            cpu_spike: 90.0,
            mem_spike: 90.0,
            temp_spike: 85.0,
            data_alert_gb: 5.0,
            proc_min_life_secs: 60,
            proc_rss_mb: 256,
            proc_cpu_pct: 35.0,
            proc_growth_mb: 256,
            proc_growth_pct: 50.0,
            smtp_host: "smtp.gmail.com".into(),
            smtp_pass: None,
            mail_from: None,
            mail_to: None,
            smtp_user: None,
        }
    }

    #[test]
    fn runtime_gap_distinguishes_suspend_from_stall() {
        // Wall + uptime jumped by 3600s, monotonic stayed 10s => suspend
        assert_eq!(
            classify_runtime_gap(10.0, 1000, 4610, Some(500), Some(4110), 90),
            Some(("suspend", 3600))
        );
        // Monotonic itself jumped > 90s while uptime matched monotonic => stall
        assert_eq!(
            classify_runtime_gap(200.0, 1000, 1200, Some(500), Some(700), 90),
            Some(("stall", 0))
        );
        // Normal tick => None
        assert_eq!(
            classify_runtime_gap(10.0, 1000, 1010, Some(500), Some(510), 90),
            None
        );
    }

    #[test]
    fn process_lifecycle_tracks_start_growth_stop_and_pid_reuse() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let cfg = test_cfg();
        let mut st = init_state("boot-1".into(), 1000, &[]);

        // Heavy node process starts
        let p1 = vec![sys::ProcStat {
            pid: 4242,
            start_ticks: 10_000,
            name: "node".into(),
            ticks: 100,
            rss_kb: 300 * 1024,
        }];
        let mock_cmd = |pid: u32| -> Option<Vec<String>> {
            if pid == 4242 {
                Some(vec!["node".into(), "/home/user/app/server.js".into()])
            } else {
                None
            }
        };
        update_process_lifecycle(&conn, &cfg, &mut st, &p1, 1010, 10.0, mock_cmd);

        // 400s later, same PID+start_ticks grows from 300MB -> 650MB
        let p2 = vec![sys::ProcStat {
            pid: 4242,
            start_ticks: 10_000,
            name: "node".into(),
            ticks: 200,
            rss_kb: 650 * 1024,
        }];
        update_process_lifecycle(&conn, &cfg, &mut st, &p2, 1410, 10.0, mock_cmd);

        // PID 4242 reused by a completely different process (different start_ticks!)
        let p3 = vec![sys::ProcStat {
            pid: 4242,
            start_ticks: 55_000,
            name: "python3".into(),
            ticks: 50,
            rss_kb: 20 * 1024,
        }];
        update_process_lifecycle(&conn, &cfg, &mut st, &p3, 1420, 10.0, mock_cmd);

        let rows: Vec<(String, String, String, u64)> = conn
            .prepare("SELECT kind, name, identity, rss_kb FROM proc_events ORDER BY id")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get::<_, i64>(3)? as u64)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();

        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0], ("start".into(), "Node".into(), "node (app/server.js)".into(), 300 * 1024));
        assert_eq!(rows[1], ("growth".into(), "Node".into(), "node (app/server.js)".into(), 650 * 1024));
        assert_eq!(rows[2], ("stop".into(), "Node".into(), "node (app/server.js)".into(), 650 * 1024));
    }
}
