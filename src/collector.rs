use crate::{baseline, config::Config, crash, db, group, sys};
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
    mem_checkpoints: Vec<(i64, u64)>,
    last_leak_ts: i64,
    suspend_secs_at_start: i64,
}

struct AppAccum {
    samples: i64,
    rss_sum_kb: i64,
    rss_max_kb: i64,
    cpu_sum: f64,
    cpu_max: f64,
}

struct State {
    boot_id: String,
    prev_cpu: Option<sys::CpuTimes>,
    prev_procs: HashMap<(u32, u64), u64>,
    tracked_procs: HashMap<(u32, u64), TrackedProc>,
    group_rss_baseline: HashMap<String, (u64, i64)>,
    app_accum_hour: i64,
    app_accum: HashMap<String, AppAccum>,
    last_app_flush: i64,
    baselines: baseline::BaselineCache,
    last_baseline_refresh: i64,
    anomaly_streaks: HashMap<String, u32>,
    last_anomaly_ts: HashMap<String, i64>,
    prev_net: (u64, u64),
    prev_swap_io: Option<(u64, u64)>,
    prev_throttle: Option<(u64, u64)>,
    prev_time: Instant,
    prev_ts: i64,
    prev_uptime: Option<u64>,
    total_suspend_secs: i64,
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
    let _ = flush_app_hourly(&mut conn, &mut st);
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
                mem_checkpoints: vec![(now_ts, p.rss_kb)],
                last_leak_ts: 0,
                suspend_secs_at_start: 0,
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
        app_accum_hour: now_ts - now_ts.rem_euclid(3600),
        app_accum: HashMap::new(),
        last_app_flush: now_ts,
        baselines: baseline::BaselineCache::default(),
        last_baseline_refresh: 0,
        anomaly_streaks: HashMap::new(),
        last_anomaly_ts: HashMap::new(),
        prev_net: sys::read_net(),
        prev_swap_io: sys::read_vmstat_swap(),
        prev_throttle: sys::read_thermal_throttle(),
        prev_time: Instant::now(),
        prev_ts: now_ts,
        prev_uptime: sys::read_uptime_secs(),
        total_suspend_secs: 0,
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
            st.total_suspend_secs += extra_secs.max(0);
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
    record_app_hourly(conn, st, &by_name, ts);

    // keep top 5 by CPU + top 3 by RAM (so memory hogs show up even when idle)
    let mut all: Vec<(String, f64, u64)> = by_name.iter().map(|(n, &(c, r))| (n.clone(), c, r)).collect();
    all.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(Cmp::Equal));
    let mut top: Vec<(String, f64, u64)> = all.iter().take(5).cloned().collect();
    all.sort_by_key(|a| std::cmp::Reverse(a.2));
    for m in all.into_iter().take(3) {
        if !top.iter().any(|t| t.0 == m.0) {
            top.push(m);
        }
    }

    let mem = sys::read_mem();
    let cur_swap_io = sys::read_vmstat_swap();
    let (swap_in_kb, swap_out_kb) = match (st.prev_swap_io, cur_swap_io) {
        (Some((pin0, pout0)), Some((pin1, pout1))) => (
            pin1.saturating_sub(pin0) as i64,
            pout1.saturating_sub(pout0) as i64,
        ),
        _ => (0, 0),
    };
    st.prev_swap_io = cur_swap_io;
    let mem_psi = sys::read_mem_psi();
    let (mem_psi_some, mem_psi_full) = match mem_psi {
        Some((s, f)) => (Some(s), Some(f)),
        None => (None, None),
    };
    let cur_throttle = sys::read_thermal_throttle();
    let throttle_events = match (st.prev_throttle, cur_throttle) {
        (Some((c0, p0)), Some((c1, p1))) => {
            c1.saturating_sub(c0).max(p1.saturating_sub(p0)) as i64
        }
        _ => 0,
    };
    st.prev_throttle = cur_throttle;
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
        "INSERT OR REPLACE INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx,swap_in_kb,swap_out_kb,mem_psi_some,mem_psi_full,throttle_events)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
        params![
            ts,
            cpu,
            mem.mem_pct,
            mem.swap_pct,
            load,
            temp,
            rx as i64,
            tx as i64,
            swap_in_kb,
            swap_out_kb,
            mem_psi_some,
            mem_psi_full,
            throttle_events
        ],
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
    if throttle_events > 0 {
        reasons.push(format!("thermal throttling ({throttle_events} events)"));
    }
    if let (Some(some), Some(full)) = (mem_psi_some, mem_psi_full) {
        if some >= 25.0 || full >= 10.0 {
            reasons.push(format!("memory PSI {some:.0}%/{full:.0}%"));
        }
    }
    if swap_in_kb + swap_out_kb >= 16_384 {
        reasons.push(format!(
            "active swap {:.0} MB ({:.0} in / {:.0} out)",
            (swap_in_kb + swap_out_kb) as f64 / 1024.0,
            swap_in_kb as f64 / 1024.0,
            swap_out_kb as f64 / 1024.0
        ));
    }
    if !reasons.is_empty() && ts - st.last_spike >= 60 {
        db::insert_spike(conn, ts, &reasons.join(", "), &fmt_top(&top))?;
        st.last_spike = ts;
    }

    // --- intelligent anomaly detection against rolling coverage-filtered MAD baselines ---
    if ts - st.last_baseline_refresh >= 3600 {
        let min_samples_per_hour = (900 / cfg.sample_secs.max(1)).max(6) as i64;
        if let Ok(cache) = baseline::load_baselines(conn, ts, 14, 6, 12, min_samples_per_hour) {
            st.baselines = cache;
        }
        st.last_baseline_refresh = ts;
    }
    detect_anomalies(
        conn,
        st,
        ts,
        &by_name,
        &top,
        &mem,
        (swap_in_kb, swap_out_kb),
        load,
        temp,
    );

    Ok(())
}

fn record_app_hourly(
    conn: &mut Connection,
    st: &mut State,
    by_name: &HashMap<String, (f64, u64)>,
    ts: i64,
) {
    let hour_ts = ts - ts.rem_euclid(3600);
    if hour_ts != st.app_accum_hour {
        let _ = flush_app_hourly(conn, st);
        st.app_accum_hour = hour_ts;
        st.last_app_flush = ts;
    }
    for (name, &(cpu, rss_kb)) in by_name {
        if rss_kb < 16_384 && cpu < 0.5 {
            continue;
        }
        let e = st.app_accum.entry(name.clone()).or_insert(AppAccum {
            samples: 0,
            rss_sum_kb: 0,
            rss_max_kb: 0,
            cpu_sum: 0.0,
            cpu_max: 0.0,
        });
        e.samples += 1;
        e.rss_sum_kb += rss_kb as i64;
        e.rss_max_kb = e.rss_max_kb.max(rss_kb as i64);
        e.cpu_sum += cpu;
        e.cpu_max = e.cpu_max.max(cpu);
    }
    if ts - st.last_app_flush >= 60 {
        let _ = flush_app_hourly(conn, st);
        st.last_app_flush = ts;
    }
}

fn flush_app_hourly(conn: &mut Connection, st: &mut State) -> rusqlite::Result<()> {
    if st.app_accum.is_empty() {
        return Ok(());
    }
    let txn = conn.transaction()?;
    for (name, acc) in st.app_accum.drain() {
        db::upsert_app_hourly(
            &txn,
            st.app_accum_hour,
            &name,
            acc.samples,
            acc.rss_sum_kb,
            acc.rss_max_kb,
            acc.cpu_sum,
            acc.cpu_max,
        )?;
    }
    txn.commit()?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn detect_anomalies(
    conn: &Connection,
    st: &mut State,
    ts: i64,
    by_name: &HashMap<String, (f64, u64)>,
    top: &[(String, f64, u64)],
    mem: &sys::Mem,
    swap_io_kb: (i64, i64),
    load: f64,
    temp: Option<f64>,
) {
    const COOLDOWN_SECS: i64 = 14_400; // 4 hours per anomaly subject

    // 1) Per-app RAM anomalies (3 consecutive ticks to ignore short blips)
    let mut active_app_keys: HashSet<String> = HashSet::new();
    for (name, &(_cpu, rss_kb)) in by_name {
        let Some(base) = st.baselines.apps.get(name) else {
            continue;
        };
        let obs_mb = rss_kb as f64 / 1024.0;
        let thresh = baseline::robust_threshold(&base.rss_mb, 4.0, 2.0, 1024.0, 0.0);
        let key = format!("app:{name}:rss_mb");
        if obs_mb >= thresh {
            active_app_keys.insert(key.clone());
            let streak = st.anomaly_streaks.entry(key.clone()).or_insert(0);
            *streak += 1;
            let last = st.last_anomaly_ts.get(&key).copied().unwrap_or(0);
            if *streak >= 3 && ts - last >= COOLDOWN_SECS {
                let z = baseline::modified_z_score(obs_mb, &base.rss_mb);
                let detail = format!(
                    "{name} RAM reached {:.1} GB ({:.0} MB) vs usual {:.1} GB median (±{:.0} MB MAD, {} covered hrs); system RAM {:.0}%, swap {:.0}%",
                    obs_mb / 1024.0,
                    obs_mb,
                    base.rss_mb.median / 1024.0,
                    base.rss_mb.mad,
                    base.rss_mb.samples,
                    mem.mem_pct,
                    mem.swap_pct
                );
                let _ = db::insert_anomaly(
                    conn,
                    ts,
                    "app",
                    name,
                    "rss_mb",
                    obs_mb,
                    base.rss_mb.median,
                    base.rss_mb.mad,
                    z,
                    &detail,
                );
                st.last_anomaly_ts.insert(key, ts);
            }
        }
    }

    // 2) System-level anomalies (6 consecutive ticks)
    let top_summary = fmt_top(top);
    let mut check_sys = |subject: &str,
                         metric: &str,
                         unit: &str,
                         obs: f64,
                         stat: Option<&baseline::RobustStat>,
                         min_ratio: f64,
                         min_abs: f64,
                         floor: f64| {
        let Some(stat) = stat else { return };
        let thresh = baseline::robust_threshold(stat, 4.0, min_ratio, min_abs, floor);
        let key = format!("sys:{subject}:{metric}");
        if obs >= thresh {
            active_app_keys.insert(key.clone());
            let streak = st.anomaly_streaks.entry(key.clone()).or_insert(0);
            *streak += 1;
            let last = st.last_anomaly_ts.get(&key).copied().unwrap_or(0);
            if *streak >= 6 && ts - last >= COOLDOWN_SECS {
                let z = baseline::modified_z_score(obs, stat);
                let swap_note = if metric == "swap_pct" {
                    let (sin, sout) = swap_io_kb;
                    if sin + sout > 0 {
                        format!(
                            " (actively swapping: {:.1} MB in / {:.1} MB out this tick)",
                            sin as f64 / 1024.0,
                            sout as f64 / 1024.0
                        )
                    } else {
                        " (swap I/O idle this tick — likely stale pages)".to_string()
                    }
                } else {
                    String::new()
                };
                let detail = format!(
                    "{subject} unusually high at {obs:.1}{unit}{swap_note} vs usual {med:.1}{unit} median (±{mad:.1}{unit} MAD, {} covered hrs); top: {top_summary}",
                    stat.samples,
                    med = stat.median,
                    mad = stat.mad
                );
                let _ = db::insert_anomaly(
                    conn,
                    ts,
                    "system",
                    subject,
                    metric,
                    obs,
                    stat.median,
                    stat.mad,
                    z,
                    &detail,
                );
                st.last_anomaly_ts.insert(key, ts);
            }
        }
    };

    check_sys("RAM", "mem_pct", "%", mem.mem_pct, st.baselines.system.mem_pct.as_ref(), 1.35, 15.0, 75.0);
    check_sys("Swap", "swap_pct", "%", mem.swap_pct, st.baselines.system.swap_pct.as_ref(), 2.0, 15.0, 25.0);
    check_sys("Load", "load1", "", load, st.baselines.system.load1.as_ref(), 2.0, 2.0, 3.0);
    if let Some(t) = temp {
        check_sys("Temp", "temp_c", "°C", t, st.baselines.system.temp_c.as_ref(), 1.15, 10.0, 70.0);
    }

    // Reset streaks for subjects that returned below threshold
    st.anomaly_streaks.retain(|k, _| active_app_keys.contains(k));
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
            mem_checkpoints: vec![(ts, p.rss_kb)],
            last_leak_ts: 0,
            suspend_secs_at_start: st.total_suspend_secs,
        });
        tp.peak_rss_kb = tp.peak_rss_kb.max(p.rss_kb);
        tp.peak_cpu = tp.peak_cpu.max(pct);

        // Monotonic memory leak detector: checkpoint every 5m and detect 3+ consecutive
        // upward steps (>=15m) without releasing memory back down.
        let last_cp_ts = tp.mem_checkpoints.last().map(|c| c.0).unwrap_or(0);
        if ts - last_cp_ts >= 300 {
            tp.mem_checkpoints.push((ts, p.rss_kb));
            if tp.mem_checkpoints.len() > 12 {
                tp.mem_checkpoints.remove(0);
            }
            if tp.mem_checkpoints.len() >= 4
                && (tp.last_leak_ts == 0 || ts - tp.last_leak_ts >= 14_400)
                && p.rss_kb >= rss_thresh_kb
                && p.rss_kb >= (tp.peak_rss_kb as f64 * 0.90) as u64
            {
                let w = &tp.mem_checkpoints[tp.mem_checkpoints.len() - 4..];
                let step_min_kb: u64 = 16 * 1024;
                let monotonic_up = w
                    .windows(2)
                    .all(|pair| pair[1].1 >= pair[0].1.saturating_add(step_min_kb));
                let total_gain = w[3].1.saturating_sub(w[0].1);
                let pct_gain = if w[0].1 > 0 {
                    total_gain as f64 / w[0].1 as f64 * 100.0
                } else {
                    0.0
                };
                if monotonic_up && total_gain >= growth_thresh_kb && pct_gain >= 40.0 {
                    let id = tp
                        .identity
                        .get_or_insert_with(|| {
                            group::process_identity(&p.name, cmdline_fn(p.pid).as_deref())
                        })
                        .clone();
                    let span_secs = (w[3].0 - w[0].0).max(60);
                    let tier = if tp.mem_checkpoints.len() >= 6
                        || (tp.mem_checkpoints.len() >= 5 && total_gain >= 512 * 1024)
                    {
                        "Confirmed sustained growth"
                    } else {
                        "Suspected leak"
                    };
                    let trace = w
                        .iter()
                        .map(|(_, kb)| format!("{} MB", kb / 1024))
                        .collect::<Vec<_>>()
                        .join(" -> ");
                    let detail = format!(
                        "{tier} without release over {}m ({} checkpoints): {trace} (+{} MB)",
                        span_secs / 60,
                        tp.mem_checkpoints.len().min(6),
                        total_gain / 1024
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
                        "leak",
                        pct,
                        p.rss_kb,
                        Some(w[0].1),
                        Some(span_secs),
                        &detail,
                    );
                    let _ = db::insert_anomaly(
                        conn,
                        ts,
                        "process",
                        &id,
                        "leak_mb",
                        p.rss_kb as f64 / 1024.0,
                        w[0].1 as f64 / 1024.0,
                        0.0,
                        pct_gain / 10.0,
                        &format!("{id} potential memory leak: {detail}"),
                    );
                    tp.last_leak_ts = ts;
                }
            }
        }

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
                let wall_dur = (ts - tp.first_seen_ts).max(1);
                let suspended_during = (st.total_suspend_secs - tp.suspend_secs_at_start)
                    .clamp(0, wall_dur.saturating_sub(1));
                let awake_dur = (wall_dur - suspended_during).max(1);
                let id = tp
                    .identity
                    .unwrap_or_else(|| group::process_identity(&tp.raw_name, None));
                let pre_note = if tp.preexisting { ", preexisting" } else { "" };
                let dur_note = if suspended_during >= 60 {
                    format!(
                        "{}m awake ({}m wall, {:.1}h suspended)",
                        (awake_dur / 60).max(1),
                        (wall_dur / 60).max(1),
                        suspended_during as f64 / 3600.0
                    )
                } else {
                    format!("{}m", (awake_dur / 60).max(1))
                };
                let detail = format!(
                    "Exited after {dur_note} ({id}, pid {}{pre_note}): peak {} MB RAM, {:.0}% CPU",
                    key.0,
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
                    Some(awake_dur),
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
        Config::for_test()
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

    #[test]
    fn anomaly_detection_requires_persistence_and_respects_cooldown() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let mut st = init_state("boot-1".into(), 36_000, &[]);
        st.baselines.apps.insert(
            "Firefox".into(),
            baseline::AppBaseline {
                rss_mb: baseline::RobustStat {
                    median: 2048.0,
                    mad: 120.0,
                    samples: 24,
                },
                cpu_pct: baseline::RobustStat {
                    median: 8.0,
                    mad: 3.0,
                    samples: 24,
                },
            },
        );

        let mut high = HashMap::new();
        high.insert("Firefox".to_string(), (25.0, 7168 * 1024)); // 7 GB vs 2 GB median
        let mut normal = HashMap::new();
        normal.insert("Firefox".to_string(), (5.0, 2100 * 1024));
        let top = vec![("Firefox".to_string(), 25.0, 7168 * 1024)];
        let mem = sys::Mem {
            mem_pct: 82.0,
            swap_pct: 12.0,
            ..Default::default()
        };

        // Single glitch tick -> reset by normal tick -> no anomaly
        detect_anomalies(&conn, &mut st, 36_010, &high, &top, &mem, (0, 0), 1.5, Some(60.0));
        detect_anomalies(&conn, &mut st, 36_020, &normal, &top, &mem, (0, 0), 1.5, Some(60.0));
        let count0: i64 = conn
            .query_row("SELECT COUNT(*) FROM anomalies", [], |r| r.get(0))
            .unwrap();
        assert_eq!(count0, 0);

        // 3 consecutive ticks -> triggers 1 anomaly; 4th tick suppressed by 4h cooldown
        detect_anomalies(&conn, &mut st, 36_030, &high, &top, &mem, (0, 0), 1.5, Some(60.0));
        detect_anomalies(&conn, &mut st, 36_040, &high, &top, &mem, (0, 0), 1.5, Some(60.0));
        detect_anomalies(&conn, &mut st, 36_050, &high, &top, &mem, (0, 0), 1.5, Some(60.0));
        detect_anomalies(&conn, &mut st, 36_060, &high, &top, &mem, (0, 0), 1.5, Some(60.0));

        let rows: Vec<(String, String, f64, f64)> = conn
            .prepare("SELECT subject, metric, observed, baseline FROM anomalies")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].0, "Firefox");
        assert_eq!(rows[0].1, "rss_mb");
        assert_eq!(rows[0].2, 7168.0);
        assert_eq!(rows[0].3, 2048.0);
    }

    #[test]
    fn app_hourly_accumulates_and_flushes_on_hour_rollover() {
        let mut conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let mut st = init_state("boot-1".into(), 3600, &[]);

        let mut by_name = HashMap::new();
        by_name.insert("zed-editor".to_string(), (2.0, 200 * 1024));
        record_app_hourly(&mut conn, &mut st, &by_name, 3610);
        record_app_hourly(&mut conn, &mut st, &by_name, 3620);
        // Hour rolls over -> flushes hour 3600
        record_app_hourly(&mut conn, &mut st, &by_name, 7200);

        let (samples, rss_max): (i64, i64) = conn
            .query_row(
                "SELECT samples, rss_max_kb FROM app_hourly WHERE hour_ts=3600 AND name='zed-editor'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(samples, 2);
        assert_eq!(rss_max, 200 * 1024);
    }

    #[test]
    fn leak_detector_flags_sustained_growth_and_ignores_released_bursts() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let cfg = test_cfg();
        let mut st = init_state("boot-1".into(), 1000, &[]);

        // Sustained monotonic leak over 15 minutes (rust-analyzer: 500 -> 720 -> 950 -> 1300 MB)
        let steps_mb = [500u64, 720, 950, 1300];
        for (i, mb) in steps_mb.iter().enumerate() {
            let ts = 1000 + (i as i64) * 300;
            let procs = vec![sys::ProcStat {
                pid: 9001,
                start_ticks: 12345,
                name: "rust-analyzer".into(),
                ticks: 100 + i as u64 * 10,
                rss_kb: mb * 1024,
            }];
            update_process_lifecycle(&conn, &cfg, &mut st, &procs, ts, 10.0, |_| None);
        }

        // Compilation burst that grows then releases memory (rustc: 300 -> 800 -> 1200 -> 350 MB)
        let burst_mb = [300u64, 800, 1200, 350];
        for (i, mb) in burst_mb.iter().enumerate() {
            let ts = 3000 + (i as i64) * 300;
            let procs = vec![sys::ProcStat {
                pid: 9002,
                start_ticks: 67890,
                name: "rustc".into(),
                ticks: 200 + i as u64 * 100,
                rss_kb: mb * 1024,
            }];
            update_process_lifecycle(&conn, &cfg, &mut st, &procs, ts, 10.0, |_| None);
        }

        let leaks: Vec<(String, String)> = conn
            .prepare("SELECT name, detail FROM proc_events WHERE kind='leak'")
            .unwrap()
            .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(leaks.len(), 1);
        assert_eq!(leaks[0].0, "rust-analyzer");
        assert!(leaks[0].1.contains("500 MB -> 720 MB -> 950 MB -> 1300 MB"));

        let leak_anom: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM anomalies WHERE metric='leak_mb'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(leak_anom, 1);
    }

    #[test]
    fn process_exit_subtracts_suspend_time_from_awake_duration() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let cfg = test_cfg();
        let mut st = init_state("boot-1".into(), 1000, &[]);

        let p1 = vec![sys::ProcStat {
            pid: 5150,
            start_ticks: 22_000,
            name: "Isolated Web Co".into(),
            ticks: 100,
            rss_kb: 400 * 1024,
        }];
        update_process_lifecycle(&conn, &cfg, &mut st, &p1, 1000, 10.0, |_| None);

        // Simulate 6 hours of suspend while process stays alive, then exits 20m after wake
        st.total_suspend_secs += 6 * 3600;
        update_process_lifecycle(&conn, &cfg, &mut st, &[], 1000 + 6 * 3600 + 1200, 10.0, |_| None);

        let (dur, identity, detail): (i64, String, String) = conn
            .query_row(
                "SELECT duration_secs, identity, detail FROM proc_events WHERE kind='stop'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(dur, 1200);
        assert_eq!(identity, "Firefox (renderer)");
        assert!(detail.contains("20m awake"));
        assert!(detail.contains("6.0h suspended"));
        assert!(detail.contains("pid 5150"));
    }
}
