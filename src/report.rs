use crate::{baseline, config::Config, db, group, mailer, style, sys};
use chrono::{DateTime, Local, Timelike};
use rusqlite::{params, Connection};
use std::cmp::Ordering as Cmp;
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

struct S {
    ts: i64,
    cpu: f64,
    mem: f64,
    swap: f64,
    load: f64,
    temp: Option<f64>,
    rx: i64,
    tx: i64,
}

fn esc(s: &str) -> String {
    style::esc(s)
}

fn clock(ts: i64) -> String {
    DateTime::from_timestamp(ts, 0)
        .map(|d| d.with_timezone(&Local).format("%H:%M:%S").to_string())
        .unwrap_or_else(|| "?".into())
}

fn mb(b: i64) -> f64 {
    b as f64 / 1_048_576.0
}

fn h3(h: &mut String, t: &str) {
    style::section(h, t);
}

fn kv(h: &mut String, k: &str, v: &str) {
    style::kv(h, k, v);
}

fn rows3(conn: &Connection, sql: &str, day: &str) -> rusqlite::Result<Vec<(i64, String, String)>> {
    let mut st = conn.prepare(sql)?;
    let v = st
        .query_map(params![day], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(v)
}

fn proc_rows(conn: &Connection, sql: &str, day: &str) -> rusqlite::Result<Vec<(String, f64, i64)>> {
    let mut st = conn.prepare(sql)?;
    let v = st
        .query_map(params![day], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(v)
}

/// Build (subject, html) for one local calendar day. None if there are no samples.
pub fn build_day(conn: &Connection, cfg: &Config, day: &str) -> rusqlite::Result<Option<(String, String)>> {
    let samples: Vec<S> = {
        let mut st = conn.prepare(
            "SELECT ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx FROM samples
             WHERE date(ts,'unixepoch','localtime')=?1 ORDER BY ts",
        )?;
        let v = st
            .query_map(params![day], |r| {
                Ok(S {
                    ts: r.get(0)?,
                    cpu: r.get(1)?,
                    mem: r.get(2)?,
                    swap: r.get(3)?,
                    load: r.get(4)?,
                    temp: r.get(5)?,
                    rx: r.get(6)?,
                    tx: r.get(7)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };
    if samples.is_empty() {
        return Ok(None);
    }

    let n = samples.len() as f64;
    let (mut cpu_sum, mut cpu_max, mut mem_sum, mut mem_max) = (0.0f64, 0.0f64, 0.0f64, 0.0f64);
    let (mut swap_max, mut load_max) = (0.0f64, 0.0f64);
    let (mut temp_sum, mut temp_n, mut temp_max, mut temp_ts) = (0.0f64, 0u32, 0.0f64, 0i64);
    let (mut rx_total, mut tx_total) = (0i64, 0i64);
    let mut hourly = [(0.0f64, 0.0f64, 0u32); 24];
    let mut gaps: Vec<(i64, i64)> = Vec::new();
    let gap_limit = (cfg.sample_secs * 3).max(90) as i64;
    let mut prev: Option<&S> = None;

    for s in &samples {
        cpu_sum += s.cpu;
        cpu_max = cpu_max.max(s.cpu);
        mem_sum += s.mem;
        mem_max = mem_max.max(s.mem);
        swap_max = swap_max.max(s.swap);
        load_max = load_max.max(s.load);
        if let Some(t) = s.temp {
            temp_sum += t;
            temp_n += 1;
            if t > temp_max {
                temp_max = t;
                temp_ts = s.ts;
            }
        }
        let hour = DateTime::from_timestamp(s.ts, 0)
            .map(|d| d.with_timezone(&Local).hour() as usize)
            .unwrap_or(0)
            .min(23);
        hourly[hour].0 += s.cpu;
        hourly[hour].1 += s.mem;
        hourly[hour].2 += 1;
        if let Some(p) = prev {
            if s.ts - p.ts > gap_limit {
                gaps.push((p.ts, s.ts));
            }
            if s.rx >= p.rx {
                rx_total += s.rx - p.rx;
            }
            if s.tx >= p.tx {
                tx_total += s.tx - p.tx;
            }
        }
        prev = Some(s);
    }
    let first = samples[0].ts;
    let last = samples[samples.len() - 1].ts;
    let (stored_rx, stored_tx) = db::daily_usage(conn, day);
    let (usage_rx, usage_tx) = if stored_rx == 0 && stored_tx == 0 {
        (rx_total, tx_total)
    } else {
        (stored_rx, stored_tx)
    };

    let events = rows3(
        conn,
        "SELECT ts,kind,detail FROM events WHERE date(ts,'unixepoch','localtime')=?1 ORDER BY ts",
        day,
    )?;
    let spikes = rows3(
        conn,
        "SELECT ts,reason,detail FROM spikes WHERE date(ts,'unixepoch','localtime')=?1 ORDER BY ts LIMIT 25",
        day,
    )?;
    let recorded_gaps: Vec<(i64, i64, i64, String, String)> = {
        let mut st = conn.prepare(
            "SELECT start_ts,end_ts,duration_secs,kind,detail FROM monitoring_gaps
             WHERE date(end_ts,'unixepoch','localtime')=?1 ORDER BY end_ts LIMIT 20",
        )?;
        let v = st
            .query_map(params![day], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };
    let proc_events: Vec<(i64, String, String, String)> = {
        let mut st = conn.prepare(
            "SELECT ts,kind,identity,detail FROM proc_events
             WHERE date(ts,'unixepoch','localtime')=?1 ORDER BY ts DESC LIMIT 20",
        )?;
        let v = st
            .query_map(params![day], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };
    let anomalies: Vec<(i64, String, String, String)> = {
        let mut st = conn.prepare(
            "SELECT ts,scope,subject,detail FROM anomalies
             WHERE date(ts,'unixepoch','localtime')=?1 ORDER BY ts LIMIT 25",
        )?;
        let v = st
            .query_map(params![day], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };
    let mut all_cpu = group::merge(proc_rows(
        conn,
        "SELECT name,SUM(cpu),MAX(rss_kb) FROM top_procs
         WHERE date(ts,'unixepoch','localtime')=?1 GROUP BY name ORDER BY SUM(cpu) DESC LIMIT 80",
        day,
    )?);
    all_cpu.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(Cmp::Equal));
    let today_procs: Vec<(String, f64)> = all_cpu.iter().map(|(nm, c, _)| (nm.clone(), c / n)).collect();
    let by_cpu: Vec<(String, f64, i64)> = all_cpu.into_iter().take(8).collect();

    let mut by_mem = group::merge(proc_rows(
        conn,
        "SELECT name,SUM(cpu),MAX(rss_kb) FROM top_procs
         WHERE date(ts,'unixepoch','localtime')=?1 GROUP BY name ORDER BY MAX(rss_kb) DESC LIMIT 80",
        day,
    )?);
    by_mem.sort_by(|a, b| b.2.cmp(&a.2));
    by_mem.truncate(5);

    let min_samples = (3600 / cfg.sample_secs.max(1)) as i64;
    let base = baseline::load(conn, day, min_samples)?;
    let base_data = baseline::data_mb(conn, day)?;
    let base_procs = baseline::proc_avg(conn, day)?;

    let host = sys::hostname();
    let crashed = events.iter().any(|e| e.1 == "system_crash");
    let cpu_avg = cpu_sum / n;
    let subject = format!(
        "[pulse] {host} {day}: CPU avg {:.0}%, RAM peak {:.0}%{}{}",
        cpu_avg,
        mem_max,
        if temp_n > 0 { format!(", {temp_max:.0}°C peak") } else { String::new() },
        if crashed { " - CRASH" } else { "" }
    );

    let mut h = String::new();
    h.push_str(&style::doc_open());
    let meta = format!(
        "{} samples · {} to {} · every {}s",
        samples.len(),
        clock(first),
        clock(last),
        cfg.sample_secs
    );
    h.push_str(&style::header(&format!("{host} · {day}"), &meta));

    h3(&mut h, "Crashes & events");
    if events.is_empty() {
        style::note(&mut h, "Nothing unusual recorded.", style::GOOD);
    }
    for (ts, kind, detail) in &events {
        let _ = write!(
            h,
            "<div style=\"background:{};border-left:3px solid {};border-radius:8px;\
             padding:12px;margin:0 0 8px\">\
             <div style=\"font-size:13px;font-weight:500;color:{}\">{} · {}</div>\
             <pre style=\"white-space:pre-wrap;margin:6px 0 0;font-size:12px;font-family:{};\
             color:{}\">{}</pre></div>",
            style::SURFACE,
            style::WARN,
            style::INK,
            clock(*ts),
            esc(kind),
            style::MONO,
            style::MUTED,
            esc(detail)
        );
    }

    h3(&mut h, "Summary");
    style::table_open(&mut h);
    kv(&mut h, "CPU avg / peak", &format!("{:.1}% / {:.0}%", cpu_avg, cpu_max));
    kv(&mut h, "RAM avg / peak", &format!("{:.1}% / {:.0}%", mem_sum / n, mem_max));
    kv(&mut h, "Swap peak", &format!("{swap_max:.0}%"));
    kv(&mut h, "Load (1 min) peak", &format!("{load_max:.2}"));
    if temp_n > 0 {
        kv(
            &mut h,
            "Temp avg / peak",
            &format!("{:.0}°C / {:.0}°C at {}", temp_sum / temp_n as f64, temp_max, clock(temp_ts)),
        );
    }
    style::table_close(&mut h);

    match &base {
        Some(b) => {
            h3(&mut h, &format!("Today vs your usual · {} day(s)", b.days));
            let today = baseline::Today {
                cpu_avg,
                mem_avg: mem_sum / n,
                mem_peak: mem_max,
                temp_avg: if temp_n > 0 { Some(temp_sum / temp_n as f64) } else { None },
                temp_peak: if temp_n > 0 { Some(temp_max) } else { None },
                load_peak: load_max,
                data_mb: mb(usage_rx + usage_tx),
                proc_avg: today_procs,
            };
            h.push_str(&baseline::render(&today, b, base_data, &base_procs));
        }
        None => {
            h3(&mut h, "Today vs your usual");
            style::note(
                &mut h,
                "Not enough history yet, needs one full previous day.",
                style::MUTED,
            );
        }
    }

    h3(&mut h, "Data usage today");
    style::table_open(&mut h);
    kv(&mut h, "Downloaded", &format!("{:.1} MB", mb(usage_rx)));
    kv(&mut h, "Uploaded", &format!("{:.1} MB", mb(usage_tx)));
    style::table_close(&mut h);

    h3(&mut h, "Monitoring gaps");
    if recorded_gaps.is_empty() && gaps.is_empty() {
        style::note(&mut h, "No gaps, the daemon was awake the whole day.", style::GOOD);
    } else if !recorded_gaps.is_empty() {
        let _ = write!(
            h,
            "<ul style=\"margin:0;padding-left:18px;font-size:13px;color:{}\">",
            style::INK
        );
        for (a, b, dur, kind, detail) in recorded_gaps.iter().take(12) {
            let label = match kind.as_str() {
                "suspend" => "suspended",
                "system_crash" => "system crash",
                "daemon_failure" => "daemon failure",
                "daemon_stopped" => "daemon stopped",
                "clean_shutdown" => "powered off",
                "stall" => "collector stall",
                other => other,
            };
            let _ = write!(
                h,
                "<li style=\"padding:2px 0\">{} &rarr; {} ({} min) &mdash; <b>{}</b>: {}</li>",
                clock(*a),
                clock(*b),
                (dur / 60).max(1),
                esc(label),
                esc(detail)
            );
        }
        h.push_str("</ul>");
    } else {
        let _ = write!(
            h,
            "<ul style=\"margin:0;padding-left:18px;font-size:13px;color:{}\">",
            style::INK
        );
        for (a, b) in gaps.iter().take(12) {
            let _ = write!(
                h,
                "<li style=\"padding:2px 0\">{} &rarr; {} ({} min)</li>",
                clock(*a),
                clock(*b),
                (b - a) / 60
            );
        }
        h.push_str("</ul>");
    }

    if !proc_events.is_empty() {
        h3(&mut h, &format!("Process lifecycle ({})", proc_events.len()));
        style::table_open(&mut h);
        for (ts, kind, identity, detail) in proc_events.iter().rev() {
            kv(
                &mut h,
                &format!("{} · {} · {}", clock(*ts), kind, identity),
                detail,
            );
        }
        style::table_close(&mut h);
    }

    h3(&mut h, &format!("Spikes ({})", spikes.len()));
    if spikes.is_empty() {
        style::note(&mut h, "None over thresholds.", style::GOOD);
    } else {
        let _ = write!(
            h,
            "<div style=\"background:{};border:1px solid {};border-radius:10px;\
             padding:12px;white-space:pre-wrap;font-family:{};font-size:12px;\
             color:{};line-height:1.5\">",
            style::SURFACE,
            style::LINE,
            style::MONO,
            style::MUTED
        );
        for (ts, reason, detail) in &spikes {
            let _ = writeln!(h, "{}  {}\n    {}", clock(*ts), esc(reason), esc(detail));
        }
        h.push_str("</div>");
    }

    if !anomalies.is_empty() {
        h3(&mut h, &format!("Anomalies ({})", anomalies.len()));
        style::table_open(&mut h);
        for (ts, scope, subject, detail) in &anomalies {
            kv(&mut h, &format!("{} · {scope} · {subject}", clock(*ts)), detail);
        }
        style::table_close(&mut h);
    }

    let incidents = build_incident_notes(&samples, &spikes, &anomalies, &proc_events);
    if !incidents.is_empty() {
        h3(&mut h, "What happened");
        let _ = write!(
            h,
            "<ul style=\"margin:0;padding-left:18px;font-size:13px;color:{};line-height:1.5\">",
            style::INK
        );
        for line in &incidents {
            let _ = write!(h, "<li style=\"padding:2px 0\">{}</li>", esc(line));
        }
        h.push_str("</ul>");
    }

    h3(&mut h, "Who used your CPU · 100% = one core");
    style::table_open(&mut h);
    for (name, sum, rss) in &by_cpu {
        kv(
            &mut h,
            name,
            &format!("{:.1}% avg, peak RAM {} MB", sum / n, rss / 1024),
        );
    }
    style::table_close(&mut h);

    h3(&mut h, "Biggest RAM users · peak");
    style::table_open(&mut h);
    for (name, _, rss) in &by_mem {
        kv(&mut h, name, &format!("{} MB", rss / 1024));
    }
    style::table_close(&mut h);

    h3(&mut h, "Hour by hour");
    style::table_open(&mut h);
    let _ = write!(
        h,
        "<tr style=\"font-size:11px;color:{}\">\
         <td style=\"padding:0 12px 6px\"></td><td style=\"padding:0 8px 6px\">CPU</td>\
         <td style=\"padding:0 12px 6px\"></td><td style=\"padding:0 8px 6px\">RAM</td>\
         <td style=\"padding:0 12px 6px\"></td></tr>",
        style::FAINT
    );
    for (hr, (c, m, cnt)) in hourly.iter().enumerate() {
        if *cnt == 0 {
            continue;
        }
        let c = c / *cnt as f64;
        let m = m / *cnt as f64;
        let _ = write!(
            h,
            "<tr>\
             <td style=\"padding:6px 12px;font-family:{};font-size:12px;color:{};\
             border-bottom:1px solid {}\">{hr:02}</td>\
             <td style=\"padding:6px 8px;width:38%;border-bottom:1px solid {}\">{}</td>\
             <td align=\"right\" style=\"padding:6px 12px;font-size:12px;color:{};\
             font-variant-numeric:tabular-nums;border-bottom:1px solid {}\">{c:.0}%</td>\
             <td style=\"padding:6px 8px;width:32%;border-bottom:1px solid {}\">{}</td>\
             <td align=\"right\" style=\"padding:6px 12px;font-size:12px;color:{};\
             font-variant-numeric:tabular-nums;border-bottom:1px solid {}\">{m:.0}%</td></tr>",
            style::MONO,
            style::MUTED,
            style::LINE,
            style::LINE,
            style::bar(c, style::ACCENT),
            style::INK,
            style::LINE,
            style::LINE,
            style::bar(m, style::MUTED),
            style::MUTED,
            style::LINE
        );
    }
    style::table_close(&mut h);
    style::footer(&mut h);
    h.push_str(style::doc_close());

    Ok(Some((subject, h)))
}

/// Build (subject, html) for one local calendar month. None if there is no data.
pub fn build_month(
    conn: &Connection,
    cfg: &Config,
    month: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    let days: Vec<(String, i64, i64)> = {
        let mut st = conn.prepare(
            "SELECT day,rx,tx FROM net_daily WHERE substr(day,1,7)=?1 ORDER BY day",
        )?;
        let v = st
            .query_map(params![month], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };
    let (samples, cpu_avg, cpu_peak, mem_peak, load_peak, temp_peak): (
        i64,
        f64,
        f64,
        f64,
        f64,
        Option<f64>,
    ) = conn.query_row(
        "SELECT COUNT(*), COALESCE(AVG(cpu),0), COALESCE(MAX(cpu),0),
                COALESCE(MAX(mem_pct),0), COALESCE(MAX(load1),0), MAX(temp)
         FROM samples WHERE strftime('%Y-%m', ts, 'unixepoch', 'localtime')=?1",
        params![month],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
            ))
        },
    )?;
    if samples == 0 && days.is_empty() {
        return Ok(None);
    }
    let events: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE strftime('%Y-%m', ts, 'unixepoch', 'localtime')=?1",
            params![month],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let crashes: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE kind='system_crash'
             AND strftime('%Y-%m', ts, 'unixepoch', 'localtime')=?1",
            params![month],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let spikes: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM spikes WHERE strftime('%Y-%m', ts, 'unixepoch', 'localtime')=?1",
            params![month],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let by_cpu = proc_rows(
        conn,
        "SELECT name,SUM(cpu),MAX(rss_kb) FROM top_procs
         WHERE strftime('%Y-%m', ts, 'unixepoch', 'localtime')=?1
         GROUP BY name ORDER BY SUM(cpu) DESC LIMIT 8",
        month,
    )?;

    let down: i64 = days.iter().map(|d| d.1).sum();
    let up: i64 = days.iter().map(|d| d.2).sum();
    let host = sys::hostname();
    let subject = format!(
        "[pulse] {host} {month} monthly: {:.1} GB down / {:.1} GB up, CPU avg {:.0}%, {crashes} crashes",
        mb(down) / 1024.0,
        mb(up) / 1024.0,
        cpu_avg
    );

    let mut h = String::new();
    h.push_str(&style::doc_open());
    let meta = format!(
        "{samples} samples across {} day(s) · every {}s",
        days.len(),
        cfg.sample_secs
    );
    h.push_str(&style::header(&format!("{host} · {month} monthly"), &meta));

    h3(&mut h, "Data usage");
    style::table_open(&mut h);
    kv(
        &mut h,
        "Total down / up",
        &format!("{:.1} GB / {:.1} GB", mb(down) / 1024.0, mb(up) / 1024.0),
    );
    for (day, rx, tx) in &days {
        kv(
            &mut h,
            day,
            &format!("{:.1} MB down / {:.1} MB up", mb(*rx), mb(*tx)),
        );
    }
    style::table_close(&mut h);

    h3(&mut h, "Summary");
    style::table_open(&mut h);
    kv(
        &mut h,
        "CPU avg / peak",
        &format!("{cpu_avg:.1}% / {cpu_peak:.0}%"),
    );
    kv(&mut h, "RAM peak", &format!("{mem_peak:.0}%"));
    kv(&mut h, "Load peak", &format!("{load_peak:.2}"));
    if let Some(t) = temp_peak {
        kv(&mut h, "Temp peak", &format!("{t:.0}°C"));
    }
    kv(
        &mut h,
        "Events / crashes / spikes",
        &format!("{events} / {crashes} / {spikes}"),
    );
    style::table_close(&mut h);

    h3(&mut h, "Who used your CPU");
    style::table_open(&mut h);
    for (name, sum, rss) in &by_cpu {
        kv(
            &mut h,
            name,
            &format!("{:.1}% avg, peak RAM {} MB", sum / samples.max(1) as f64, rss / 1024),
        );
    }
    style::table_close(&mut h);
    style::footer(&mut h);
    h.push_str(style::doc_close());

    Ok(Some((subject, h)))
}

/// Queue a monthly report for every finished month that doesn't have one yet.
pub fn enqueue_due_months(conn: &Connection, cfg: &Config) -> rusqlite::Result<usize> {
    let month = Local::now().format("%Y-%m").to_string();
    let months: Vec<String> = {
        let mut st = conn.prepare(
            "SELECT DISTINCT strftime('%Y-%m', ts, 'unixepoch', 'localtime') AS m FROM samples
             WHERE m < ?1 AND m NOT IN (SELECT month FROM monthly_reports) ORDER BY m",
        )?;
        let v = st
            .query_map(params![month], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };
    let mut n = 0;
    for m in months {
        if let Some((subject, body)) = build_month(conn, cfg, &m)? {
            let now = chrono::Utc::now().timestamp();
            conn.execute(
                "INSERT INTO outbox(day,subject,body,created_ts) VALUES (?1,?2,?3,?4)",
                params![m, subject, body, now],
            )?;
            conn.execute(
                "INSERT OR IGNORE INTO monthly_reports(month,created_ts) VALUES (?1,?2)",
                params![m, now],
            )?;
            n += 1;
        }
    }
    Ok(n)
}

/// Queue a one-off data usage alert the first time today's traffic crosses the limit.
pub fn enqueue_data_alerts(conn: &Connection, cfg: &Config) -> rusqlite::Result<usize> {
    if cfg.data_alert_gb <= 0.0 {
        return Ok(0);
    }
    let day = Local::now().format("%Y-%m-%d").to_string();
    let already: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM data_alerts WHERE day=?1",
            params![day],
            |r| r.get(0),
        )
        .unwrap_or(1);
    if already > 0 {
        return Ok(0);
    }
    let (rx, tx) = db::daily_usage(conn, &day);
    let down_gb = mb(rx) / 1024.0;
    let up_gb = mb(tx) / 1024.0;
    let total_gb = mb(rx.saturating_add(tx)) / 1024.0;
    if total_gb < cfg.data_alert_gb {
        return Ok(0);
    }

    let host = sys::hostname();
    let subject = format!("[pulse] DATA ALERT: {host} used {total_gb:.1} GB on {day}");
    let mut h = String::new();
    h.push_str(&style::doc_open());
    h.push_str(&style::header("Data usage alert", &day));
    style::note(
        &mut h,
        &format!(
            "This is a data alert, not your daily report. {host} crossed the {:.1} GB daily limit.",
            cfg.data_alert_gb
        ),
        style::WARN,
    );
    style::table_open(&mut h);
    kv(
        &mut h,
        "Used today (down + up)",
        &format!("{total_gb:.2} GB"),
    );
    kv(&mut h, "Downloaded", &format!("{down_gb:.2} GB"));
    kv(&mut h, "Uploaded", &format!("{up_gb:.2} GB"));
    kv(&mut h, "Limit", &format!("{:.1} GB", cfg.data_alert_gb));
    kv(
        &mut h,
        "Detected at",
        &Local::now().format("%Y-%m-%d %H:%M:%S").to_string(),
    );
    style::table_close(&mut h);
    style::footer(&mut h);
    h.push_str(style::doc_close());

    let now = chrono::Utc::now().timestamp();
    let txn = conn.unchecked_transaction()?;
    txn.execute(
        "INSERT INTO outbox(day,subject,body,created_ts) VALUES (?1,?2,?3,?4)",
        params![format!("alert-{day}"), subject, h, now],
    )?;
    txn.execute(
        "INSERT INTO data_alerts(day,created_ts) VALUES (?1,?2)",
        params![day, now],
    )?;
    txn.commit()?;
    Ok(1)
}

/// Queue a report for every finished day that doesn't have one yet (catches up after downtime).
pub fn enqueue_due(conn: &Connection, cfg: &Config) -> rusqlite::Result<usize> {
    let today = Local::now().format("%Y-%m-%d").to_string();
    let days: Vec<String> = {
        let mut st = conn.prepare(
            "SELECT DISTINCT d FROM (SELECT date(ts,'unixepoch','localtime') AS d FROM samples)
             WHERE d < ?1 AND d NOT IN (SELECT day FROM reports) ORDER BY d",
        )?;
        let v = st
            .query_map(params![today], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };
    let mut n = 0;
    for day in days {
        if let Some((subject, body)) = build_day(conn, cfg, &day)? {
            let now = chrono::Utc::now().timestamp();
            conn.execute(
                "INSERT INTO outbox(day,subject,body,created_ts) VALUES (?1,?2,?3,?4)",
                params![day, subject, body, now],
            )?;
            conn.execute(
                "INSERT OR IGNORE INTO reports(day,created_ts) VALUES (?1,?2)",
                params![day, now],
            )?;
            n += 1;
        }
    }
    Ok(n)
}

fn reopen_reporter_db(conn: &mut Connection, cfg: &Config) {
    match db::open(&cfg.db_path) {
        Ok(c) => {
            *conn = c;
            eprintln!("[pulse] reporter reopened database");
        }
        Err(e) => eprintln!("[pulse] reporter reopen failed: {e:?}"),
    }
}

/// Background loop: queue finished days, send the outbox with backoff, prune old data.
pub fn run_reporter(cfg: Config, running: Arc<AtomicBool>) {
    let mut conn = loop {
        match db::open(&cfg.db_path) {
            Ok(c) => break c,
            Err(e) => {
                eprintln!("[pulse] reporter can't open db: {e}");
                if !running.load(Ordering::SeqCst) {
                    return;
                }
                thread::sleep(Duration::from_secs(5));
            }
        }
    };

    let start = Instant::now();
    let mut next_enqueue = start;
    let mut next_send = start;
    let mut next_prune = start + Duration::from_secs(3600);
    let mut backoff = 60u64;
    let mut warned = false;

    while running.load(Ordering::SeqCst) {
        let now = Instant::now();

        if now >= next_enqueue {
            match enqueue_due(&conn, &cfg) {
                Ok(n) if n > 0 => eprintln!("[pulse] queued {n} daily report(s)"),
                Ok(_) => {}
                Err(e) => {
                    eprintln!("[pulse] enqueue failed: {e:?}");
                    reopen_reporter_db(&mut conn, &cfg);
                }
            }
            match enqueue_due_months(&conn, &cfg) {
                Ok(n) if n > 0 => eprintln!("[pulse] queued {n} monthly report(s)"),
                Ok(_) => {}
                Err(e) => {
                    eprintln!("[pulse] monthly enqueue failed: {e:?}");
                    reopen_reporter_db(&mut conn, &cfg);
                }
            }
            next_enqueue = now + Duration::from_secs(600);
        }

        if now >= next_prune {
            if let Err(e) = db::prune(&conn, cfg.retention_days) {
                eprintln!("[pulse] prune failed: {e}");
            }
            next_prune = now + Duration::from_secs(86_400);
        }

        match enqueue_data_alerts(&conn, &cfg) {
            Ok(n) if n > 0 => {
                eprintln!("[pulse] queued data alert");
                next_send = now;
            }
            Ok(_) => {}
            Err(e) => eprintln!("[pulse] data alert check failed: {e:?}"),
        }

        if now >= next_send {
            if cfg.mail_ready() {
                match mailer::flush_outbox(&conn, &cfg) {
                    mailer::Flush::Done => {
                        backoff = 60;
                        next_send = now + Duration::from_secs(60);
                    }
                    mailer::Flush::Failed => {
                        next_send = now + Duration::from_secs(backoff);
                        backoff = (backoff * 2).min(900);
                    }
                }
            } else {
                if !warned {
                    eprintln!("[pulse] SMTP not configured; reports will stay queued in the DB");
                    warned = true;
                }
                next_send = now + Duration::from_secs(60);
            }
        }

        thread::sleep(Duration::from_secs(1));
    }
}

fn build_incident_notes(
    samples: &[S],
    spikes: &[(i64, String, String)],
    anomalies: &[(i64, String, String, String)],
    proc_events: &[(i64, String, String, String)],
) -> Vec<String> {
    let mut triggers: Vec<(i64, String, String)> = Vec::new();
    for (ts, reason, detail) in spikes {
        triggers.push((*ts, format!("{reason} spike detected"), detail.clone()));
    }
    for (ts, _scope, subject, detail) in anomalies {
        triggers.push((*ts, format!("{subject} anomaly detected"), detail.clone()));
    }
    triggers.sort_by_key(|x| x.0);

    let mut notes = Vec::new();
    let mut last_cluster_ts: Option<i64> = None;

    for (ts, headline, detail) in triggers {
        if last_cluster_ts.is_some_and(|prev| ts - prev < 600) {
            continue;
        }
        last_cluster_ts = Some(ts);

        let mut parts = vec![format!("{} — {headline}", clock(ts))];

        // Correlated process lifecycle events within ±5 minutes
        for (pts, kind, identity, pdetail) in proc_events {
            if (*pts - ts).abs() <= 300 && (kind == "growth" || kind == "start") {
                parts.push(format!("{identity} {kind}: {pdetail}"));
                if parts.len() >= 4 {
                    break;
                }
            }
        }

        // Active apps from spike snapshot (fmt_top format: "name X% / Y MB; ...")
        let mut active: Vec<String> = Vec::new();
        for chunk in detail.split(';') {
            let c = chunk.trim();
            if let Some(pct_idx) = c.find('%') {
                let before_pct = c[..pct_idx].trim();
                let raw_name = before_pct
                    .rsplit_once(' ')
                    .map(|(nm, _)| nm.trim())
                    .unwrap_or(before_pct);
                let canon = group::canonical(raw_name);
                if !canon.is_empty() && !active.contains(&canon) {
                    active.push(canon);
                }
            }
            if active.len() >= 3 {
                break;
            }
        }
        if detail.contains(" / ") && !active.is_empty() {
            parts.push(format!("{} were active", active.join(", ")));
        }

        // Temperature & memory trend around trigger
        let pre_temp: Vec<f64> = samples
            .iter()
            .filter(|s| s.ts >= ts - 300 && s.ts < ts - 30)
            .filter_map(|s| s.temp)
            .collect();
        let win_temp_max = samples
            .iter()
            .filter(|s| (s.ts - ts).abs() <= 180)
            .filter_map(|s| s.temp)
            .fold(f64::NEG_INFINITY, f64::max);
        if !pre_temp.is_empty() && win_temp_max.is_finite() {
            let pre_avg = pre_temp.iter().sum::<f64>() / pre_temp.len() as f64;
            if win_temp_max - pre_avg >= 5.0 {
                parts.push(format!(
                    "temperature increased ({pre_avg:.0}°C to {win_temp_max:.0}°C)"
                ));
            }
        }

        let post_mem: Vec<f64> = samples
            .iter()
            .filter(|s| s.ts > ts && s.ts <= ts + 600)
            .map(|s| s.mem)
            .collect();
        if !post_mem.is_empty() {
            let post_avg = post_mem.iter().sum::<f64>() / post_mem.len() as f64;
            if post_avg >= 75.0 {
                parts.push(format!(
                    "memory pressure remained elevated afterward ({post_avg:.0}% avg)"
                ));
            }
        }

        notes.push(parts.join("; "));
        if notes.len() >= 8 {
            break;
        }
    }
    notes
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn incident_notes_correlate_spike_temp_and_post_memory() {
        let samples = vec![
            S { ts: 1000, cpu: 15.0, mem: 55.0, swap: 0.0, load: 1.0, temp: Some(58.0), rx: 0, tx: 0 },
            S { ts: 1180, cpu: 92.0, mem: 80.0, swap: 5.0, load: 4.0, temp: Some(79.0), rx: 0, tx: 0 },
            S { ts: 1300, cpu: 20.0, mem: 82.0, swap: 5.0, load: 1.5, temp: Some(66.0), rx: 0, tx: 0 },
        ];
        let spikes = vec![(
            1180,
            "CPU 92%".into(),
            "opencode 140% / 3600 MB; node 45% / 900 MB; Isolated Web Co 24% / 4760 MB".into(),
        )];
        let proc_events = vec![(
            1170,
            "growth".into(),
            "Firefox".into(),
            "Memory grew 2000 MB -> 4500 MB (+2500 MB)".into(),
        )];
        let notes = build_incident_notes(&samples, &spikes, &[], &proc_events);
        assert_eq!(notes.len(), 1);
        assert!(notes[0].contains("CPU 92% spike detected"));
        assert!(notes[0].contains("Firefox growth"));
        assert!(notes[0].contains("opencode, Node, Firefox were active"));
        assert!(notes[0].contains("temperature increased (58°C to 79°C)"));
        assert!(notes[0].contains("memory pressure remained elevated afterward (82% avg)"));
    }
}
