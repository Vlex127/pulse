use crate::{baseline, config::Config, db, group, mailer, style, sys};
use chrono::{DateTime, Local, NaiveDate, Timelike, Weekday};
use rusqlite::{params, Connection};
use std::cmp::Ordering as Cmp;
use std::collections::HashMap;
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
    let _ = db::ensure_daily_summaries(conn, cfg.sample_secs);
    let days: Vec<(String, i64, i64)> = {
        let mut st = conn.prepare(
            "SELECT day,rx,tx FROM net_daily WHERE substr(day,1,7)=?1 ORDER BY day",
        )?;
        let v = st
            .query_map(params![month], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };
    let (mut samples, mut cpu_avg, mut cpu_peak, mut mem_peak, mut load_peak, mut temp_peak): (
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

    let mut used_summary = false;
    if samples == 0 {
        let (sum_samples, sum_cpu, sum_cpu_pk, sum_mem_pk, sum_load_pk, sum_temp_pk): (
            i64,
            f64,
            f64,
            f64,
            f64,
            Option<f64>,
        ) = conn.query_row(
            "SELECT COALESCE(SUM(samples),0),
                    COALESCE(SUM(cpu_avg * samples) / NULLIF(SUM(samples), 0), 0),
                    COALESCE(MAX(cpu_peak),0),
                    COALESCE(MAX(mem_peak),0),
                    COALESCE(MAX(load_peak),0),
                    MAX(temp_peak)
             FROM daily_summary WHERE substr(day,1,7)=?1",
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
        if sum_samples > 0 {
            samples = sum_samples;
            cpu_avg = sum_cpu;
            cpu_peak = sum_cpu_pk;
            mem_peak = sum_mem_pk;
            load_peak = sum_load_pk;
            temp_peak = sum_temp_pk;
            used_summary = true;
        }
    }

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
    let by_cpu = if used_summary {
        proc_rows(
            conn,
            "SELECT a.name, SUM(a.cpu_avg * d.samples), MAX(a.rss_peak_kb)
             FROM app_daily a
             JOIN daily_summary d ON a.day = d.day
             WHERE substr(a.day,1,7)=?1
             GROUP BY a.name ORDER BY SUM(a.cpu_avg * d.samples) DESC LIMIT 8",
            month,
        )?
    } else {
        proc_rows(
            conn,
            "SELECT name,SUM(cpu),MAX(rss_kb) FROM top_procs
             WHERE strftime('%Y-%m', ts, 'unixepoch', 'localtime')=?1
             GROUP BY name ORDER BY SUM(cpu) DESC LIMIT 8",
            month,
        )?
    };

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
            "SELECT m FROM (
               SELECT DISTINCT strftime('%Y-%m', ts, 'unixepoch', 'localtime') AS m FROM samples
               UNION
               SELECT DISTINCT substr(day,1,7) AS m FROM daily_summary
             ) WHERE m < ?1 AND m NOT IN (SELECT month FROM monthly_reports) ORDER BY m",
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

pub fn parse_iso_week(spec: &str) -> Option<(NaiveDate, NaiveDate)> {
    let (y_str, w_str) = spec.split_once("-W").or_else(|| spec.split_once("-w"))?;
    let year: i32 = y_str.parse().ok()?;
    let week: u32 = w_str.parse().ok()?;
    let mon = NaiveDate::from_isoywd_opt(year, week, Weekday::Mon)?;
    let sun = NaiveDate::from_isoywd_opt(year, week, Weekday::Sun)?;
    Some((mon, sun))
}

struct WeekApp {
    name: String,
    cpu_avg: f64,
    rss_peak_kb: i64,
}

struct WeekAgg {
    days: Vec<db::DailySummaryRow>,
    samples: i64,
    monitored_hours: f64,
    cpu_avg: f64,
    cpu_peak: f64,
    mem_avg: f64,
    mem_peak: f64,
    swap_peak: f64,
    load_peak: f64,
    temp_avg: Option<f64>,
    temp_peak: Option<f64>,
    rx_bytes: i64,
    tx_bytes: i64,
    crashes: i64,
    spikes: i64,
    anomalies: i64,
    suspends: i64,
    apps: Vec<WeekApp>,
}

fn load_week_agg(
    conn: &Connection,
    cfg: &Config,
    mon: NaiveDate,
    sun: NaiveDate,
) -> rusqlite::Result<Option<WeekAgg>> {
    let start_s = mon.format("%Y-%m-%d").to_string();
    let end_s = sun.format("%Y-%m-%d").to_string();
    let today = Local::now().format("%Y-%m-%d").to_string();

    let mut days: Vec<db::DailySummaryRow> = {
        let mut st = conn.prepare(
            "SELECT day,samples,sample_secs,cpu_avg,cpu_peak,mem_avg,mem_peak,swap_peak,
                    load_peak,temp_avg,temp_peak,rx_bytes,tx_bytes,crashes,spikes,anomalies,suspends
             FROM daily_summary WHERE day >= ?1 AND day <= ?2 ORDER BY day",
        )?;
        let v = st
            .query_map(params![start_s, end_s], |r| {
                Ok(db::DailySummaryRow {
                    day: r.get(0)?,
                    samples: r.get(1)?,
                    sample_secs: r.get(2)?,
                    cpu_avg: r.get(3)?,
                    cpu_peak: r.get(4)?,
                    mem_avg: r.get(5)?,
                    mem_peak: r.get(6)?,
                    swap_peak: r.get(7)?,
                    load_peak: r.get(8)?,
                    temp_avg: r.get(9)?,
                    temp_peak: r.get(10)?,
                    rx_bytes: r.get(11)?,
                    tx_bytes: r.get(12)?,
                    crashes: r.get(13)?,
                    spikes: r.get(14)?,
                    anomalies: r.get(15)?,
                    suspends: r.get(16)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        v
    };

    let mut app_map: HashMap<String, (f64, i64)> = HashMap::new();
    {
        let mut st = conn.prepare(
            "SELECT a.name, SUM(a.cpu_avg * d.samples), MAX(a.rss_peak_kb)
             FROM app_daily a
             JOIN daily_summary d ON a.day = d.day
             WHERE a.day >= ?1 AND a.day <= ?2
             GROUP BY a.name",
        )?;
        let rows = st.query_map(params![start_s, end_s], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?, r.get::<_, i64>(2)?))
        })?;
        for row in rows {
            let (name, cpu_weighted, rss_peak) = row?;
            let e = app_map.entry(name).or_insert((0.0, 0));
            e.0 += cpu_weighted;
            e.1 = e.1.max(rss_peak);
        }
    }

    // If `today` is inside [start_s, end_s] and not yet rolled up into daily_summary, compute live
    if today >= start_s && today <= end_s && !days.iter().any(|d| d.day == today) {
        if let Some((live_day, live_apps)) = db::compute_day_summary(conn, &today, cfg.sample_secs)? {
            for (name, cpu_avg, rss_peak, _rss_avg) in live_apps {
                let e = app_map.entry(name).or_insert((0.0, 0));
                e.0 += cpu_avg * live_day.samples as f64;
                e.1 = e.1.max(rss_peak);
            }
            days.push(live_day);
        }
    }

    if days.is_empty() {
        return Ok(None);
    }

    let mut total_samples: i64 = 0;
    let mut monitored_secs: i64 = 0;
    let mut cpu_w = 0.0f64;
    let mut mem_w = 0.0f64;
    let mut cpu_peak = 0.0f64;
    let mut mem_peak = 0.0f64;
    let mut swap_peak = 0.0f64;
    let mut load_peak = 0.0f64;
    let mut temp_w = 0.0f64;
    let mut temp_samples = 0i64;
    let mut temp_peak: Option<f64> = None;
    let (mut rx_bytes, mut tx_bytes) = (0i64, 0i64);
    let (mut crashes, mut spikes, mut anomalies, mut suspends) = (0i64, 0i64, 0i64, 0i64);

    for d in &days {
        total_samples += d.samples;
        monitored_secs += d.samples * d.sample_secs.max(1);
        cpu_w += d.cpu_avg * d.samples as f64;
        mem_w += d.mem_avg * d.samples as f64;
        cpu_peak = cpu_peak.max(d.cpu_peak);
        mem_peak = mem_peak.max(d.mem_peak);
        swap_peak = swap_peak.max(d.swap_peak);
        load_peak = load_peak.max(d.load_peak);
        if let Some(ta) = d.temp_avg {
            temp_w += ta * d.samples as f64;
            temp_samples += d.samples;
        }
        if let Some(tp) = d.temp_peak {
            temp_peak = Some(temp_peak.map_or(tp, |cur| cur.max(tp)));
        }
        rx_bytes += d.rx_bytes;
        tx_bytes += d.tx_bytes;
        crashes += d.crashes;
        spikes += d.spikes;
        anomalies += d.anomalies;
        suspends += d.suspends;
    }

    let denom = total_samples.max(1) as f64;
    let mut apps: Vec<WeekApp> = app_map
        .into_iter()
        .map(|(name, (cw, rss_peak_kb))| WeekApp {
            name,
            cpu_avg: cw / denom,
            rss_peak_kb,
        })
        .collect();
    apps.sort_by(|a, b| {
        b.rss_peak_kb
            .cmp(&a.rss_peak_kb)
            .then_with(|| b.cpu_avg.partial_cmp(&a.cpu_avg).unwrap_or(Cmp::Equal))
    });

    Ok(Some(WeekAgg {
        days,
        samples: total_samples,
        monitored_hours: monitored_secs as f64 / 3600.0,
        cpu_avg: cpu_w / denom,
        cpu_peak,
        mem_avg: mem_w / denom,
        mem_peak,
        swap_peak,
        load_peak,
        temp_avg: (temp_samples > 0).then_some(temp_w / temp_samples as f64),
        temp_peak,
        rx_bytes,
        tx_bytes,
        crashes,
        spikes,
        anomalies,
        suspends,
        apps,
    }))
}

fn pct_change(cur: f64, prev: f64) -> Option<f64> {
    if prev > 0.01 {
        Some((cur - prev) / prev * 100.0)
    } else {
        None
    }
}

fn build_week_insights(cur: &WeekAgg, prev: Option<&WeekAgg>) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(p) = prev {
        if let Some(pct) = pct_change(cur.mem_avg, p.mem_avg) {
            if pct.abs() >= 5.0 || (cur.mem_avg - p.mem_avg).abs() >= 3.0 {
                let dir = if pct >= 0.0 { "increased" } else { "decreased" };
                let mut line = format!(
                    "RAM usage {dir} {:.0}% ({:.1}% vs {:.1}% avg)",
                    pct.abs(),
                    cur.mem_avg,
                    p.mem_avg
                );
                // Find largest app RSS peak mover in the same direction
                let prev_rss: HashMap<&str, i64> =
                    p.apps.iter().map(|a| (a.name.as_str(), a.rss_peak_kb)).collect();
                if let Some((app, delta_mb)) = cur
                    .apps
                    .iter()
                    .filter_map(|a| {
                        let old = prev_rss.get(a.name.as_str()).copied().unwrap_or(0);
                        let diff_mb = (a.rss_peak_kb - old) / 1024;
                        ((pct >= 0.0 && diff_mb >= 256) || (pct < 0.0 && diff_mb <= -256))
                            .then_some((a.name.as_str(), diff_mb))
                    })
                    .max_by_key(|(_, d)| d.abs())
                {
                    let _ = write!(
                        line,
                        " — driven primarily by {app} ({:+.1} GB peak)",
                        delta_mb as f64 / 1024.0
                    );
                }
                line.push('.');
                out.push(line);
            }
        }

        if let Some(pct) = pct_change(cur.cpu_avg, p.cpu_avg) {
            if pct.abs() >= 5.0 || (cur.cpu_avg - p.cpu_avg).abs() >= 2.0 {
                let dir = if pct >= 0.0 { "increased" } else { "decreased" };
                out.push(format!(
                    "CPU consumption {dir} {:.0}% ({:.1}% vs {:.1}% avg).",
                    pct.abs(),
                    cur.cpu_avg,
                    p.cpu_avg
                ));
            }
        }

        if let (Some(ct), Some(pt)) = (cur.temp_avg, p.temp_avg) {
            if let Some(pct) = pct_change(ct, pt) {
                if pct.abs() >= 4.0 || (ct - pt).abs() >= 2.0 {
                    if pct < 0.0 {
                        out.push(format!(
                            "Temperature improved {:.0}% ({ct:.0}°C vs {pt:.0}°C avg).",
                            pct.abs()
                        ));
                    } else {
                        out.push(format!(
                            "Temperature increased {:.0}% ({ct:.0}°C vs {pt:.0}°C avg).",
                            pct.abs()
                        ));
                    }
                }
            }
        }

        if let Some(pct) = pct_change(cur.load_peak, p.load_peak) {
            if pct.abs() >= 10.0 || (cur.load_peak - p.load_peak).abs() >= 0.5 {
                let dir = if pct >= 0.0 { "increased" } else { "decreased" };
                out.push(format!(
                    "Load {dir} {:.0}% (peak {:.2} vs {:.2}).",
                    pct.abs(),
                    cur.load_peak,
                    p.load_peak
                ));
            }
        }

        let cur_mb = mb(cur.rx_bytes + cur.tx_bytes);
        let prev_mb = mb(p.rx_bytes + p.tx_bytes);
        if let Some(pct) = pct_change(cur_mb, prev_mb) {
            if pct.abs() >= 20.0 && (cur_mb - prev_mb).abs() >= 250.0 {
                let dir = if pct >= 0.0 { "up" } else { "down" };
                out.push(format!(
                    "Network traffic was {dir} {:.0}% ({:.1} GB vs {:.1} GB).",
                    pct.abs(),
                    cur_mb / 1024.0,
                    prev_mb / 1024.0
                ));
            }
        }
    } else {
        out.push(format!(
            "First week on record: CPU averaged {:.1}% (peak {:.0}%), RAM averaged {:.1}% (peak {:.0}%).",
            cur.cpu_avg, cur.cpu_peak, cur.mem_avg, cur.mem_peak
        ));
    }

    if cur.crashes == 0 && cur.anomalies == 0 {
        out.push(format!(
            "System stayed stable across {:.1}h monitored ({} day(s), {} suspend(s), {} spike(s)).",
            cur.monitored_hours,
            cur.days.len(),
            cur.suspends,
            cur.spikes
        ));
    } else {
        out.push(format!(
            "Recorded {} crash(es), {} anomaly alert(s), and {} spike(s) across {:.1}h monitored.",
            cur.crashes, cur.anomalies, cur.spikes, cur.monitored_hours
        ));
    }
    out
}

/// Build (subject, html) for one local ISO week (`YYYY-Www`). None if there is no data.
pub fn build_week(
    conn: &Connection,
    cfg: &Config,
    week: &str,
) -> rusqlite::Result<Option<(String, String)>> {
    let Some((mon, sun)) = parse_iso_week(week) else {
        return Ok(None);
    };
    let _ = db::ensure_daily_summaries(conn, cfg.sample_secs);

    let Some(cur) = load_week_agg(conn, cfg, mon, sun)? else {
        return Ok(None);
    };
    let prev_mon = mon - chrono::Duration::days(7);
    let prev_sun = sun - chrono::Duration::days(7);
    let prev = load_week_agg(conn, cfg, prev_mon, prev_sun)?;
    let insights = build_week_insights(&cur, prev.as_ref());

    let host = sys::hostname();
    let total_gb = mb(cur.rx_bytes + cur.tx_bytes) / 1024.0;
    let subject = format!(
        "[pulse] {host} {week} weekly: CPU avg {:.0}%, RAM avg {:.0}%, {:.1} GB traffic{}",
        cur.cpu_avg,
        cur.mem_avg,
        total_gb,
        if cur.crashes > 0 {
            format!(", {} crash(es)", cur.crashes)
        } else {
            String::new()
        }
    );

    let mut h = String::new();
    h.push_str(&style::doc_open());
    let meta = format!(
        "{} to {} · {:.1}h monitored ({} samples across {} day(s))",
        mon.format("%Y-%m-%d"),
        sun.format("%Y-%m-%d"),
        cur.monitored_hours,
        cur.samples,
        cur.days.len()
    );
    h.push_str(&style::header(&format!("{host} · {week} weekly"), &meta));

    style::stats(
        &mut h,
        &[
            ("CPU avg", format!("{:.1}%", cur.cpu_avg), format!("peak {:.0}%", cur.cpu_peak)),
            ("RAM avg", format!("{:.1}%", cur.mem_avg), format!("peak {:.0}%", cur.mem_peak)),
            ("Traffic", format!("{total_gb:.1} GB"), format!("{:.1}↓ / {:.1}↑", mb(cur.rx_bytes) / 1024.0, mb(cur.tx_bytes) / 1024.0)),
            ("Stability", format!("{} / {}", cur.crashes, cur.anomalies), "crashes / anomalies".into()),
        ],
    );

    h3(&mut h, "What changed & why");
    let _ = write!(
        h,
        "<ul style=\"margin:0;padding-left:18px;font-size:13px;color:{};line-height:1.6\">",
        style::INK
    );
    for line in &insights {
        let _ = write!(h, "<li style=\"padding:2px 0\">{}</li>", esc(line));
    }
    h.push_str("</ul>");

    if let Some(p) = &prev {
        h3(&mut h, "This week vs last week");
        style::table_open(&mut h);
        style::delta_head(&mut h);
        style::delta_row(&mut h, "CPU avg", cur.cpu_avg, p.cpu_avg, "%", 3.0);
        style::delta_row(&mut h, "RAM avg", cur.mem_avg, p.mem_avg, "%", 3.0);
        style::delta_row(&mut h, "RAM peak", cur.mem_peak, p.mem_peak, "%", 5.0);
        if let (Some(ct), Some(pt)) = (cur.temp_avg, p.temp_avg) {
            style::delta_row(&mut h, "Temp avg", ct, pt, "°C", 2.0);
        }
        if let (Some(ct), Some(pt)) = (cur.temp_peak, p.temp_peak) {
            style::delta_row(&mut h, "Temp peak", ct, pt, "°C", 3.0);
        }
        if cur.swap_peak > 0.0 || p.swap_peak > 0.0 {
            style::delta_row(&mut h, "Swap peak", cur.swap_peak, p.swap_peak, "%", 5.0);
        }
        style::delta_row(&mut h, "Load peak", cur.load_peak, p.load_peak, "", 0.5);
        style::delta_row(
            &mut h,
            "Traffic",
            mb(cur.rx_bytes + cur.tx_bytes),
            mb(p.rx_bytes + p.tx_bytes),
            " MB",
            250.0,
        );
        style::table_close(&mut h);
    }

    h3(&mut h, "Day by day");
    style::table_open(&mut h);
    for d in &cur.days {
        let temp_part = d
            .temp_peak
            .map(|t| format!(", {t:.0}°C"))
            .unwrap_or_default();
        kv(
            &mut h,
            &d.day,
            &format!(
                "CPU {:.1}% · RAM {:.1}% (peak {:.0}%){temp_part} · {:.0} MB",
                d.cpu_avg,
                d.mem_avg,
                d.mem_peak,
                mb(d.rx_bytes + d.tx_bytes)
            ),
        );
    }
    style::table_close(&mut h);

    if !cur.apps.is_empty() {
        h3(&mut h, "Top apps · peak RAM & CPU");
        style::table_open(&mut h);
        for a in cur.apps.iter().take(8) {
            kv(
                &mut h,
                &a.name,
                &format!("peak {} MB · {:.1}% avg CPU", a.rss_peak_kb / 1024, a.cpu_avg),
            );
        }
        style::table_close(&mut h);
    }

    let start_s = mon.format("%Y-%m-%d").to_string();
    let end_s = sun.format("%Y-%m-%d").to_string();
    let mut anom_st = conn.prepare(
        "SELECT ts, subject, detail FROM anomalies
         WHERE date(ts,'unixepoch','localtime') >= ?1 AND date(ts,'unixepoch','localtime') <= ?2
         ORDER BY ts LIMIT 12",
    )?;
    let anom_rows: Vec<(i64, String, String)> = anom_st
        .query_map(params![start_s, end_s], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if !anom_rows.is_empty() {
        h3(&mut h, &format!("Anomalies ({})", anom_rows.len()));
        style::table_open(&mut h);
        for (ts, subj, det) in &anom_rows {
            let day_clk = DateTime::from_timestamp(*ts, 0)
                .map(|d| d.with_timezone(&Local).format("%m-%d %H:%M").to_string())
                .unwrap_or_else(|| "?".into());
            kv(&mut h, &format!("{day_clk} · {subj}"), det);
        }
        style::table_close(&mut h);
    }

    style::footer(&mut h);
    h.push_str(style::doc_close());
    Ok(Some((subject, h)))
}

/// Queue a weekly report for every finished ISO week that doesn't have one yet.
pub fn enqueue_due_weeks(conn: &Connection, cfg: &Config) -> rusqlite::Result<usize> {
    let cur_week = Local::now().format("%G-W%V").to_string();
    let mut week_set = std::collections::BTreeSet::new();
    {
        let mut st = conn.prepare(
            "SELECT day FROM daily_summary
             UNION
             SELECT DISTINCT date(ts,'unixepoch','localtime') AS day FROM samples",
        )?;
        let rows = st.query_map([], |r| r.get::<_, String>(0))?;
        for day in rows.flatten() {
            if let Ok(d) = NaiveDate::parse_from_str(&day, "%Y-%m-%d") {
                let w = d.format("%G-W%V").to_string();
                if w < cur_week {
                    week_set.insert(w);
                }
            }
        }
    }
    let mut queued = 0;
    for w in week_set {
        let already: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM weekly_reports WHERE week=?1",
                params![w],
                |r| r.get(0),
            )
            .unwrap_or(1);
        if already > 0 {
            continue;
        }
        if let Some((subject, body)) = build_week(conn, cfg, &w)? {
            let now = chrono::Utc::now().timestamp();
            conn.execute(
                "INSERT INTO outbox(day,subject,body,created_ts) VALUES (?1,?2,?3,?4)",
                params![w, subject, body, now],
            )?;
            conn.execute(
                "INSERT OR IGNORE INTO weekly_reports(week,created_ts) VALUES (?1,?2)",
                params![w, now],
            )?;
            queued += 1;
        }
    }
    Ok(queued)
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
            if let Err(e) = db::ensure_daily_summaries(&conn, cfg.sample_secs) {
                eprintln!("[pulse] daily summary rollup failed: {e:?}");
            }
            match enqueue_due(&conn, &cfg) {
                Ok(n) if n > 0 => eprintln!("[pulse] queued {n} daily report(s)"),
                Ok(_) => {}
                Err(e) => {
                    eprintln!("[pulse] enqueue failed: {e:?}");
                    reopen_reporter_db(&mut conn, &cfg);
                }
            }
            match enqueue_due_weeks(&conn, &cfg) {
                Ok(n) if n > 0 => eprintln!("[pulse] queued {n} weekly report(s)"),
                Ok(_) => {}
                Err(e) => {
                    eprintln!("[pulse] weekly enqueue failed: {e:?}");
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
            if let Err(e) = db::prune(&conn, cfg.retention_days, cfg.summary_retention_days, cfg.sample_secs) {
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

    #[test]
    fn parse_iso_week_handles_valid_and_invalid() {
        let (s, e) = parse_iso_week("2026-W49").unwrap();
        assert_eq!(s.format("%Y-%m-%d").to_string(), "2026-11-30");
        assert_eq!(e.format("%Y-%m-%d").to_string(), "2026-12-06");
        assert!(parse_iso_week("2026-12").is_none());
        assert!(parse_iso_week("2026-W99").is_none());
    }

    #[test]
    fn build_week_explains_ram_cpu_temp_and_load_changes() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();

        // Week 2026-W48 (2026-11-23..29): CPU 20%, RAM 45%, Load 2.50, Temp 60C, Firefox 2000MB
        // Week 2026-W49 (2026-11-30..12-06): CPU 15.6% (-22%), RAM 54% (+20%), Load 3.15 (+26%), Temp 55.2C (-8%), Firefox 3800MB
        let w1_days = ["2026-11-23", "2026-11-24", "2026-11-25"];
        for d in w1_days {
            conn.execute(
                "INSERT INTO daily_summary(day,samples,sample_secs,cpu_avg,cpu_peak,mem_avg,mem_peak,swap_peak,load_peak,temp_avg,temp_peak,rx_bytes,tx_bytes,crashes,spikes,anomalies,suspends,updated_ts)
                 VALUES (?1, 360, 10, 20.0, 50.0, 45.0, 60.0, 0.0, 2.50, 60.0, 72.0, 100000000, 20000000, 0, 0, 0, 1, 1000)",
                params![d],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO app_daily(day,name,cpu_avg,rss_peak_kb,rss_avg_kb)
                 VALUES (?1, 'Firefox', 8.0, 2048000, 1800000)",
                params![d],
            )
            .unwrap();
        }
        let w2_days = ["2026-11-30", "2026-12-01", "2026-12-02"];
        for d in w2_days {
            conn.execute(
                "INSERT INTO daily_summary(day,samples,sample_secs,cpu_avg,cpu_peak,mem_avg,mem_peak,swap_peak,load_peak,temp_avg,temp_peak,rx_bytes,tx_bytes,crashes,spikes,anomalies,suspends,updated_ts)
                 VALUES (?1, 360, 10, 15.6, 45.0, 54.0, 76.0, 2.0, 3.15, 55.2, 68.0, 120000000, 25000000, 0, 1, 0, 2, 2000)",
                params![d],
            )
            .unwrap();
            conn.execute(
                "INSERT INTO app_daily(day,name,cpu_avg,rss_peak_kb,rss_avg_kb)
                 VALUES (?1, 'Firefox', 6.0, 3891200, 3200000)",
                params![d],
            )
            .unwrap();
        }

        let cfg = Config {
            db_path: std::path::PathBuf::from(":memory:"),
            sample_secs: 10,
            retention_days: 30,
            summary_retention_days: 365,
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
        };

        let (subject, html) = build_week(&conn, &cfg, "2026-W49").unwrap().unwrap();
        assert!(subject.contains("2026-W49 weekly"));
        assert!(html.contains("RAM usage increased 20%"));
        assert!(html.contains("Firefox"));
        assert!(html.contains("CPU consumption decreased 22%"));
        assert!(html.contains("Temperature improved 8%"));
        assert!(html.contains("Load increased 26%"));
    }

    #[test]
    fn build_month_works_after_raw_samples_pruned() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        conn.execute(
            "INSERT INTO daily_summary(day,samples,sample_secs,cpu_avg,cpu_peak,mem_avg,mem_peak,swap_peak,load_peak,temp_avg,temp_peak,rx_bytes,tx_bytes,crashes,spikes,anomalies,suspends,updated_ts)
             VALUES ('2026-10-15', 1000, 10, 18.0, 75.0, 50.0, 78.0, 0.0, 3.2, 54.0, 74.0, 500000000, 100000000, 0, 1, 0, 0, 1000)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO net_daily(day,rx,tx,updated_ts) VALUES ('2026-10-15', 500000000, 100000000, 1000)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO app_daily(day,name,cpu_avg,rss_peak_kb,rss_avg_kb) VALUES ('2026-10-15','Firefox',7.5,2500000,2000000)",
            [],
        )
        .unwrap();

        let cfg = Config {
            db_path: std::path::PathBuf::from(":memory:"),
            sample_secs: 10,
            retention_days: 30,
            summary_retention_days: 365,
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
        };
        let (subject, html) = build_month(&conn, &cfg, "2026-10").unwrap().unwrap();
        assert!(subject.contains("2026-10 monthly"));
        assert!(html.contains("Firefox"));
        assert!(html.contains("18.0% / 75%"));
    }
}
