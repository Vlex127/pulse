//! Standalone, offline-first interactive HTML dashboard exporter (`pulse dashboard`).
use crate::{config::Config, group, style, sys};
use chrono::{DateTime, Local, NaiveDate, NaiveTime, TimeZone};
use rusqlite::{params, Connection};
use std::collections::HashMap;
use std::fmt::Write as _;

struct SeriesPoint {
    ts: i64,
    cpu_avg: f64,
    cpu_max: f64,
    mem_avg: f64,
    mem_max: f64,
    swap_avg: f64,
    swap_max: f64,
    load_avg: f64,
    temp_avg: Option<f64>,
    temp_max: Option<f64>,
}

struct SpikePoint {
    ts: i64,
    reason: String,
    detail: String,
    procs: Vec<(String, f64, i64)>,
}

struct AnomalyPoint {
    ts: i64,
    scope: String,
    subject: String,
    metric: String,
    observed: f64,
    baseline: f64,
    detail: String,
}

struct EventPoint {
    ts: i64,
    kind: String,
    detail: String,
}

struct GapPoint {
    start_ts: i64,
    end_ts: i64,
    duration_secs: i64,
    kind: String,
    detail: String,
}

struct BootRow {
    boot_id: String,
    kernel_boot_ts: i64,
    first_seen_ts: i64,
    last_seen_ts: i64,
    ended_ts: Option<i64>,
    end_reason: String,
    daemon_restarts: i64,
    daemon_failures: i64,
    suspend_count: i64,
    suspend_secs: i64,
}

struct ProcEventRow {
    ts: i64,
    pid: i64,
    name: String,
    identity: String,
    kind: String,
    cpu: f64,
    rss_mb: i64,
    detail: String,
}

struct SnapPoint {
    ts: i64,
    procs: Vec<(String, f64, i64)>,
}

/// Resolve a range string (`24h`, `7d`, `30d`, `90d`, `all`, or `YYYY-MM-DD`) into `(start_ts, end_ts, label)`.
pub fn resolve_range(conn: &Connection, spec: &str) -> Result<(i64, i64, String), String> {
    if let Ok(day) = NaiveDate::parse_from_str(spec, "%Y-%m-%d") {
        let start_dt = day.and_time(NaiveTime::MIN);
        let end_dt = day.and_hms_opt(23, 59, 59).ok_or("invalid time")?;
        let start_ts = Local
            .from_local_datetime(&start_dt)
            .single()
            .or_else(|| Local.from_local_datetime(&start_dt).earliest())
            .ok_or("cannot resolve local start time")?
            .timestamp();
        let end_ts = Local
            .from_local_datetime(&end_dt)
            .single()
            .or_else(|| Local.from_local_datetime(&end_dt).latest())
            .ok_or("cannot resolve local end time")?
            .timestamp();
        return Ok((start_ts, end_ts, spec.to_string()));
    }

    let latest_sample: Option<i64> = conn
        .query_row("SELECT MAX(ts) FROM samples", [], |r| r.get(0))
        .ok()
        .flatten();
    let anchor = latest_sample.unwrap_or_else(|| chrono::Utc::now().timestamp());

    match spec {
        "24h" => Ok((anchor - 86_400, anchor, "last 24h".into())),
        "7d" => Ok((anchor - 7 * 86_400, anchor, "last 7d".into())),
        "30d" => Ok((anchor - 30 * 86_400, anchor, "last 30d".into())),
        "90d" => Ok((anchor - 90 * 86_400, anchor, "last 90d".into())),
        "all" => {
            let earliest: Option<i64> = conn
                .query_row("SELECT MIN(ts) FROM samples", [], |r| r.get(0))
                .ok()
                .flatten();
            let start = earliest.unwrap_or(anchor - 86_400);
            Ok((start, anchor, "all history".into()))
        }
        _ => Err(format!(
            "unknown range '{spec}' (use 24h, 7d, 30d, 90d, all, or YYYY-MM-DD)"
        )),
    }
}

/// Build raw JSON payload for a requested range (used by both static export and `pulse serve`).
pub fn build_payload_json(
    conn: &Connection,
    cfg: &Config,
    range_spec: &str,
) -> Result<Option<(String, String, String)>, String> {
    let (start_ts, end_ts, label) = resolve_range(conn, range_spec)?;
    let span = (end_ts - start_ts).max(1);
    let bucket_secs: i64 = if span <= 86_400 {
        cfg.sample_secs.max(10) as i64
    } else {
        (span / 800).max(60)
    };

    let series = load_series(conn, start_ts, end_ts, bucket_secs).map_err(|e| e.to_string())?;
    let day_summaries =
        load_summary_fallback(conn, start_ts, end_ts, &series).map_err(|e| e.to_string())?;
    if series.is_empty() && day_summaries.is_empty() {
        return Ok(None);
    }

    let spikes = load_spikes(conn, start_ts, end_ts).map_err(|e| e.to_string())?;
    let anomalies = load_anomalies(conn, start_ts, end_ts).map_err(|e| e.to_string())?;
    let events = load_events(conn, start_ts, end_ts).map_err(|e| e.to_string())?;
    let gaps = load_gaps(conn, start_ts, end_ts).map_err(|e| e.to_string())?;
    let boots = load_boots(conn).map_err(|e| e.to_string())?;
    let proc_events = load_proc_events(conn, start_ts, end_ts).map_err(|e| e.to_string())?;
    let snapshots =
        load_proc_snapshots(conn, start_ts, end_ts, bucket_secs).map_err(|e| e.to_string())?;

    let host = sys::hostname();
    let all_points: Vec<SeriesPoint> = if !series.is_empty() {
        series
    } else {
        day_summaries
    };

    let data_json = serialize_payload(
        &host,
        &label,
        start_ts,
        end_ts,
        bucket_secs,
        &all_points,
        &spikes,
        &anomalies,
        &events,
        &gaps,
        &boots,
        &proc_events,
        &snapshots,
    );
    Ok(Some((host, label, data_json)))
}

/// Build an exact inspection JSON snapshot around `ts` for `pulse serve` (`/api/inspect`).
pub fn build_inspect_json(conn: &Connection, ts: i64) -> String {
    let procs = nearest_top_procs(conn, ts);
    let proc_events = load_proc_events(conn, ts - 300, ts + 300).unwrap_or_default();
    let mut j = String::from("{\"ts\":");
    let _ = write!(j, "{ts},\"procs\":");
    push_procs_json(&mut j, &procs);
    j.push_str(",\"proc_events\":[");
    for (i, p) in proc_events.iter().take(8).enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(
            j,
            "{{\"ts\":{},\"pid\":{},\"name\":{},\"identity\":{},\"kind\":{},\"cpu\":{},\"rss_mb\":{},\"detail\":{}}}",
            p.ts,
            p.pid,
            json_escape(&p.name),
            json_escape(&p.identity),
            json_escape(&p.kind),
            json_num(p.cpu),
            p.rss_mb,
            json_escape(&p.detail)
        );
    }
    j.push_str("]}");
    j
}

/// Build a self-contained interactive HTML dashboard for the requested range.
pub fn build_dashboard(
    conn: &Connection,
    cfg: &Config,
    range_spec: &str,
) -> Result<Option<(String, String)>, String> {
    let Some((host, label, data_json)) = build_payload_json(conn, cfg, range_spec)? else {
        return Ok(None);
    };
    let html = render_html(&host, &label, &data_json);
    Ok(Some((format!("pulse dashboard · {host} · {label}"), html)))
}

fn load_series(
    conn: &Connection,
    start_ts: i64,
    end_ts: i64,
    bucket_secs: i64,
) -> rusqlite::Result<Vec<SeriesPoint>> {
    if bucket_secs <= 15 {
        let mut st = conn.prepare(
            "SELECT ts, cpu, cpu, mem_pct, mem_pct, swap_pct, swap_pct, load1, temp, temp
             FROM samples WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts",
        )?;
        let rows = st
            .query_map(params![start_ts, end_ts], |r| {
                Ok(SeriesPoint {
                    ts: r.get(0)?,
                    cpu_avg: r.get(1)?,
                    cpu_max: r.get(2)?,
                    mem_avg: r.get(3)?,
                    mem_max: r.get(4)?,
                    swap_avg: r.get(5)?,
                    swap_max: r.get(6)?,
                    load_avg: r.get(7)?,
                    temp_avg: r.get(8)?,
                    temp_max: r.get(9)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        return Ok(rows);
    }

    let mut st = conn.prepare(
        "SELECT (ts / ?3) * ?3 AS bkt,
                AVG(cpu), MAX(cpu),
                AVG(mem_pct), MAX(mem_pct),
                AVG(swap_pct), MAX(swap_pct),
                AVG(load1), AVG(temp), MAX(temp)
         FROM samples
         WHERE ts >= ?1 AND ts <= ?2
         GROUP BY bkt
         ORDER BY bkt",
    )?;
    let rows = st
        .query_map(params![start_ts, end_ts, bucket_secs], |r| {
            Ok(SeriesPoint {
                ts: r.get(0)?,
                cpu_avg: r.get(1)?,
                cpu_max: r.get(2)?,
                mem_avg: r.get(3)?,
                mem_max: r.get(4)?,
                swap_avg: r.get(5)?,
                swap_max: r.get(6)?,
                load_avg: r.get(7)?,
                temp_avg: r.get(8)?,
                temp_max: r.get(9)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn load_summary_fallback(
    conn: &Connection,
    start_ts: i64,
    end_ts: i64,
    existing: &[SeriesPoint],
) -> rusqlite::Result<Vec<SeriesPoint>> {
    if !existing.is_empty() {
        return Ok(Vec::new());
    }
    let start_day = DateTime::from_timestamp(start_ts, 0)
        .map(|d| d.with_timezone(&Local).format("%Y-%m-%d").to_string())
        .unwrap_or_default();
    let end_day = DateTime::from_timestamp(end_ts, 0)
        .map(|d| d.with_timezone(&Local).format("%Y-%m-%d").to_string())
        .unwrap_or_default();
    let mut st = conn.prepare(
        "SELECT day, cpu_avg, cpu_peak, mem_avg, mem_peak, swap_peak, load_peak, temp_avg, temp_peak
         FROM daily_summary WHERE day >= ?1 AND day <= ?2 ORDER BY day",
    )?;
    let rows = st.query_map(params![start_day, end_day], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, f64>(1)?,
            r.get::<_, f64>(2)?,
            r.get::<_, f64>(3)?,
            r.get::<_, f64>(4)?,
            r.get::<_, f64>(5)?,
            r.get::<_, f64>(6)?,
            r.get::<_, Option<f64>>(7)?,
            r.get::<_, Option<f64>>(8)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (day, cpu_avg, cpu_peak, mem_avg, mem_peak, swap_peak, load_peak, temp_avg, temp_peak) =
            row?;
        let ts = NaiveDate::parse_from_str(&day, "%Y-%m-%d")
            .ok()
            .and_then(|d| d.and_hms_opt(12, 0, 0))
            .and_then(|dt| Local.from_local_datetime(&dt).single())
            .map(|dt| dt.timestamp())
            .unwrap_or(start_ts);
        out.push(SeriesPoint {
            ts,
            cpu_avg,
            cpu_max: cpu_peak,
            mem_avg,
            mem_max: mem_peak,
            swap_avg: swap_peak,
            swap_max: swap_peak,
            load_avg: load_peak,
            temp_avg,
            temp_max: temp_peak,
        });
    }
    Ok(out)
}

fn nearest_top_procs(conn: &Connection, ts: i64) -> Vec<(String, f64, i64)> {
    let Ok(snap_ts) = conn.query_row(
        "SELECT ts FROM top_procs WHERE ts BETWEEN ?1 AND ?2 ORDER BY ABS(ts - ?3) LIMIT 1",
        params![ts - 30, ts + 30, ts],
        |r| r.get::<_, i64>(0),
    ) else {
        return Vec::new();
    };
    let Ok(mut st) = conn.prepare(
        "SELECT name, cpu, rss_kb FROM top_procs WHERE ts=?1",
    ) else {
        return Vec::new();
    };
    let Ok(rows) = st.query_map(params![snap_ts], |r| {
        Ok((
            r.get::<_, String>(0)?,
            r.get::<_, f64>(1)?,
            r.get::<_, i64>(2)?,
        ))
    }) else {
        return Vec::new();
    };
    let mut merged = group::merge(rows.flatten().collect());
    merged.sort_by(|a, b| {
        b.1.partial_cmp(&a.1)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| b.2.cmp(&a.2))
    });
    merged.truncate(8);
    merged
}

fn load_spikes(conn: &Connection, start_ts: i64, end_ts: i64) -> rusqlite::Result<Vec<SpikePoint>> {
    let mut st = conn.prepare(
        "SELECT ts, reason, detail FROM spikes WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts LIMIT 200",
    )?;
    let rows = st
        .query_map(params![start_ts, end_ts], |r| {
            Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows
        .into_iter()
        .map(|(ts, reason, detail)| {
            let procs = nearest_top_procs(conn, ts);
            SpikePoint {
                ts,
                reason,
                detail,
                procs,
            }
        })
        .collect())
}

fn load_anomalies(
    conn: &Connection,
    start_ts: i64,
    end_ts: i64,
) -> rusqlite::Result<Vec<AnomalyPoint>> {
    let mut st = conn.prepare(
        "SELECT ts, scope, subject, metric, observed, baseline, detail
         FROM anomalies WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts LIMIT 150",
    )?;
    let rows = st
        .query_map(params![start_ts, end_ts], |r| {
            Ok(AnomalyPoint {
                ts: r.get(0)?,
                scope: r.get(1)?,
                subject: r.get(2)?,
                metric: r.get(3)?,
                observed: r.get(4)?,
                baseline: r.get(5)?,
                detail: r.get(6)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn load_events(conn: &Connection, start_ts: i64, end_ts: i64) -> rusqlite::Result<Vec<EventPoint>> {
    let mut st = conn.prepare(
        "SELECT ts, kind, detail FROM events WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts LIMIT 100",
    )?;
    let rows = st
        .query_map(params![start_ts, end_ts], |r| {
            Ok(EventPoint {
                ts: r.get(0)?,
                kind: r.get(1)?,
                detail: r.get(2)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn load_gaps(conn: &Connection, start_ts: i64, end_ts: i64) -> rusqlite::Result<Vec<GapPoint>> {
    let mut st = conn.prepare(
        "SELECT start_ts, end_ts, duration_secs, kind, detail
         FROM monitoring_gaps WHERE end_ts >= ?1 AND start_ts <= ?2 ORDER BY start_ts LIMIT 150",
    )?;
    let rows = st
        .query_map(params![start_ts, end_ts], |r| {
            Ok(GapPoint {
                start_ts: r.get(0)?,
                end_ts: r.get(1)?,
                duration_secs: r.get(2)?,
                kind: r.get(3)?,
                detail: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn load_boots(conn: &Connection) -> rusqlite::Result<Vec<BootRow>> {
    let mut st = conn.prepare(
        "SELECT boot_id, kernel_boot_ts, first_seen_ts, last_seen_ts, ended_ts,
                end_reason, daemon_restarts, daemon_failures, suspend_count, suspend_secs
         FROM boots ORDER BY first_seen_ts DESC LIMIT 25",
    )?;
    let rows = st
        .query_map([], |r| {
            Ok(BootRow {
                boot_id: r.get(0)?,
                kernel_boot_ts: r.get(1)?,
                first_seen_ts: r.get(2)?,
                last_seen_ts: r.get(3)?,
                ended_ts: r.get(4)?,
                end_reason: r.get(5)?,
                daemon_restarts: r.get(6)?,
                daemon_failures: r.get(7)?,
                suspend_count: r.get(8)?,
                suspend_secs: r.get(9)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn load_proc_events(
    conn: &Connection,
    start_ts: i64,
    end_ts: i64,
) -> rusqlite::Result<Vec<ProcEventRow>> {
    let mut st = conn.prepare(
        "SELECT ts, pid, name, identity, kind, cpu, rss_kb, detail
         FROM proc_events WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts DESC LIMIT 200",
    )?;
    let rows = st
        .query_map(params![start_ts, end_ts], |r| {
            Ok(ProcEventRow {
                ts: r.get(0)?,
                pid: r.get(1)?,
                name: r.get(2)?,
                identity: r.get(3)?,
                kind: r.get(4)?,
                cpu: r.get(5)?,
                rss_mb: r.get::<_, i64>(6)? / 1024,
                detail: r.get(7)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(rows)
}

fn load_proc_snapshots(
    conn: &Connection,
    start_ts: i64,
    end_ts: i64,
    bucket_secs: i64,
) -> rusqlite::Result<Vec<SnapPoint>> {
    let snap_bucket = ((end_ts - start_ts).max(1) / 180).max(bucket_secs).max(60);
    let mut st = conn.prepare(
        "SELECT (ts / ?3) * ?3 AS bkt, name, AVG(cpu), MAX(rss_kb)
         FROM top_procs
         WHERE ts >= ?1 AND ts <= ?2
         GROUP BY bkt, name",
    )?;
    let rows = st.query_map(params![start_ts, end_ts, snap_bucket], |r| {
        Ok((
            r.get::<_, i64>(0)?,
            r.get::<_, String>(1)?,
            r.get::<_, f64>(2)?,
            r.get::<_, i64>(3)?,
        ))
    })?;

    let mut by_bkt: HashMap<i64, Vec<(String, f64, i64)>> = HashMap::new();
    for row in rows {
        let (bkt, name, cpu, rss_kb) = row?;
        by_bkt.entry(bkt).or_default().push((name, cpu, rss_kb));
    }
    let mut out: Vec<SnapPoint> = by_bkt
        .into_iter()
        .map(|(ts, list)| {
            let mut merged = group::merge(list);
            merged.sort_by(|a, b| {
                b.1.partial_cmp(&a.1)
                    .unwrap_or(std::cmp::Ordering::Equal)
                    .then_with(|| b.2.cmp(&a.2))
            });
            merged.truncate(5);
            SnapPoint { ts, procs: merged }
        })
        .collect();
    out.sort_by_key(|s| s.ts);
    Ok(out)
}

pub fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '<' => out.push_str("\\u003c"), // prevents `</script>` injection inside inline `<script>`
            c if c.is_control() => {
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
    out
}

fn json_num(v: f64) -> String {
    if v.is_finite() {
        format!("{v:.2}")
    } else {
        "null".into()
    }
}

fn json_opt_num(v: Option<f64>) -> String {
    match v {
        Some(x) if x.is_finite() => format!("{x:.2}"),
        _ => "null".into(),
    }
}

fn push_procs_json(out: &mut String, procs: &[(String, f64, i64)]) {
    out.push('[');
    for (i, (n, c, rss_kb)) in procs.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        let _ = write!(
            out,
            "[{},{},{}]",
            json_escape(n),
            json_num(*c),
            rss_kb / 1024
        );
    }
    out.push(']');
}

#[allow(clippy::too_many_arguments)]
fn serialize_payload(
    host: &str,
    label: &str,
    start_ts: i64,
    end_ts: i64,
    bucket_secs: i64,
    series: &[SeriesPoint],
    spikes: &[SpikePoint],
    anomalies: &[AnomalyPoint],
    events: &[EventPoint],
    gaps: &[GapPoint],
    boots: &[BootRow],
    proc_events: &[ProcEventRow],
    snapshots: &[SnapPoint],
) -> String {
    let mut j = String::with_capacity(series.len() * 64 + 4096);
    let _ = write!(
        j,
        "{{\"host\":{},\"range\":{},\"start_ts\":{start_ts},\"end_ts\":{end_ts},\"bucket_secs\":{bucket_secs},\"series\":[",
        json_escape(host),
        json_escape(label)
    );
    for (i, s) in series.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(
            j,
            "[{},{},{},{},{},{},{},{},{},{}]",
            s.ts,
            json_num(s.cpu_avg),
            json_num(s.cpu_max),
            json_num(s.mem_avg),
            json_num(s.mem_max),
            json_num(s.swap_avg),
            json_num(s.swap_max),
            json_num(s.load_avg),
            json_opt_num(s.temp_avg),
            json_opt_num(s.temp_max)
        );
    }
    j.push_str("],\"spikes\":[");
    for (i, sp) in spikes.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(
            j,
            "{{\"ts\":{},\"reason\":{},\"detail\":{},\"procs\":",
            sp.ts,
            json_escape(&sp.reason),
            json_escape(&sp.detail)
        );
        push_procs_json(&mut j, &sp.procs);
        j.push('}');
    }
    j.push_str("],\"anomalies\":[");
    for (i, a) in anomalies.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(
            j,
            "{{\"ts\":{},\"scope\":{},\"subject\":{},\"metric\":{},\"observed\":{},\"baseline\":{},\"detail\":{}}}",
            a.ts,
            json_escape(&a.scope),
            json_escape(&a.subject),
            json_escape(&a.metric),
            json_num(a.observed),
            json_num(a.baseline),
            json_escape(&a.detail)
        );
    }
    j.push_str("],\"events\":[");
    for (i, ev) in events.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(
            j,
            "{{\"ts\":{},\"kind\":{},\"detail\":{}}}",
            ev.ts,
            json_escape(&ev.kind),
            json_escape(&ev.detail)
        );
    }
    j.push_str("],\"gaps\":[");
    for (i, g) in gaps.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(
            j,
            "{{\"start_ts\":{},\"end_ts\":{},\"duration_secs\":{},\"kind\":{},\"detail\":{}}}",
            g.start_ts,
            g.end_ts,
            g.duration_secs,
            json_escape(&g.kind),
            json_escape(&g.detail)
        );
    }
    j.push_str("],\"boots\":[");
    for (i, b) in boots.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let ended = b.ended_ts.map(|v| v.to_string()).unwrap_or_else(|| "null".into());
        let _ = write!(
            j,
            "{{\"boot_id\":{},\"kernel_boot_ts\":{},\"first_seen_ts\":{},\"last_seen_ts\":{},\"ended_ts\":{ended},\"end_reason\":{},\"restarts\":{},\"failures\":{},\"suspends\":{},\"suspend_secs\":{}}}",
            json_escape(&b.boot_id),
            b.kernel_boot_ts,
            b.first_seen_ts,
            b.last_seen_ts,
            json_escape(&b.end_reason),
            b.daemon_restarts,
            b.daemon_failures,
            b.suspend_count,
            b.suspend_secs
        );
    }
    j.push_str("],\"proc_events\":[");
    for (i, p) in proc_events.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(
            j,
            "{{\"ts\":{},\"pid\":{},\"name\":{},\"identity\":{},\"kind\":{},\"cpu\":{},\"rss_mb\":{},\"detail\":{}}}",
            p.ts,
            p.pid,
            json_escape(&p.name),
            json_escape(&p.identity),
            json_escape(&p.kind),
            json_num(p.cpu),
            p.rss_mb,
            json_escape(&p.detail)
        );
    }
    j.push_str("],\"snapshots\":[");
    for (i, sn) in snapshots.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(j, "{{\"ts\":{},\"procs\":", sn.ts);
        push_procs_json(&mut j, &sn.procs);
        j.push('}');
    }
    j.push_str("]}");
    j
}

fn render_html(host: &str, label: &str, data_json: &str) -> String {
    let title = style::esc(&format!("{host} · {label}"));
    format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>pulse · {title}</title>
<style>
:root {{
  --paper: {paper};
  --surface: {surface};
  --ink: {ink};
  --muted: {muted};
  --faint: {faint};
  --line: {line};
  --accent: {accent};
  --warn: {warn};
  --sans: {sans};
  --mono: {mono};
}}
* {{ box-sizing: border-box; }}
body {{
  margin: 0; padding: 24px 16px; background: var(--paper); color: var(--ink);
  font-family: var(--sans); font-size: 14px; line-height: 1.45;
}}
.wrap {{ max-width: 1080px; margin: 0 auto; }}
.top {{
  display: flex; flex-wrap: wrap; justify-content: space-between; align-items: flex-end;
  gap: 12px; padding-bottom: 14px; border-bottom: 1px solid var(--line);
}}
.brand {{ font-size: 12px; color: var(--muted); display: flex; align-items: center; gap: 8px; }}
.dot {{ width: 8px; height: 8px; border-radius: 50%; background: var(--accent); display: inline-block; }}
h1 {{ font-size: 24px; font-weight: 500; margin: 4px 0 0; }}
.meta {{ font-size: 12px; color: var(--muted); margin-top: 4px; }}
.controls {{ display: flex; flex-wrap: wrap; gap: 8px; align-items: center; }}
button, select, input {{
  font-family: inherit; font-size: 12px; padding: 6px 10px; border-radius: 8px;
  border: 1px solid var(--line); background: var(--surface); color: var(--ink);
}}
button {{ cursor: pointer; }}
button:hover {{ border-color: var(--accent); }}
button.active {{ background: var(--accent); color: #fff; border-color: var(--accent); }}
.kpis {{
  display: grid; grid-template-columns: repeat(auto-fit, minmax(160px, 1fr));
  gap: 10px; margin: 18px 0;
}}
.card {{
  background: var(--surface); border: 1px solid var(--line); border-radius: 10px; padding: 12px 14px;
}}
.card-label {{ font-size: 12px; color: var(--muted); }}
.card-val {{ font-size: 22px; font-weight: 500; margin: 3px 0; font-variant-numeric: tabular-nums; }}
.card-sub {{ font-size: 11px; color: var(--faint); font-variant-numeric: tabular-nums; }}
.chart-card {{
  background: var(--surface); border: 1px solid var(--line); border-radius: 10px;
  padding: 14px; margin-bottom: 14px; position: relative;
}}
.chart-head {{
  display: flex; flex-wrap: wrap; justify-content: space-between; align-items: center;
  gap: 8px; margin-bottom: 10px;
}}
.legend {{ display: flex; flex-wrap: wrap; gap: 12px; font-size: 12px; color: var(--muted); }}
.legend label {{ display: inline-flex; align-items: center; gap: 5px; cursor: pointer; }}
.swatch {{ width: 10px; height: 10px; border-radius: 3px; display: inline-block; }}
canvas {{ width: 100%; height: 260px; display: block; cursor: crosshair; }}
.tooltip {{
  position: absolute; pointer-events: none; display: none; background: rgba(28,30,32,0.94);
  color: #fff; padding: 8px 10px; border-radius: 8px; font-size: 12px;
  font-variant-numeric: tabular-nums; z-index: 5; max-width: 280px;
}}
.grid-2 {{ display: grid; grid-template-columns: 1.2fr 1fr; gap: 14px; margin-bottom: 14px; }}
@media (max-width: 820px) {{ .grid-2 {{ grid-template-columns: 1fr; }} }}
h2 {{ font-size: 13px; font-weight: 600; color: var(--muted); margin: 0 0 10px; }}
.list {{ max-height: 290px; overflow-y: auto; border-top: 1px solid var(--line); }}
.row-item {{
  padding: 8px 4px; border-bottom: 1px solid var(--line); cursor: pointer;
  display: flex; justify-content: space-between; gap: 8px; font-size: 12px;
}}
.row-item:hover, .row-item.selected {{ background: #f8f7f3; }}
.pill {{
  display: inline-block; padding: 1px 6px; border-radius: 5px; font-size: 11px;
  font-family: var(--mono); border: 1px solid var(--line);
}}
.pill.warn {{ color: var(--warn); border-color: #e4b4a7; background: #fdf4f1; }}
.pill.good {{ color: var(--accent); border-color: #b7d6cd; background: #f2f8f6; }}
table {{ width: 100%; border-collapse: collapse; font-size: 12px; }}
th, td {{ text-align: left; padding: 7px 8px; border-bottom: 1px solid var(--line); }}
th {{ color: var(--muted); font-weight: 500; }}
td.num, th.num {{ text-align: right; font-variant-numeric: tabular-nums; }}
.mono {{ font-family: var(--mono); }}
.hint {{ font-size: 12px; color: var(--muted); }}
</style>
</head>
<body>
<div class="wrap">
  <div class="top">
    <div>
      <div class="brand"><span class="dot"></span>pulse · interactive historical dashboard</div>
      <h1>{title}</h1>
      <div class="meta" id="metaLine"></div>
    </div>
    <div class="controls">
      <span id="liveControls" style="display:none;gap:6px;align-items:center">
        <select id="rangeSelect" onchange="loadRange(this.value)">
          <option value="24h">24h</option>
          <option value="7d">7d</option>
          <option value="30d">30d</option>
          <option value="90d">90d</option>
          <option value="all">all</option>
        </select>
        <button onclick="loadRange(document.getElementById('rangeSelect').value)">Refresh</button>
      </span>
      <button id="zoomOutBtn" onclick="resetZoom()">Reset zoom</button>
      <button onclick="zoomLastHours(6)">Last 6h</button>
      <button onclick="zoomLastHours(1)">Last 1h</button>
    </div>
  </div>

  <div class="kpis" id="kpiStrip"></div>

  <div class="chart-card">
    <div class="chart-head">
      <div class="legend">
        <label><input type="checkbox" checked onchange="toggleSeries('cpu',this.checked)"><span class="swatch" style="background:#2f6f5e"></span>CPU %</label>
        <label><input type="checkbox" checked onchange="toggleSeries('mem',this.checked)"><span class="swatch" style="background:#3b6ea5"></span>RAM %</label>
        <label><input type="checkbox" checked onchange="toggleSeries('swap',this.checked)"><span class="swatch" style="background:#8a5a8c"></span>Swap %</label>
        <label><input type="checkbox" checked onchange="toggleSeries('temp',this.checked)"><span class="swatch" style="background:#c47f17"></span>Temp °C</label>
        <label><input type="checkbox" onchange="toggleSeries('load',this.checked)"><span class="swatch" style="background:#6b7075"></span>Load ×10</label>
        <label><input type="checkbox" checked onchange="toggleMarkers(this.checked)"><span class="swatch" style="background:#b0533a"></span>Spikes &amp; Anomalies</label>
      </div>
      <div class="hint">Drag horizontally to zoom &middot; Click anywhere or on a marker to inspect</div>
    </div>
    <canvas id="mainChart"></canvas>
    <div class="tooltip" id="tip"></div>
  </div>

  <div class="grid-2">
    <div class="card">
      <h2>Moment Inspector</h2>
      <div id="inspectorBody" class="hint">Click any spike marker or point on the chart to inspect processes and context at that moment.</div>
    </div>
    <div class="card">
      <h2>Spikes, Anomalies &amp; Events (<span id="eventCount">0</span>)</h2>
      <div class="list" id="eventList"></div>
    </div>
  </div>

  <div class="card" style="margin-bottom:14px">
    <div class="chart-head">
      <h2 style="margin:0">Process Lifecycle &amp; Growth</h2>
      <div class="controls">
        <input type="text" id="procFilter" placeholder="Filter app / script..." oninput="renderProcEvents()">
        <select id="procKind" onchange="renderProcEvents()">
          <option value="all">All kinds</option>
          <option value="start">start</option>
          <option value="growth">growth</option>
          <option value="stop">stop</option>
        </select>
      </div>
    </div>
    <div class="list" id="procTableWrap"></div>
  </div>

  <div class="card">
    <h2>Boots, Recovery &amp; Monitoring Gaps</h2>
    <div id="bootsWrap"></div>
    <div id="gapsWrap" style="margin-top:12px"></div>
  </div>
</div>

<script id="pulse-data" type="application/json">{data_json}</script>
<script>
let D = JSON.parse(document.getElementById('pulse-data').textContent);
const IS_LIVE = window.location.protocol === 'http:' || window.location.protocol === 'https:';
// Series row format: [ts, cpu_avg, cpu_max, mem_avg, mem_max, swap_avg, swap_max, load_avg, temp_avg, temp_max]
const vis = {{ cpu: true, mem: true, swap: true, temp: true, load: false }};
let showMarkers = true;
let viewStart = D.start_ts;
let viewEnd = D.end_ts;
let selectedTs = null;
let hoverIdx = null;
let dragStartX = null;
let dragCurX = null;

function fmtTime(ts) {{
  const d = new Date(ts * 1000);
  return d.toLocaleString([], {{ month: 'short', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false }});
}}
function fmtClock(ts) {{
  const d = new Date(ts * 1000);
  return d.toLocaleTimeString([], {{ hour: '2-digit', minute: '2-digit', second: '2-digit', hour12: false }});
}}
function fmtDur(s) {{
  if (s < 120) return s + 's';
  if (s < 7200) return Math.round(s / 60) + 'm';
  return (s / 3600).toFixed(1) + 'h';
}}
function esc(s) {{
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}}

function visibleSeries() {{
  return D.series.filter(p => p[0] >= viewStart && p[0] <= viewEnd);
}}

function renderHeaderAndKpis() {{
  const pts = visibleSeries();
  document.getElementById('metaLine').textContent =
    `${{pts.length}} point(s) · ${{fmtTime(viewStart)}} to ${{fmtTime(viewEnd)}} · bucket ${{D.bucket_secs}}s`;
  if (!pts.length) {{
    document.getElementById('kpiStrip').innerHTML = '<div class="card">No samples in range.</div>';
    return;
  }}
  let cpuSum = 0, cpuMax = 0, memSum = 0, memMax = 0, swapMax = 0, tempSum = 0, tempN = 0, tempMax = -Infinity;
  for (const p of pts) {{
    cpuSum += p[1]; cpuMax = Math.max(cpuMax, p[2]);
    memSum += p[3]; memMax = Math.max(memMax, p[4]);
    swapMax = Math.max(swapMax, p[6]);
    if (p[8] !== null) {{ tempSum += p[8]; tempN++; }}
    if (p[9] !== null) tempMax = Math.max(tempMax, p[9]);
  }}
  const n = pts.length;
  const kpis = [
    ['CPU avg', (cpuSum / n).toFixed(1) + '%', `peak ${{cpuMax.toFixed(0)}}%`],
    ['RAM avg', (memSum / n).toFixed(1) + '%', `peak ${{memMax.toFixed(0)}}%`],
    ['Swap peak', swapMax.toFixed(0) + '%', 'max in window'],
    ['Temp', tempN ? (tempSum / tempN).toFixed(0) + '°C' : 'n/a', tempMax > -100 ? `peak ${{tempMax.toFixed(0)}}°C` : 'no sensor'],
    ['Spikes / Anomalies', `${{D.spikes.length}} / ${{D.anomalies.length}}`, `${{D.events.length}} system event(s)`]
  ];
  document.getElementById('kpiStrip').innerHTML = kpis.map(([l,v,s]) =>
    `<div class="card"><div class="card-label">${{l}}</div><div class="card-val">${{v}}</div><div class="card-sub">${{s}}</div></div>`
  ).join('');
}}

function toggleSeries(k, on) {{ vis[k] = on; drawChart(); }}
function toggleMarkers(on) {{ showMarkers = on; drawChart(); }}
function resetZoom() {{ viewStart = D.start_ts; viewEnd = D.end_ts; renderHeaderAndKpis(); drawChart(); }}
function zoomLastHours(h) {{
  const end = D.end_ts;
  viewStart = Math.max(D.start_ts, end - h * 3600);
  viewEnd = end;
  renderHeaderAndKpis(); drawChart();
}}

function drawChart() {{
  const canvas = document.getElementById('mainChart');
  const dpr = window.devicePixelRatio || 1;
  const rect = canvas.getBoundingClientRect();
  canvas.width = Math.max(300, Math.floor(rect.width * dpr));
  canvas.height = Math.floor(260 * dpr);
  const ctx = canvas.getContext('2d');
  ctx.scale(dpr, dpr);
  const W = rect.width, H = 260;
  const pad = {{ l: 42, r: 16, t: 14, b: 26 }};
  const cw = W - pad.l - pad.r, ch = H - pad.t - pad.b;

  ctx.clearRect(0, 0, W, H);
  const pts = visibleSeries();
  if (!pts.length) return;

  const t0 = pts[0][0], t1 = Math.max(t0 + 1, pts[pts.length - 1][0]);
  const xOf = ts => pad.l + ((ts - t0) / (t1 - t0)) * cw;
  const yOf = val => pad.t + ch - (Math.max(0, Math.min(100, val)) / 100) * ch;

  // Grid lines
  ctx.strokeStyle = '#ece9e1';
  ctx.lineWidth = 1;
  ctx.font = '11px system-ui, sans-serif';
  ctx.fillStyle = '#7d8387';
  for (const yv of [0, 25, 50, 75, 100]) {{
    const y = yOf(yv);
    ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(W - pad.r, y); ctx.stroke();
    ctx.fillText(yv + '%', 6, y + 4);
  }}

  // Monitoring gaps shaded bands
  for (const g of D.gaps) {{
    if (g.end_ts < t0 || g.start_ts > t1) continue;
    const gx1 = Math.max(pad.l, xOf(g.start_ts));
    const gx2 = Math.min(W - pad.r, xOf(g.end_ts));
    ctx.fillStyle = 'rgba(176, 83, 58, 0.08)';
    ctx.fillRect(gx1, pad.t, Math.max(2, gx2 - gx1), ch);
  }}

  // Time labels
  const ticks = 5;
  for (let i = 0; i <= ticks; i++) {{
    const ts = Math.round(t0 + (t1 - t0) * (i / ticks));
    const x = xOf(ts);
    ctx.fillText(fmtClock(ts).slice(0,5), Math.min(W - 44, Math.max(pad.l, x - 16)), H - 6);
  }}

  function plot(idx, color, scaleFn) {{
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.75;
    ctx.beginPath();
    let started = false;
    for (const p of pts) {{
      const v = p[idx];
      if (v === null || v === undefined) {{ started = false; continue; }}
      const x = xOf(p[0]), y = yOf(scaleFn ? scaleFn(v) : v);
      if (!started) {{ ctx.moveTo(x, y); started = true; }} else ctx.lineTo(x, y);
    }}
    ctx.stroke();
  }}

  if (vis.cpu) plot(1, '#2f6f5e');
  if (vis.mem) plot(3, '#3b6ea5');
  if (vis.swap) plot(5, '#8a5a8c');
  if (vis.temp) plot(8, '#c47f17');
  if (vis.load) plot(7, '#6b7075', v => v * 10);

  if (showMarkers) {{
    for (const sp of D.spikes) {{
      if (sp.ts < t0 || sp.ts > t1) continue;
      const x = xOf(sp.ts);
      ctx.strokeStyle = '#b0533a';
      ctx.setLineDash([4, 3]);
      ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, pad.t + ch); ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = '#b0533a';
      ctx.beginPath(); ctx.arc(x, pad.t + 5, 4, 0, Math.PI * 2); ctx.fill();
    }}
    for (const an of D.anomalies) {{
      if (an.ts < t0 || an.ts > t1) continue;
      const x = xOf(an.ts);
      ctx.strokeStyle = '#c47f17';
      ctx.setLineDash([2, 3]);
      ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, pad.t + ch); ctx.stroke();
      ctx.setLineDash([]);
      ctx.fillStyle = '#c47f17';
      ctx.fillRect(x - 3, pad.t + 12, 6, 6);
    }}
    for (const ev of D.events) {{
      if (ev.ts < t0 || ev.ts > t1) continue;
      const x = xOf(ev.ts);
      ctx.strokeStyle = '#b91c1c';
      ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, pad.t + ch); ctx.stroke();
    }}
  }}

  if (selectedTs !== null && selectedTs >= t0 && selectedTs <= t1) {{
    const x = xOf(selectedTs);
    ctx.strokeStyle = '#1c1e20';
    ctx.lineWidth = 1.5;
    ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, pad.t + ch); ctx.stroke();
  }}

  if (dragStartX !== null && dragCurX !== null && Math.abs(dragCurX - dragStartX) > 4) {{
    ctx.fillStyle = 'rgba(47, 111, 94, 0.14)';
    const xA = Math.min(dragStartX, dragCurX), xB = Math.max(dragStartX, dragCurX);
    ctx.fillRect(xA, pad.t, xB - xA, ch);
  }}
}}

function nearestPoint(pts, targetTs) {{
  let best = null, bestDist = Infinity;
  for (let i = 0; i < pts.length; i++) {{
    const d = Math.abs(pts[i][0] - targetTs);
    if (d < bestDist) {{ bestDist = d; best = pts[i]; hoverIdx = i; }}
  }}
  return best;
}}

function inspectMoment(ts, explicitSpike, explicitAnomaly, explicitEvent) {{
  selectedTs = ts;
  drawChart();
  const pt = nearestPoint(D.series, ts);
  const spike = explicitSpike || D.spikes.find(s => Math.abs(s.ts - ts) <= Math.max(60, D.bucket_secs));
  const anom = explicitAnomaly || D.anomalies.find(a => Math.abs(a.ts - ts) <= Math.max(120, D.bucket_secs));
  const ev = explicitEvent || D.events.find(e => Math.abs(e.ts - ts) <= Math.max(120, D.bucket_secs));

  let procs = [];
  if (spike && spike.procs && spike.procs.length) procs = spike.procs;
  else if (D.snapshots.length) {{
    let bestSnap = null, bestD = Infinity;
    for (const s of D.snapshots) {{
      const d = Math.abs(s.ts - ts);
      if (d < bestD) {{ bestD = d; bestSnap = s; }}
    }}
    if (bestSnap && bestD <= Math.max(1800, D.bucket_secs * 2)) procs = bestSnap.procs;
  }}

  const nearbyProcEvents = D.proc_events.filter(p => Math.abs(p.ts - ts) <= 300);

  let html = `<div style="margin-bottom:8px"><b>${{fmtTime(ts)}}</b>`;
  if (spike) html += ` <span class="pill warn">Spike: ${{esc(spike.reason)}}</span>`;
  if (anom) html += ` <span class="pill warn">Anomaly: ${{esc(anom.subject)}}</span>`;
  if (ev) html += ` <span class="pill warn">${{esc(ev.kind)}}</span>`;
  html += `</div>`;

  if (pt) {{
    const tempStr = pt[8] !== null ? `${{pt[8].toFixed(0)}}°C (peak ${{pt[9].toFixed(0)}}°C)` : 'n/a';
    html += `<div class="hint" style="margin-bottom:8px">CPU <b>${{pt[1].toFixed(1)}}%</b> (peak ${{pt[2].toFixed(0)}}%) &middot; RAM <b>${{pt[3].toFixed(1)}}%</b> &middot; Swap <b>${{pt[5].toFixed(0)}}%</b> &middot; Load <b>${{pt[7].toFixed(2)}}</b> &middot; Temp <b>${{tempStr}}</b></div>`;
  }}

  if (anom) html += `<div style="margin-bottom:8px;font-size:12px">${{esc(anom.detail)}}</div>`;
  if (ev) html += `<pre style="white-space:pre-wrap;font-size:11px;background:#f8f7f3;padding:8px;border-radius:6px">${{esc(ev.detail)}}</pre>`;

  if (nearbyProcEvents.length) {{
    html += `<div style="margin:8px 0 4px;font-size:12px;font-weight:500;color:var(--muted)">Process activity (&plusmn;5m)</div><ul style="margin:0;padding-left:18px;font-size:12px">`;
    for (const pe of nearbyProcEvents.slice(0, 5)) {{
      html += `<li>${{fmtClock(pe.ts)}} &middot; <b>${{esc(pe.identity)}}</b> (${{esc(pe.kind)}}): ${{esc(pe.detail)}}</li>`;
    }}
    html += `</ul>`;
  }}

  if (procs.length) {{
    html += `<div style="margin:8px 0 4px;font-size:12px;font-weight:500;color:var(--muted)">Active processes</div>
      <table><tr><th>App</th><th class="num">CPU %</th><th class="num">RAM</th></tr>`;
    for (const [name, cpu, mb] of procs) {{
      html += `<tr><td>${{esc(name)}}</td><td class="num">${{cpu.toFixed(1)}}%</td><td class="num">${{mb}} MB</td></tr>`;
    }}
    html += `</table>`;
  }} else if (spike && spike.detail) {{
    html += `<div class="mono" style="font-size:11px;color:var(--muted)">${{esc(spike.detail)}}</div>`;
  }}
  document.getElementById('inspectorBody').innerHTML = html;

  if (IS_LIVE && !procs.length) {{
    fetch('/api/inspect?ts=' + encodeURIComponent(ts))
      .then(r => r.ok ? r.json() : null)
      .then(res => {{
        if (!res || selectedTs !== ts) return;
        if (res.procs && res.procs.length) {{
          let extra = `<div style="margin:8px 0 4px;font-size:12px;font-weight:500;color:var(--muted)">Active processes (exact snapshot)</div><table><tr><th>App</th><th class="num">CPU %</th><th class="num">RAM</th></tr>`;
          for (const [n, c, m] of res.procs) {{
            extra += `<tr><td>${{esc(n)}}</td><td class="num">${{c.toFixed(1)}}%</td><td class="num">${{m}} MB</td></tr>`;
          }}
          extra += '</table>';
          document.getElementById('inspectorBody').insertAdjacentHTML('beforeend', extra);
        }}
      }})
      .catch(() => {{}});
  }}
}}

function renderEventList() {{
  const items = [];
  for (const sp of D.spikes) items.push({{ ts: sp.ts, kind: 'spike', label: sp.reason, sub: sp.detail, sp }});
  for (const an of D.anomalies) items.push({{ ts: an.ts, kind: 'anomaly', label: `${{an.subject}} anomaly`, sub: an.detail, an }});
  for (const ev of D.events) items.push({{ ts: ev.ts, kind: ev.kind, label: ev.kind, sub: ev.detail.split('\n')[0] || '', ev }});
  items.sort((a, b) => b.ts - a.ts);
  document.getElementById('eventCount').textContent = items.length;
  const el = document.getElementById('eventList');
  if (!items.length) {{
    el.innerHTML = '<div class="hint" style="padding:10px 0">No spikes, anomalies, or crashes in this range.</div>';
    return;
  }}
  el.innerHTML = items.map((it, idx) =>
    `<div class="row-item" onclick="inspectItem(${{idx}})">
      <div><span class="pill warn">${{esc(it.kind)}}</span> <b>${{esc(it.label)}}</b><div class="hint">${{esc(it.sub.slice(0,90))}}</div></div>
      <div class="mono hint">${{fmtTime(it.ts)}}</div>
    </div>`
  ).join('');
  window._evItems = items;
  // Auto-inspect the most recent spike/anomaly if present
  inspectItem(0);
}}

function inspectItem(idx) {{
  const it = window._evItems[idx];
  if (!it) return;
  inspectMoment(it.ts, it.sp || null, it.an || null, it.ev || null);
}}

function renderProcEvents() {{
  const q = (document.getElementById('procFilter').value || '').toLowerCase();
  const kind = document.getElementById('procKind').value;
  const rows = D.proc_events.filter(p =>
    (kind === 'all' || p.kind === kind) &&
    (!q || p.identity.toLowerCase().includes(q) || p.name.toLowerCase().includes(q) || p.detail.toLowerCase().includes(q))
  );
  const el = document.getElementById('procTableWrap');
  if (!rows.length) {{
    el.innerHTML = '<div class="hint" style="padding:10px 0">No matching process lifecycle events.</div>';
    return;
  }}
  el.innerHTML = `<table><tr><th>Time</th><th>Kind</th><th>Process</th><th class="num">RAM</th><th class="num">CPU</th><th>Detail</th></tr>` +
    rows.map(r => `<tr style="cursor:pointer" onclick="inspectMoment(${{r.ts}})">
      <td class="mono">${{fmtTime(r.ts)}}</td>
      <td><span class="pill">${{esc(r.kind)}}</span></td>
      <td><b>${{esc(r.identity)}}</b></td>
      <td class="num">${{r.rss_mb}} MB</td>
      <td class="num">${{r.cpu.toFixed(0)}}%</td>
      <td class="hint">${{esc(r.detail)}}</td>
    </tr>`).join('') + `</table>`;
}}

function renderBootsAndGaps() {{
  const bw = document.getElementById('bootsWrap');
  if (!D.boots.length) {{
    bw.innerHTML = '<div class="hint">No boot lifecycle rows recorded yet.</div>';
  }} else {{
    bw.innerHTML = `<table><tr><th>Boot ID</th><th>Started</th><th>State / End Reason</th><th class="num">Uptime</th><th class="num">Restarts / Fails</th><th class="num">Suspends</th></tr>` +
      D.boots.map(b => {{
        const end = b.ended_ts || b.last_seen_ts;
        const up = Math.max(0, end - b.kernel_boot_ts);
        const cls = (b.end_reason === 'system_crash') ? 'warn' : 'good';
        return `<tr>
          <td class="mono">${{esc(b.boot_id.slice(0,8))}}</td>
          <td>${{fmtTime(b.first_seen_ts)}}</td>
          <td><span class="pill ${{cls}}">${{esc(b.end_reason)}}</span></td>
          <td class="num">${{fmtDur(up)}}</td>
          <td class="num">${{b.daemon_restarts}} / ${{b.daemon_failures}}</td>
          <td class="num">${{b.suspends}} (${{fmtDur(b.suspend_secs)}})</td>
        </tr>`;
      }}).join('') + `</table>`;
  }}

  const gw = document.getElementById('gapsWrap');
  if (D.gaps.length) {{
    gw.innerHTML = `<h2>Monitoring Gaps (${{D.gaps.length}})</h2><table><tr><th>From</th><th>To</th><th class="num">Duration</th><th>Cause</th><th>Detail</th></tr>` +
      D.gaps.map(g => `<tr>
        <td class="mono">${{fmtTime(g.start_ts)}}</td>
        <td class="mono">${{fmtTime(g.end_ts)}}</td>
        <td class="num">${{fmtDur(g.duration_secs)}}</td>
        <td><span class="pill">${{esc(g.kind)}}</span></td>
        <td class="hint">${{esc(g.detail)}}</td>
      </tr>`).join('') + `</table>`;
  }}
}}

// Chart mouse interactions (hover tooltip, drag zoom, click inspect)
const canvas = document.getElementById('mainChart');
const tip = document.getElementById('tip');
function tsAtClientX(clientX) {{
  const rect = canvas.getBoundingClientRect();
  const padL = 42, padR = 16;
  const cw = Math.max(1, rect.width - padL - padR);
  const frac = Math.max(0, Math.min(1, (clientX - rect.left - padL) / cw));
  const pts = visibleSeries();
  if (!pts.length) return viewStart;
  const t0 = pts[0][0], t1 = Math.max(t0 + 1, pts[pts.length - 1][0]);
  return Math.round(t0 + frac * (t1 - t0));
}}

canvas.addEventListener('mousedown', e => {{
  const rect = canvas.getBoundingClientRect();
  dragStartX = e.clientX - rect.left;
  dragCurX = dragStartX;
}});
window.addEventListener('mouseup', e => {{
  if (dragStartX === null) return;
  const rect = canvas.getBoundingClientRect();
  const endX = e.clientX - rect.left;
  const delta = Math.abs(endX - dragStartX);
  if (delta > 18) {{
    const a = tsAtClientX(rect.left + Math.min(dragStartX, endX));
    const b = tsAtClientX(rect.left + Math.max(dragStartX, endX));
    if (b - a >= 30) {{
      viewStart = a; viewEnd = b;
      renderHeaderAndKpis();
    }}
  }} else {{
    const clickTs = tsAtClientX(e.clientX);
    // Prefer snapping to nearest spike/anomaly within 3% of visible window
    const snapWin = Math.max(60, (viewEnd - viewStart) * 0.03);
    let bestSp = null, bestD = snapWin;
    for (const sp of D.spikes) {{
      const d = Math.abs(sp.ts - clickTs);
      if (d < bestD) {{ bestD = d; bestSp = sp; }}
    }}
    if (bestSp) inspectMoment(bestSp.ts, bestSp, null, null);
    else inspectMoment(clickTs, null, null, null);
  }}
  dragStartX = null; dragCurX = null; drawChart();
}});
canvas.addEventListener('mousemove', e => {{
  const rect = canvas.getBoundingClientRect();
  if (dragStartX !== null) {{
    dragCurX = e.clientX - rect.left;
    drawChart();
  }}
  const pts = visibleSeries();
  if (!pts.length) return;
  const ts = tsAtClientX(e.clientX);
  const p = nearestPoint(pts, ts);
  if (!p) return;
  tip.style.display = 'block';
  tip.style.left = Math.min(rect.width - 210, Math.max(10, e.clientX - rect.left + 12)) + 'px';
  tip.style.top = '18px';
  const temp = p[8] !== null ? `${{p[8].toFixed(0)}}°C` : 'n/a';
  tip.innerHTML = `<div><b>${{fmtTime(p[0])}}</b></div><div>CPU ${{p[1].toFixed(1)}}% (pk ${{p[2].toFixed(0)}}%) &middot; RAM ${{p[3].toFixed(1)}}%</div><div>Swap ${{p[5].toFixed(0)}}% &middot; Temp ${{temp}} &middot; Load ${{p[7].toFixed(2)}}</div>`;
}});
canvas.addEventListener('mouseleave', () => {{ tip.style.display = 'none'; }});
window.addEventListener('resize', drawChart);

if (IS_LIVE) {{
  const lc = document.getElementById('liveControls');
  if (lc) lc.style.display = 'inline-flex';
}}

function loadRange(range) {{
  if (!IS_LIVE) return;
  fetch('/api/data?range=' + encodeURIComponent(range))
    .then(r => r.ok ? r.json() : null)
    .then(next => {{
      if (!next) return;
      D = next;
      viewStart = D.start_ts;
      viewEnd = D.end_ts;
      selectedTs = null;
      renderHeaderAndKpis();
      renderEventList();
      renderProcEvents();
      renderBootsAndGaps();
      drawChart();
    }})
    .catch(() => {{}});
}}

renderHeaderAndKpis();
renderEventList();
renderProcEvents();
renderBootsAndGaps();
drawChart();
</script>
</body>
</html>"#,
        title = title,
        paper = style::PAPER,
        surface = style::SURFACE,
        ink = style::INK,
        muted = style::MUTED,
        faint = style::FAINT,
        line = style::LINE,
        accent = style::ACCENT,
        warn = style::WARN,
        sans = style::SANS,
        mono = style::MONO,
        data_json = data_json
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    fn test_cfg() -> Config {
        Config::for_test()
    }

    #[test]
    fn json_escape_prevents_script_breakout() {
        let s = json_escape("</script><script>alert(\"x\")</script>");
        assert!(!s.contains("</script>"));
        assert!(s.contains("\\u003c/script>"));
    }

    #[test]
    fn build_dashboard_embeds_series_spikes_anomalies_and_boots() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let cfg = test_cfg();

        let base_ts = 1_700_000_000i64;
        for i in 0..6 {
            let ts = base_ts + i * 10;
            conn.execute(
                "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
                 VALUES (?1, ?2, 62.0, 4.0, 1.8, 68.0, 1000, 500)",
                params![ts, 20.0 + i as f64 * 12.0],
            )
            .unwrap();
        }
        conn.execute(
            "INSERT INTO top_procs(ts,name,cpu,rss_kb) VALUES (?1,'Firefox',45.0,4096000)",
            params![base_ts + 50],
        )
        .unwrap();
        db::insert_spike(&conn, base_ts + 50, "CPU 80%", "Firefox 45% / 4000 MB").unwrap();
        db::insert_anomaly(
            &conn,
            base_ts + 50,
            "app",
            "Firefox",
            "rss_mb",
            7000.0,
            2000.0,
            200.0,
            16.8,
            "Firefox jumped to 7 GB",
        )
        .unwrap();
        conn.execute(
            "INSERT INTO boots(boot_id,kernel_boot_ts,first_seen_ts,last_seen_ts,end_reason)
             VALUES ('boot-xyz', ?1, ?1, ?2, 'running')",
            params![base_ts - 100, base_ts + 50],
        )
        .unwrap();

        let (title, html) = build_dashboard(&conn, &cfg, "24h").unwrap().unwrap();
        assert!(title.contains("last 24h"));
        assert!(html.contains("\"spikes\":[{\"ts\":"));
        assert!(html.contains("\"Firefox\""));
        assert!(html.contains("Firefox jumped to 7 GB"));
        assert!(html.contains("boot-xyz"));
        assert!(html.contains("Moment Inspector"));
    }

    #[test]
    fn build_dashboard_uses_daily_summary_when_raw_samples_pruned() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let cfg = test_cfg();

        let today = Local::now().format("%Y-%m-%d").to_string();
        conn.execute(
            "INSERT INTO daily_summary(day,samples,sample_secs,cpu_avg,cpu_peak,mem_avg,mem_peak,swap_peak,load_peak,temp_avg,temp_peak,rx_bytes,tx_bytes,crashes,spikes,anomalies,suspends,updated_ts)
             VALUES (?1, 500, 10, 22.0, 81.0, 58.0, 74.0, 1.0, 2.5, 55.0, 72.0, 100, 50, 0, 1, 0, 0, 1000)",
            params![today],
        )
        .unwrap();

        let (_, html) = build_dashboard(&conn, &cfg, &today).unwrap().unwrap();
        assert!(html.contains("22.00"));
        assert!(html.contains("81.00"));
    }
}
