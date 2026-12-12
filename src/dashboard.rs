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
    swap_in_kb: i64,
    swap_out_kb: i64,
    psi_some_avg: Option<f64>,
    psi_some_max: Option<f64>,
    psi_full_avg: Option<f64>,
    psi_full_max: Option<f64>,
    throttle_events: i64,
}

type AppPoint = (i64, i64, f64);
type AppSeriesEntry = (String, Vec<AppPoint>);
type AppSeries = Vec<AppSeriesEntry>;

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

fn local_day_ts(day: &str, end_of_day: bool) -> Option<i64> {
    let d = NaiveDate::parse_from_str(day, "%Y-%m-%d").ok()?;
    let t = if end_of_day {
        NaiveTime::from_hms_opt(23, 59, 59)?
    } else {
        NaiveTime::MIN
    };
    let dt = d.and_time(t);
    let local = Local.from_local_datetime(&dt);
    let resolved = if end_of_day {
        local.single().or_else(|| local.latest())
    } else {
        local.single().or_else(|| local.earliest())
    };
    resolved.map(|v| v.timestamp())
}

/// Resolve a range string (`24h`, `7d`, `30d`, `90d`, `all`, or `YYYY-MM-DD`) into `(start_ts, end_ts, label)`.
pub fn resolve_range(conn: &Connection, spec: &str) -> Result<(i64, i64, String), String> {
    if NaiveDate::parse_from_str(spec, "%Y-%m-%d").is_ok() {
        let start_ts = local_day_ts(spec, false).ok_or("cannot resolve local start time")?;
        let end_ts = local_day_ts(spec, true).ok_or("cannot resolve local end time")?;
        return Ok((start_ts, end_ts, spec.to_string()));
    }

    let latest_sample: Option<i64> = conn
        .query_row("SELECT MAX(ts) FROM samples", [], |r| r.get(0))
        .ok()
        .flatten();
    let latest_summary: Option<i64> = conn
        .query_row("SELECT MAX(day) FROM daily_summary", [], |r| {
            r.get::<_, Option<String>>(0)
        })
        .ok()
        .flatten()
        .and_then(|d| local_day_ts(&d, true));
    let anchor = latest_sample
        .or(latest_summary)
        .unwrap_or_else(|| chrono::Utc::now().timestamp());

    match spec {
        "24h" => Ok((anchor - 86_400, anchor, "last 24h".into())),
        "7d" => Ok((anchor - 7 * 86_400, anchor, "last 7d".into())),
        "30d" => Ok((anchor - 30 * 86_400, anchor, "last 30d".into())),
        "90d" => Ok((anchor - 90 * 86_400, anchor, "last 90d".into())),
        "all" => {
            let earliest_sample: Option<i64> = conn
                .query_row("SELECT MIN(ts) FROM samples", [], |r| r.get(0))
                .ok()
                .flatten();
            let earliest_summary: Option<i64> = conn
                .query_row("SELECT MIN(day) FROM daily_summary", [], |r| {
                    r.get::<_, Option<String>>(0)
                })
                .ok()
                .flatten()
                .and_then(|d| local_day_ts(&d, false));
            let earliest = match (earliest_sample, earliest_summary) {
                (Some(a), Some(b)) => Some(a.min(b)),
                (a, b) => a.or(b),
            };
            let start = earliest.unwrap_or(anchor - 86_400);
            Ok((start, anchor, "all history".into()))
        }
        _ => Err(format!(
            "unknown range '{spec}' (use 24h, 7d, 30d, 90d, all, or YYYY-MM-DD)"
        )),
    }
}

/// Build an empty payload JSON preserving metadata fields for live range switching.
pub fn empty_payload_json(conn: &Connection, cfg: &Config, range_spec: &str) -> Result<String, String> {
    let (start_ts, end_ts, label) = resolve_range(conn, range_spec)?;
    let host = sys::hostname();
    let mem_info = sys::read_mem();
    Ok(serialize_payload(
        &host,
        range_spec,
        &label,
        start_ts,
        end_ts,
        cfg.sample_secs.max(10) as i64,
        cfg.sample_secs.max(1) as i64,
        mem_info.mem_total_kb,
        mem_info.swap_total_kb,
        None,
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
        &[],
    ))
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
    let app_series =
        load_app_series(conn, start_ts, end_ts, bucket_secs).map_err(|e| e.to_string())?;

    let host = sys::hostname();
    let mem_info = sys::read_mem();
    let raw_start_ts = series.first().map(|p| p.ts);
    let mut all_points = day_summaries;
    all_points.extend(series);

    let data_json = serialize_payload(
        &host,
        range_spec,
        &label,
        start_ts,
        end_ts,
        bucket_secs,
        cfg.sample_secs.max(1) as i64,
        mem_info.mem_total_kb,
        mem_info.swap_total_kb,
        raw_start_ts,
        &all_points,
        &spikes,
        &anomalies,
        &events,
        &gaps,
        &boots,
        &proc_events,
        &snapshots,
        &app_series,
    );
    Ok(Some((host, label, data_json)))
}

/// Build full-resolution memory history JSON for a single canonical app (`pulse serve` `/api/proc`).
pub fn build_proc_history_json(
    conn: &Connection,
    cfg: &Config,
    name: &str,
    range_spec: &str,
) -> Result<String, String> {
    let (start_ts, end_ts, _label) = resolve_range(conn, range_spec)?;
    let canon = group::canonical(name);
    let span = (end_ts - start_ts).max(1);
    let bkt = (span / 300).max(cfg.sample_secs.max(30) as i64);

    let mut pts: Vec<(i64, i64, f64)> = {
        let mut st = conn
            .prepare(
                "SELECT (ts / ?4) * ?4 AS b, MAX(rss_kb) / 1024, AVG(cpu)
                 FROM top_procs
                 WHERE ts >= ?1 AND ts <= ?2 AND (name = ?3 OR LOWER(name) = LOWER(?3))
                 GROUP BY b ORDER BY b",
            )
            .map_err(|e| e.to_string())?;
        let v = st
            .query_map(params![start_ts, end_ts, canon, bkt], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(|e| e.to_string())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| e.to_string())?;
        v
    };

    if pts.is_empty() {
        let mut st = conn
            .prepare(
                "SELECT hour_ts, rss_max_kb / 1024, cpu_sum * 1.0 / MAX(samples, 1)
                 FROM app_hourly
                 WHERE hour_ts >= ?1 AND hour_ts <= ?2 AND (name = ?3 OR LOWER(name) = LOWER(?3))
                 ORDER BY hour_ts",
            )
            .map_err(|e| e.to_string())?;
        pts = st
            .query_map(params![start_ts, end_ts, canon], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?))
            })
            .map_err(|e| e.to_string())?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(|e| e.to_string())?;
    }

    let mut j = format!("{{\"name\":{},\"points\":[", json_escape(&canon));
    for (i, (ts, mb, cpu)) in pts.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(j, "[{ts},{mb},{}]", json_num(*cpu));
    }
    j.push_str("]}");
    Ok(j)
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
        let sql_v5 = "SELECT ts, cpu, cpu, mem_pct, mem_pct, swap_pct, swap_pct, load1, temp, temp,
                             swap_in_kb, swap_out_kb, mem_psi_some, mem_psi_some, mem_psi_full, mem_psi_full, throttle_events
                      FROM samples WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts";
        let sql_v4 = "SELECT ts, cpu, cpu, mem_pct, mem_pct, swap_pct, swap_pct, load1, temp, temp,
                             swap_in_kb, swap_out_kb, NULL, NULL, NULL, NULL, 0
                      FROM samples WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts";
        let sql_v3 = "SELECT ts, cpu, cpu, mem_pct, mem_pct, swap_pct, swap_pct, load1, temp, temp,
                             0, 0, NULL, NULL, NULL, NULL, 0
                      FROM samples WHERE ts >= ?1 AND ts <= ?2 ORDER BY ts";
        let mut st = conn
            .prepare(sql_v5)
            .or_else(|_| conn.prepare(sql_v4))
            .or_else(|_| conn.prepare(sql_v3))?;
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
                    swap_in_kb: r.get(10)?,
                    swap_out_kb: r.get(11)?,
                    psi_some_avg: r.get(12)?,
                    psi_some_max: r.get(13)?,
                    psi_full_avg: r.get(14)?,
                    psi_full_max: r.get(15)?,
                    throttle_events: r.get(16)?,
                })
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        return Ok(rows);
    }

    let sql_v5 = "SELECT (ts / ?3) * ?3 AS bkt,
                         AVG(cpu), MAX(cpu),
                         AVG(mem_pct), MAX(mem_pct),
                         AVG(swap_pct), MAX(swap_pct),
                         AVG(load1), AVG(temp), MAX(temp),
                         COALESCE(SUM(swap_in_kb),0), COALESCE(SUM(swap_out_kb),0),
                         AVG(mem_psi_some), MAX(mem_psi_some),
                         AVG(mem_psi_full), MAX(mem_psi_full),
                         COALESCE(SUM(throttle_events),0)
                  FROM samples
                  WHERE ts >= ?1 AND ts <= ?2
                  GROUP BY bkt
                  ORDER BY bkt";
    let sql_v4 = "SELECT (ts / ?3) * ?3 AS bkt,
                         AVG(cpu), MAX(cpu),
                         AVG(mem_pct), MAX(mem_pct),
                         AVG(swap_pct), MAX(swap_pct),
                         AVG(load1), AVG(temp), MAX(temp),
                         COALESCE(SUM(swap_in_kb),0), COALESCE(SUM(swap_out_kb),0),
                         NULL, NULL, NULL, NULL, 0
                  FROM samples
                  WHERE ts >= ?1 AND ts <= ?2
                  GROUP BY bkt
                  ORDER BY bkt";
    let sql_v3 = "SELECT (ts / ?3) * ?3 AS bkt,
                         AVG(cpu), MAX(cpu),
                         AVG(mem_pct), MAX(mem_pct),
                         AVG(swap_pct), MAX(swap_pct),
                         AVG(load1), AVG(temp), MAX(temp),
                         0, 0, NULL, NULL, NULL, NULL, 0
                  FROM samples
                  WHERE ts >= ?1 AND ts <= ?2
                  GROUP BY bkt
                  ORDER BY bkt";
    let mut st = conn
        .prepare(sql_v5)
        .or_else(|_| conn.prepare(sql_v4))
        .or_else(|_| conn.prepare(sql_v3))?;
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
                swap_in_kb: r.get(10)?,
                swap_out_kb: r.get(11)?,
                psi_some_avg: r.get(12)?,
                psi_some_max: r.get(13)?,
                psi_full_avg: r.get(14)?,
                psi_full_max: r.get(15)?,
                throttle_events: r.get(16)?,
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
    let start_day = DateTime::from_timestamp(start_ts, 0)
        .map(|d| d.with_timezone(&Local).format("%Y-%m-%d").to_string())
        .unwrap_or_default();
    let (sql_v5, sql_v4, sql_v3, bound_day) = if let Some(first_raw) = existing.first() {
        // Fill pruned days strictly before the earliest raw sample in the window.
        let first_raw_day = DateTime::from_timestamp(first_raw.ts, 0)
            .map(|d| d.with_timezone(&Local).format("%Y-%m-%d").to_string())
            .unwrap_or_default();
        if first_raw_day <= start_day {
            return Ok(Vec::new());
        }
        (
            "SELECT day, cpu_avg, cpu_peak, mem_avg, mem_peak, swap_peak, load_peak, temp_avg, temp_peak,
                    swap_in_kb, swap_out_kb, mem_psi_peak, throttle_events
             FROM daily_summary WHERE day >= ?1 AND day < ?2 ORDER BY day",
            "SELECT day, cpu_avg, cpu_peak, mem_avg, mem_peak, swap_peak, load_peak, temp_avg, temp_peak,
                    swap_in_kb, swap_out_kb, NULL, 0
             FROM daily_summary WHERE day >= ?1 AND day < ?2 ORDER BY day",
            "SELECT day, cpu_avg, cpu_peak, mem_avg, mem_peak, swap_peak, load_peak, temp_avg, temp_peak,
                    0, 0, NULL, 0
             FROM daily_summary WHERE day >= ?1 AND day < ?2 ORDER BY day",
            first_raw_day,
        )
    } else {
        let end_day = DateTime::from_timestamp(end_ts, 0)
            .map(|d| d.with_timezone(&Local).format("%Y-%m-%d").to_string())
            .unwrap_or_default();
        (
            "SELECT day, cpu_avg, cpu_peak, mem_avg, mem_peak, swap_peak, load_peak, temp_avg, temp_peak,
                    swap_in_kb, swap_out_kb, mem_psi_peak, throttle_events
             FROM daily_summary WHERE day >= ?1 AND day <= ?2 ORDER BY day",
            "SELECT day, cpu_avg, cpu_peak, mem_avg, mem_peak, swap_peak, load_peak, temp_avg, temp_peak,
                    swap_in_kb, swap_out_kb, NULL, 0
             FROM daily_summary WHERE day >= ?1 AND day <= ?2 ORDER BY day",
            "SELECT day, cpu_avg, cpu_peak, mem_avg, mem_peak, swap_peak, load_peak, temp_avg, temp_peak,
                    0, 0, NULL, 0
             FROM daily_summary WHERE day >= ?1 AND day <= ?2 ORDER BY day",
            end_day,
        )
    };
    let mut st = conn
        .prepare(sql_v5)
        .or_else(|_| conn.prepare(sql_v4))
        .or_else(|_| conn.prepare(sql_v3))?;
    let rows = st.query_map(params![start_day, bound_day], |r| {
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
            r.get::<_, i64>(9)?,
            r.get::<_, i64>(10)?,
            r.get::<_, Option<f64>>(11)?,
            r.get::<_, i64>(12)?,
        ))
    })?;
    let mut out = Vec::new();
    for row in rows {
        let (
            day,
            cpu_avg,
            cpu_peak,
            mem_avg,
            mem_peak,
            swap_peak,
            load_peak,
            temp_avg,
            temp_peak,
            swap_in_kb,
            swap_out_kb,
            mem_psi_some,
            throttle_events,
        ) = row?;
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
            swap_in_kb,
            swap_out_kb,
            psi_some_avg: mem_psi_some,
            psi_some_max: mem_psi_some,
            psi_full_avg: None,
            psi_full_max: None,
            throttle_events,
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

fn load_app_series(
    conn: &Connection,
    start_ts: i64,
    end_ts: i64,
    bucket_secs: i64,
) -> rusqlite::Result<AppSeries> {
    let app_bkt = ((end_ts - start_ts).max(1) / 240).max(bucket_secs).max(60);
    let mut by_app: HashMap<String, HashMap<i64, (i64, f64)>> = HashMap::new();

    {
        let mut st = conn.prepare(
            "SELECT (ts / ?3) * ?3 AS bkt, name, MAX(rss_kb) / 1024, AVG(cpu)
             FROM top_procs
             WHERE ts >= ?1 AND ts <= ?2
             GROUP BY bkt, name",
        )?;
        let rows = st.query_map(params![start_ts, end_ts, app_bkt], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                group::canonical(&r.get::<_, String>(1)?),
                r.get::<_, i64>(2)?,
                r.get::<_, f64>(3)?,
            ))
        })?;
        for row in rows {
            let (bkt, name, mb, cpu) = row?;
            let entry = by_app.entry(name).or_default().entry(bkt).or_insert((0, 0.0));
            entry.0 = entry.0.max(mb);
            entry.1 += cpu;
        }
    }

    if by_app.is_empty() {
        let mut st = conn.prepare(
            "SELECT hour_ts, name, rss_max_kb / 1024, cpu_sum * 1.0 / MAX(samples, 1)
             FROM app_hourly
             WHERE hour_ts >= ?1 AND hour_ts <= ?2",
        )?;
        let rows = st.query_map(params![start_ts, end_ts], |r| {
            Ok((
                r.get::<_, i64>(0)?,
                group::canonical(&r.get::<_, String>(1)?),
                r.get::<_, i64>(2)?,
                r.get::<_, f64>(3)?,
            ))
        })?;
        for row in rows {
            let (ts, name, mb, cpu) = row?;
            let entry = by_app.entry(name).or_default().entry(ts).or_insert((0, 0.0));
            entry.0 = entry.0.max(mb);
            entry.1 += cpu;
        }
    }

    let mut ranked: Vec<(String, i64, Vec<AppPoint>)> = by_app
        .into_iter()
        .map(|(name, map)| {
            let mut pts: Vec<AppPoint> =
                map.into_iter().map(|(ts, (mb, cpu))| (ts, mb, cpu)).collect();
            pts.sort_by_key(|p| p.0);
            let peak = pts.iter().map(|p| p.1).max().unwrap_or(0);
            (name, peak, pts)
        })
        .collect();
    ranked.sort_by_key(|r| std::cmp::Reverse(r.1));
    ranked.truncate(12);
    Ok(ranked.into_iter().map(|(n, _, pts)| (n, pts)).collect())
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
    range_spec: &str,
    label: &str,
    start_ts: i64,
    end_ts: i64,
    bucket_secs: i64,
    sample_secs: i64,
    mem_total_kb: u64,
    swap_total_kb: u64,
    raw_start_ts: Option<i64>,
    series: &[SeriesPoint],
    spikes: &[SpikePoint],
    anomalies: &[AnomalyPoint],
    events: &[EventPoint],
    gaps: &[GapPoint],
    boots: &[BootRow],
    proc_events: &[ProcEventRow],
    snapshots: &[SnapPoint],
    app_series: &[AppSeriesEntry],
) -> String {
    let mut j = String::with_capacity(series.len() * 88 + 8192);
    let raw_start = raw_start_ts
        .map(|v| v.to_string())
        .unwrap_or_else(|| "null".into());
    let _ = write!(
        j,
        "{{\"host\":{},\"range_spec\":{},\"range\":{},\"start_ts\":{start_ts},\"end_ts\":{end_ts},\"bucket_secs\":{bucket_secs},\"sample_secs\":{sample_secs},\"mem_total_kb\":{mem_total_kb},\"swap_total_kb\":{swap_total_kb},\"raw_start_ts\":{raw_start},\"series\":[",
        json_escape(host),
        json_escape(range_spec),
        json_escape(label)
    );
    for (i, s) in series.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(
            j,
            "[{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{},{}]",
            s.ts,
            json_num(s.cpu_avg),
            json_num(s.cpu_max),
            json_num(s.mem_avg),
            json_num(s.mem_max),
            json_num(s.swap_avg),
            json_num(s.swap_max),
            json_num(s.load_avg),
            json_opt_num(s.temp_avg),
            json_opt_num(s.temp_max),
            s.swap_in_kb,
            s.swap_out_kb,
            json_opt_num(s.psi_some_avg),
            json_opt_num(s.psi_some_max),
            json_opt_num(s.psi_full_avg),
            json_opt_num(s.psi_full_max),
            s.throttle_events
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
    j.push_str("],\"app_series\":{");
    for (i, (name, pts)) in app_series.iter().enumerate() {
        if i > 0 {
            j.push(',');
        }
        let _ = write!(j, "{}:[", json_escape(name));
        for (k, (ts, mb, cpu)) in pts.iter().enumerate() {
            if k > 0 {
                j.push(',');
            }
            let _ = write!(j, "[{ts},{mb},{}]", json_num(*cpu));
        }
        j.push(']');
    }
    j.push_str("}}");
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
  display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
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
.legend label, .legend > span {{ display: inline-flex; align-items: center; gap: 5px; }}
.legend label {{ cursor: pointer; }}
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
      <h1 id="pageTitle">{title}</h1>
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
  <div class="card" id="coverageBarWrap" style="margin-bottom:14px;display:none"></div>

  <div class="chart-card">
    <div class="chart-head">
      <div class="legend">
        <label><input type="checkbox" checked onchange="toggleSeries('cpu',this.checked)"><span class="swatch" style="background:#2f6f5e"></span>CPU %</label>
        <label><input type="checkbox" checked onchange="toggleSeries('mem',this.checked)"><span class="swatch" style="background:#3b6ea5"></span>RAM %</label>
        <label><input type="checkbox" checked onchange="toggleSeries('swap',this.checked)"><span class="swatch" style="background:#8a5a8c"></span>Swap %</label>
        <label><input type="checkbox" checked onchange="toggleSeries('temp',this.checked)"><span class="swatch" style="background:#c47f17"></span>Temp °C</label>
        <label><input type="checkbox" onchange="toggleSeries('psi',this.checked)"><span class="swatch" style="background:#b91c1c"></span>Mem PSI %</label>
        <label><input type="checkbox" onchange="toggleSeries('load',this.checked)"><span class="swatch" style="background:#6b7075"></span>Load ×10</label>
        <label><input type="checkbox" checked onchange="toggleMarkers(this.checked)"><span class="swatch" style="background:#b0533a"></span>Spikes &amp; Anomalies</label>
      </div>
      <div class="hint">Drag horizontally to zoom &middot; Click anywhere or on a marker to inspect</div>
    </div>
    <canvas id="mainChart"></canvas>
    <div class="tooltip" id="tip"></div>
  </div>

  <div class="chart-card">
    <div class="chart-head">
      <h2 style="margin:0">Memory Pressure (PSI avg10) &amp; Swap Activity Timeline</h2>
      <div class="legend">
        <span><span class="swatch" style="background:#c47f17"></span>PSI some (%)</span>
        <span><span class="swatch" style="background:#b91c1c"></span>PSI full (%)</span>
        <span><span class="swatch" style="background:#8a5a8c"></span>Swap used (%)</span>
        <span><span class="swatch" style="background:#2f6f5e"></span>Swap-in (MB)</span>
        <span><span class="swatch" style="background:#b0533a"></span>Swap-out (MB)</span>
      </div>
    </div>
    <canvas id="psiSwapChart" style="height:150px"></canvas>
  </div>

  <div class="card" style="margin-bottom:14px" id="procHistoryCard">
    <div class="chart-head">
      <h2 style="margin:0">Process Memory History &middot; Group vs Individual Processes</h2>
      <div class="controls">
        <select id="procHistorySelect" onchange="selectProcessHistory(this.value)"></select>
      </div>
    </div>
    <div class="hint" id="procHistoryMeta" style="margin-bottom:8px">Select or click any app/process to view its app-group PSS timeline separately from individual PID lifecycle records (never double-counted).</div>
    <canvas id="procChart" style="height:170px;display:none"></canvas>
    <div id="procHistoryDetail" style="margin-top:8px"></div>
  </div>

  <div class="grid-2">
    <div class="card">
      <h2>Moment Inspector</h2>
      <div id="inspectorBody" class="hint">Click any spike marker or point on the chart to inspect processes and context at that moment.</div>
    </div>
    <div class="card">
      <div class="chart-head" style="margin-bottom:6px">
        <h2 style="margin:0">Spikes, Anomalies &amp; Events (<span id="eventCount">0</span>)</h2>
        <select id="eventCategory" onchange="renderEventList()">
          <option value="all">All categories</option>
          <option value="system">System events (crashes)</option>
          <option value="anomaly">Anomalies &amp; leaks</option>
          <option value="spike">Threshold spikes</option>
        </select>
      </div>
      <div class="hint" style="margin-bottom:6px">System events = crash/unclean restart; Spikes = threshold crossings; Anomalies = sustained baseline deviation or leak.</div>
      <div class="list" id="eventList"></div>
    </div>
  </div>

  <div class="card" style="margin-bottom:14px">
    <div class="chart-head">
      <h2 style="margin:0">Process Lifecycle, Growth &amp; Leaks</h2>
      <div class="controls">
        <input type="text" id="procFilter" placeholder="Filter app / script..." oninput="renderProcEvents()">
        <select id="procKind" onchange="renderProcEvents()">
          <option value="all">All kinds</option>
          <option value="leak">leak</option>
          <option value="growth">growth</option>
          <option value="start">start</option>
          <option value="stop">stop</option>
        </select>
      </div>
    </div>
    <div class="list" id="procTableWrap"></div>
  </div>

  <div class="card" style="margin-bottom:14px" id="offendersCard">
    <h2>Recurring Offenders &middot; Process Fingerprinting</h2>
    <div id="offendersWrap"></div>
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
// Series row format: [ts, cpu_avg, cpu_max, mem_avg, mem_max, swap_avg, swap_max, load_avg, temp_avg, temp_max, swap_in_kb, swap_out_kb, psi_some_avg, psi_some_max, psi_full_avg, psi_full_max, throttle_events]
const vis = {{ cpu: true, mem: true, swap: true, temp: true, psi: false, load: false }};
let selectedProcName = null;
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
  const heading = `${{D.host || 'pulse'}} · ${{D.range || ''}}`;
  const titleEl = document.getElementById('pageTitle');
  if (titleEl) titleEl.textContent = heading;
  document.title = `pulse · ${{heading}}`;
  const pts = visibleSeries();
  const hasRange = Number.isFinite(viewStart) && Number.isFinite(viewEnd);
  document.getElementById('metaLine').textContent = hasRange
    ? `${{pts.length}} point(s) · ${{fmtTime(viewStart)}} to ${{fmtTime(viewEnd)}} · bucket ${{D.bucket_secs || 0}}s`
    : `${{pts.length}} point(s)`;
  if (!pts.length) {{
    document.getElementById('kpiStrip').innerHTML = '<div class="card">No samples in range.</div>';
    const cb = document.getElementById('coverageBarWrap');
    if (cb) {{ cb.style.display = 'none'; cb.innerHTML = ''; }}
    return;
  }}
  let cpuSum = 0, cpuMax = 0, memSum = 0, memMax = 0, swapMax = 0, swapInKb = 0, swapOutKb = 0, tempSum = 0, tempN = 0, tempMax = -Infinity, psiSomeSum = 0, psiSomeN = 0, psiSomeMax = -1, psiFullSum = 0, psiFullN = 0, psiFullMax = -1, throttleSum = 0;
  for (const p of pts) {{
    cpuSum += p[1]; cpuMax = Math.max(cpuMax, p[2]);
    memSum += p[3]; memMax = Math.max(memMax, p[4]);
    swapMax = Math.max(swapMax, p[6]);
    swapInKb += (p[10] || 0);
    swapOutKb += (p[11] || 0);
    if (p[8] !== null) {{ tempSum += p[8]; tempN++; }}
    if (p[9] !== null) tempMax = Math.max(tempMax, p[9]);
    if (p[12] !== null && p[12] !== undefined) {{ psiSomeSum += p[12]; psiSomeN++; }}
    if (p[13] !== null && p[13] !== undefined) psiSomeMax = Math.max(psiSomeMax, p[13]);
    if (p[14] !== null && p[14] !== undefined) {{ psiFullSum += p[14]; psiFullN++; }}
    if (p[15] !== null && p[15] !== undefined) psiFullMax = Math.max(psiFullMax, p[15]);
    throttleSum += (p[16] || 0);
  }}
  const n = pts.length;
  const lastPt = pts[n - 1];
  // Compute real sample coverage in [viewStart, viewEnd] excluding missing/suspended intervals
  const spanSecs = Math.max(1, (viewEnd || pts[n - 1][0]) - (viewStart || pts[0][0]));
  const stepSecs = Math.max(1, D.bucket_secs || D.sample_secs || 10);
  let coveredSecs = 0;
  for (let i = 0; i < n; i++) {{
    if (i === 0) {{
      coveredSecs += stepSecs;
    }} else {{
      const dt = pts[i][0] - pts[i - 1][0];
      if (dt <= gapBreakThreshold(pts[i][0])) coveredSecs += dt;
      else coveredSecs += stepSecs;
    }}
  }}
  coveredSecs = Math.min(spanSecs, coveredSecs);
  const covPct = Math.round((coveredSecs / spanSecs) * 100);
  const gapSecs = Math.max(0, spanSecs - coveredSecs);
  const covSub = gapSecs >= 120
    ? `${{fmtDur(coveredSecs)}} / ${{fmtDur(spanSecs)}} · ${{fmtDur(gapSecs)}} gap`
    : `${{fmtDur(coveredSecs)}} / ${{fmtDur(spanSecs)}}`;
  const covStyle = covPct < 80 ? ' style="color:var(--warn)"' : '';

  const winA = viewStart || pts[0][0], winB = viewEnd || pts[n - 1][0];
  const mergeIntervalSecs = intervals => {{
    if (!intervals.length) return 0;
    intervals.sort((a, b) => a[0] - b[0]);
    let total = 0, curA = intervals[0][0], curB = intervals[0][1];
    for (let i = 1; i < intervals.length; i++) {{
      if (intervals[i][0] <= curB) curB = Math.max(curB, intervals[i][1]);
      else {{ total += curB - curA; curA = intervals[i][0]; curB = intervals[i][1]; }}
    }}
    return total + (curB - curA);
  }};
  const suspIv = [], shutIv = [], failIv = [];
  for (const g of D.gaps) {{
    const a = Math.max(winA, g.start_ts), b = Math.min(winB, g.end_ts);
    if (b <= a) continue;
    if (g.kind === 'suspend') suspIv.push([a, b]);
    else if (g.kind === 'clean_shutdown') shutIv.push([a, b]);
    else if (g.kind === 'system_crash' || g.kind === 'daemon_failure' || g.kind === 'daemon_stopped' || g.kind === 'stall') failIv.push([a, b]);
  }}
  const suspSecs = mergeIntervalSecs(suspIv);
  const shutSecs = mergeIntervalSecs(shutIv);
  const failSecs = mergeIntervalSecs(failIv);
  const knownGapSecs = Math.min(Math.max(0, spanSecs - coveredSecs), suspSecs + shutSecs + failSecs);
  const scaleKnown = (suspSecs + shutSecs + failSecs) > 0 ? knownGapSecs / (suspSecs + shutSecs + failSecs) : 1;
  const suspDisp = Math.round(suspSecs * scaleKnown);
  const shutDisp = Math.round(shutSecs * scaleKnown);
  const failDisp = Math.round(failSecs * scaleKnown);
  const unknownDisp = Math.max(0, spanSecs - coveredSecs - suspDisp - shutDisp - failDisp);

  const memCapGb = (D.mem_total_kb || 0) / 1048576;
  const swapCapGb = (D.swap_total_kb || 0) / 1048576;
  const lastSwapPct = lastPt[5];
  const lastSwapGb = swapCapGb > 0 ? (lastSwapPct / 100 * swapCapGb).toFixed(1) : null;
  const peakSwapGb = swapCapGb > 0 ? (swapMax / 100 * swapCapGb).toFixed(1) : null;
  const ramSub = memCapGb > 0
    ? `peak ${{memMax.toFixed(0)}}% of ${{memCapGb.toFixed(1)}} GB`
    : `peak ${{memMax.toFixed(0)}}%`;
  const swapCapLine = swapCapGb > 0
    ? `Now ${{lastSwapGb}}/${{swapCapGb.toFixed(1)}} GB · Peak ${{swapMax.toFixed(0)}}% (${{peakSwapGb}} GB)`
    : `Peak ${{swapMax.toFixed(0)}}% in window`;
  const swapIoLine = (swapInKb + swapOutKb > 0)
    ? `I/O: ${{(swapInKb / 1024).toFixed(0)}} MB in / ${{(swapOutKb / 1024).toFixed(0)}} MB out`
    : 'I/O: Idle (0 MB)';
  const psiVal = psiSomeN ? `${{(psiSomeSum / psiSomeN).toFixed(2)}}%` : 'n/a';
  const psiSub = psiSomeN
    ? `some pk ${{psiSomeMax.toFixed(1)}}% · full ${{psiFullN ? (psiFullSum / psiFullN).toFixed(2) : '0.00'}}% avg / ${{psiFullMax >= 0 ? psiFullMax.toFixed(1) : '0.0'}}% pk`
    : 'requires /proc/pressure/memory';
  const tempSub = tempMax > -100
    ? (throttleSum > 0 ? `peak ${{tempMax.toFixed(0)}}°C · ${{throttleSum}} throttles` : `peak ${{tempMax.toFixed(0)}}°C · no throttling`)
    : 'no sensor';
  const kpis = [
    ['Coverage', `${{covPct}}%`, covSub, covStyle],
    ['CPU avg', (cpuSum / n).toFixed(1) + '%', `peak ${{cpuMax.toFixed(0)}}%`, ''],
    ['RAM avg', (memSum / n).toFixed(1) + '%', ramSub, ''],
    ['Swap Used (latest)', `${{lastSwapPct.toFixed(1)}}%`, `${{swapCapLine}} · ${{swapIoLine}}`, swapInKb + swapOutKb > 0 ? ' style="color:var(--warn)"' : ''],
    ['Memory PSI (some avg10)', psiVal, psiSub, psiFullMax >= 5 ? ' style="color:var(--warn)"' : ''],
    ['Temp', tempN ? (tempSum / tempN).toFixed(0) + '°C' : 'n/a', tempSub, throttleSum > 0 ? ' style="color:var(--warn)"' : ''],
    ['Spikes / Anomalies', `${{D.spikes.length}} / ${{D.anomalies.length}}`, `${{D.events.length}} system crash/daemon event(s)`, '']
  ];
  document.getElementById('kpiStrip').innerHTML = kpis.map(([l,v,s,st]) =>
    `<div class="card"><div class="card-label">${{l}}</div><div class="card-val"${{st}}>${{v}}</div><div class="card-sub">${{s}}</div></div>`
  ).join('');

  // 5-way coverage breakdown bar (Monitored / Suspended / Shutdown / Collector failure / Unknown missing)
  const cb = document.getElementById('coverageBarWrap');
  if (cb) {{
    const slices = [
      ['Monitored', coveredSecs, '#2f6f5e'],
      ['Suspended', suspDisp, '#3b6ea5'],
      ['Shutdown', shutDisp, '#6b7075'],
      ['Collector failure', failDisp, '#b0533a'],
      ['Unknown missing', unknownDisp, '#d8d5cd'],
    ];
    const barSegs = slices
      .filter(s => s[1] > 0)
      .map(([lbl, sec, col]) => {{
        const w = (sec / spanSecs) * 100;
        return `<div title="${{lbl}}: ${{fmtDur(sec)}} (${{w.toFixed(1)}}%)" style="width:${{w.toFixed(3)}}%;background:${{col}};height:10px"></div>`;
      }}).join('');
    const leg = slices
      .filter(s => s[1] >= 60 || s[0] === 'Monitored')
      .map(([lbl, sec, col]) => {{
        const pct = ((sec / spanSecs) * 100).toFixed(sec / spanSecs < 0.01 && sec > 0 ? 1 : 0);
        return `<span style="display:inline-flex;align-items:center;gap:5px"><span class="swatch" style="background:${{col}}"></span>${{lbl}} <b>${{pct}}%</b> (${{fmtDur(sec)}})</span>`;
      }}).join('');
    cb.style.display = 'block';
    cb.innerHTML = `<div style="display:flex;justify-content:space-between;align-items:center;margin-bottom:6px"><span style="font-size:12px;font-weight:600;color:var(--muted)">Time-window coverage breakdown</span><span class="hint">Window: ${{fmtDur(spanSecs)}}</span></div>
      <div style="display:flex;width:100%;border-radius:6px;overflow:hidden;background:#ece9e1;margin-bottom:8px">${{barSegs}}</div>
      <div style="display:flex;flex-wrap:wrap;gap:12px;font-size:12px;color:var(--muted)">${{leg}}</div>`;
  }}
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

function gapBreakThreshold(ts) {{
  const isSummary = D.raw_start_ts === null || ts < D.raw_start_ts;
  return isSummary ? 172800 : Math.max((D.bucket_secs || 10) * 4, 180);
}}

function chartGapsFor(pts, t0, t1) {{
  const out = [];
  for (const g of D.gaps) {{
    if (g.end_ts < t0 || g.start_ts > t1) continue;
    out.push(g);
  }}
  // Also highlight unrecorded data discontinuities so lines never bridge missing periods silently.
  for (let i = 1; i < pts.length; i++) {{
    const a = pts[i - 1][0], b = pts[i][0];
    const dt = b - a;
    if (dt <= gapBreakThreshold(b)) continue;
    const covered = out.some(g => g.start_ts <= b && g.end_ts >= a);
    if (!covered) {{
      out.push({{
        start_ts: a,
        end_ts: b,
        duration_secs: dt,
        kind: 'no_data',
        detail: 'No samples recorded during this interval'
      }});
    }}
  }}
  return out;
}}

function gapStyle(kind) {{
  if (kind === 'suspend') return {{ fill: 'rgba(59, 110, 165, 0.12)', stroke: 'rgba(59, 110, 165, 0.45)', text: '#2e5782', short: 'SUSPENDED', full: 'SYSTEM SUSPENDED' }};
  if (kind === 'system_crash' || kind === 'daemon_failure') return {{ fill: 'rgba(176, 83, 58, 0.14)', stroke: 'rgba(176, 83, 58, 0.50)', text: '#993d27', short: 'CRASH', full: kind === 'system_crash' ? 'SYSTEM CRASH GAP' : 'DAEMON FAILURE' }};
  if (kind === 'clean_shutdown') return {{ fill: 'rgba(107, 112, 117, 0.12)', stroke: 'rgba(107, 112, 117, 0.40)', text: '#4f5458', short: 'OFF', full: 'POWERED OFF' }};
  if (kind === 'daemon_stopped' || kind === 'stall') return {{ fill: 'rgba(107, 112, 117, 0.12)', stroke: 'rgba(107, 112, 117, 0.40)', text: '#4f5458', short: 'PAUSED', full: kind === 'stall' ? 'COLLECTOR STALL' : 'MONITOR PAUSED' }};
  return {{ fill: 'rgba(107, 112, 117, 0.09)', stroke: 'rgba(107, 112, 117, 0.35)', text: '#5e6468', short: 'NO DATA', full: 'NO DATA' }};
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

  const t0 = Number.isFinite(viewStart) ? Math.min(viewStart, pts[0][0]) : pts[0][0];
  const t1 = Math.max(t0 + 1, Number.isFinite(viewEnd) ? Math.max(viewEnd, pts[pts.length - 1][0]) : pts[pts.length - 1][0]);
  const xOf = ts => pad.l + ((ts - t0) / (t1 - t0)) * cw;
  const yOf = val => pad.t + ch - (Math.max(0, Math.min(100, val)) / 100) * ch;
  const visGaps = chartGapsFor(pts, t0, t1);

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

  // Monitoring & suspend gaps: shaded bands + dashed boundaries + centered annotation
  for (const g of visGaps) {{
    const st = gapStyle(g.kind);
    const gx1 = Math.max(pad.l, xOf(g.start_ts));
    const gx2 = Math.min(W - pad.r, xOf(g.end_ts));
    const bw = Math.max(2, gx2 - gx1);
    ctx.fillStyle = st.fill;
    ctx.fillRect(gx1, pad.t, bw, ch);

    // Subtle diagonal hatch for suspended/offline intervals
    ctx.save();
    ctx.beginPath();
    ctx.rect(gx1, pad.t, bw, ch);
    ctx.clip();
    ctx.strokeStyle = st.stroke;
    ctx.globalAlpha = 0.22;
    ctx.lineWidth = 1;
    for (let sx = gx1 - ch; sx < gx2 + ch; sx += 12) {{
      ctx.beginPath();
      ctx.moveTo(sx, pad.t + ch);
      ctx.lineTo(sx + ch, pad.t);
      ctx.stroke();
    }}
    ctx.restore();

    ctx.save();
    ctx.strokeStyle = st.stroke;
    ctx.setLineDash([3, 3]);
    ctx.lineWidth = 1;
    ctx.beginPath();
    ctx.moveTo(gx1, pad.t); ctx.lineTo(gx1, pad.t + ch);
    ctx.moveTo(gx2, pad.t); ctx.lineTo(gx2, pad.t + ch);
    ctx.stroke();
    ctx.restore();

    if (bw >= 54) {{
      const label = bw >= 140 ? `${{st.full}} · ${{fmtDur(g.duration_secs)}}` : st.short;
      ctx.save();
      ctx.font = '600 10px system-ui, sans-serif';
      const tw = ctx.measureText(label).width;
      const cx = gx1 + bw / 2;
      const cy = pad.t + ch / 2;
      if (tw + 14 <= bw) {{
        ctx.fillStyle = 'rgba(255, 255, 255, 0.88)';
        ctx.fillRect(cx - tw / 2 - 6, cy - 10, tw + 12, 20);
        ctx.strokeStyle = st.stroke;
        ctx.lineWidth = 1;
        ctx.strokeRect(cx - tw / 2 - 6, cy - 10, tw + 12, 20);
        ctx.fillStyle = st.text;
        ctx.textAlign = 'center';
        ctx.textBaseline = 'middle';
        ctx.fillText(label, cx, cy);
      }}
      ctx.restore();
    }}
  }}

  // Time labels
  ctx.fillStyle = '#7d8387';
  ctx.font = '11px system-ui, sans-serif';
  const ticks = 5;
  for (let i = 0; i <= ticks; i++) {{
    const ts = Math.round(t0 + (t1 - t0) * (i / ticks));
    const x = xOf(ts);
    ctx.fillText(fmtClock(ts).slice(0,5), Math.min(W - 44, Math.max(pad.l, x - 16)), H - 6);
  }}

  function hasGapBetween(a, b) {{
    if (b - a > gapBreakThreshold(b)) return true;
    for (const g of visGaps) {{
      if (g.start_ts < b && g.end_ts > a) return true;
    }}
    return false;
  }}

  function plot(idx, color, scaleFn) {{
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.75;
    ctx.beginPath();
    let started = false;
    let prevTs = null;
    for (const p of pts) {{
      const v = p[idx];
      if (v === null || v === undefined) {{ started = false; prevTs = null; continue; }}
      if (prevTs !== null && hasGapBetween(prevTs, p[0])) {{
        started = false;
      }}
      const x = xOf(p[0]), y = yOf(scaleFn ? scaleFn(v) : v);
      if (!started) {{ ctx.moveTo(x, y); started = true; }} else ctx.lineTo(x, y);
      prevTs = p[0];
    }}
    ctx.stroke();
  }}

  if (vis.cpu) plot(1, '#2f6f5e');
  if (vis.mem) plot(3, '#3b6ea5');
  if (vis.swap) plot(5, '#8a5a8c');
  if (vis.temp) plot(8, '#c47f17');
  if (vis.psi) plot(12, '#b91c1c');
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
  drawPsiSwapChart(pts, t0, t1, visGaps);
}}

function drawPsiSwapChart(pts, t0, t1, visGaps) {{
  const c = document.getElementById('psiSwapChart');
  if (!c) return;
  const dpr = window.devicePixelRatio || 1;
  const rect = c.getBoundingClientRect();
  const H = 150;
  c.width = Math.max(300, Math.floor(rect.width * dpr));
  c.height = Math.floor(H * dpr);
  const ctx = c.getContext('2d');
  ctx.scale(dpr, dpr);
  const W = rect.width;
  const pad = {{ l: 42, r: 16, t: 10, b: 22 }};
  const cw = W - pad.l - pad.r, ch = H - pad.t - pad.b;
  ctx.clearRect(0, 0, W, H);
  if (!pts.length) return;

  const xOf = ts => pad.l + ((ts - t0) / Math.max(1, t1 - t0)) * cw;
  const yPct = val => pad.t + ch - (Math.max(0, Math.min(100, val)) / 100) * ch;

  ctx.strokeStyle = '#ece9e1';
  ctx.lineWidth = 1;
  ctx.font = '10px system-ui, sans-serif';
  ctx.fillStyle = '#7d8387';
  for (const yv of [0, 50, 100]) {{
    const y = yPct(yv);
    ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(W - pad.r, y); ctx.stroke();
    ctx.fillText(yv + '%', 6, y + 3);
  }}

  for (const g of visGaps) {{
    const st = gapStyle(g.kind);
    const gx1 = Math.max(pad.l, xOf(g.start_ts)), gx2 = Math.min(W - pad.r, xOf(g.end_ts));
    ctx.fillStyle = st.fill;
    ctx.fillRect(gx1, pad.t, Math.max(2, gx2 - gx1), ch);
  }}

  // Swap-in / Swap-out activity bars (auto-scaled to max I/O MB in window)
  let maxIoMb = 1;
  for (const p of pts) maxIoMb = Math.max(maxIoMb, (p[10] || 0) / 1024, (p[11] || 0) / 1024);
  for (const p of pts) {{
    const x = xOf(p[0]);
    const inMb = (p[10] || 0) / 1024, outMb = (p[11] || 0) / 1024;
    if (inMb > 0) {{
      const bh = Math.max(2, (inMb / maxIoMb) * ch * 0.45);
      ctx.fillStyle = 'rgba(47, 111, 94, 0.55)';
      ctx.fillRect(x - 2, pad.t + ch - bh, 2, bh);
    }}
    if (outMb > 0) {{
      const bh = Math.max(2, (outMb / maxIoMb) * ch * 0.45);
      ctx.fillStyle = 'rgba(176, 83, 58, 0.65)';
      ctx.fillRect(x, pad.t + ch - bh, 2, bh);
    }}
  }}

  const hasGapBetween = (a, b) => {{
    if (b - a > gapBreakThreshold(b)) return true;
    for (const g of visGaps) if (g.start_ts < b && g.end_ts > a) return true;
    return false;
  }};
  const plotLine = (idx, color) => {{
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.6;
    ctx.beginPath();
    let started = false, prevTs = null;
    for (const p of pts) {{
      const v = p[idx];
      if (v === null || v === undefined) {{ started = false; prevTs = null; continue; }}
      if (prevTs !== null && hasGapBetween(prevTs, p[0])) started = false;
      const x = xOf(p[0]), y = yPct(v);
      if (!started) {{ ctx.moveTo(x, y); started = true; }} else ctx.lineTo(x, y);
      prevTs = p[0];
    }}
    ctx.stroke();
  }};
  plotLine(5, '#8a5a8c');  // Swap used %
  plotLine(12, '#c47f17'); // PSI some avg10
  plotLine(14, '#b91c1c'); // PSI full avg10

  ctx.fillStyle = '#7d8387';
  for (let i = 0; i <= 5; i++) {{
    const ts = Math.round(t0 + (t1 - t0) * (i / 5));
    ctx.fillText(fmtClock(ts).slice(0,5), Math.min(W - 44, Math.max(pad.l, xOf(ts) - 16)), H - 5);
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
    const sio = (pt[10] || 0) + (pt[11] || 0);
    const swapIoStr = sio > 0
      ? ` (${{((pt[10] || 0) / 1024).toFixed(1)}} MB in / ${{((pt[11] || 0) / 1024).toFixed(1)}} MB out)`
      : (pt[5] > 0 ? ' (idle)' : '');
    const psiStr = (pt[12] !== null && pt[12] !== undefined)
      ? ` &middot; PSI some <b>${{pt[12].toFixed(1)}}%</b> / full <b>${{(pt[14] || 0).toFixed(1)}}%</b>`
      : '';
    const throtStr = (pt[16] || 0) > 0 ? ` &middot; <span class="pill warn">${{pt[16]}} throttle</span>` : '';
    html += `<div class="hint" style="margin-bottom:8px">CPU <b>${{pt[1].toFixed(1)}}%</b> (peak ${{pt[2].toFixed(0)}}%) &middot; RAM <b>${{pt[3].toFixed(1)}}%</b> &middot; Swap used <b>${{pt[5].toFixed(0)}}%</b>${{swapIoStr}} &middot; Load <b>${{pt[7].toFixed(2)}}</b> &middot; Temp <b>${{tempStr}}</b>${{psiStr}}${{throtStr}}</div>`;
  }}

  // Structured Anomaly Investigation Timeline (Before / During / Contributors / After / Confidence)
  const prePts = D.series.filter(p => p[0] >= ts - 600 && p[0] < ts - 60);
  const durPts = D.series.filter(p => Math.abs(p[0] - ts) <= 60);
  const postPts = D.series.filter(p => p[0] > ts + 60 && p[0] <= ts + 600);
  const avgIdx = (arr, i) => arr.length ? arr.reduce((a, b) => a + b[i], 0) / arr.length : null;
  const maxIdx = (arr, i) => arr.length ? Math.max(...arr.map(b => b[i])) : null;
  const preMem = avgIdx(prePts, 3), preCpu = avgIdx(prePts, 1);
  const preTemps = prePts.filter(p => p[8] !== null).map(p => p[8]);
  const preTemp = preTemps.length ? preTemps.reduce((a, b) => a + b, 0) / preTemps.length : null;
  const beforeStr = prePts.length
    ? `RAM ${{preMem.toFixed(0)}}% avg, CPU ${{preCpu.toFixed(0)}}% avg${{preTemp !== null ? `, ${{preTemp.toFixed(0)}}°C` : ''}}`
    : 'No samples in preceding 10m';
  const durMem = maxIdx(durPts, 4), durCpu = maxIdx(durPts, 2);
  const durTemps = durPts.filter(p => p[9] !== null).map(p => p[9]);
  const durTemp = durTemps.length ? Math.max(...durTemps) : null;
  const durThrot = durPts.reduce((a, b) => a + (b[16] || 0), 0);
  const duringStr = durPts.length
    ? `RAM ${{durMem.toFixed(0)}}% peak, CPU ${{durCpu.toFixed(0)}}% peak${{durTemp !== null ? `, ${{durTemp.toFixed(0)}}°C` : ''}}${{durThrot > 0 ? ` (${{durThrot}} throttle events)` : ''}}`
    : (spike ? spike.reason : (anom ? anom.detail : 'Sparse point'));
  const postMem = avgIdx(postPts, 3), postCpu = avgIdx(postPts, 1);
  let afterStr = 'No samples in following 10m';
  if (postPts.length) {{
    const elevated = postMem >= 75 || (preMem !== null && postMem >= preMem + 10);
    afterStr = elevated
      ? `Memory remained elevated at ${{postMem.toFixed(0)}}% avg (CPU ${{postCpu.toFixed(0)}}% avg)`
      : `Recovered to RAM ${{postMem.toFixed(0)}}% avg, CPU ${{postCpu.toFixed(0)}}% avg`;
  }}
  const contribList = [];
  for (const pe of nearbyProcEvents.filter(x => x.kind === 'leak' || x.kind === 'growth' || x.kind === 'start').slice(0, 3)) {{
    contribList.push(`${{pe.identity}} (${{pe.kind}})`);
  }}
  if (!contribList.length && procs.length) {{
    contribList.push(procs.slice(0, 3).map(x => `${{x[0]}} (${{x[2]}} MB)`).join(', '));
  }}
  const contribStr = contribList.length ? contribList.join('; ') : 'No standout process change recorded';
  const expPts = Math.max(1, 1200 / Math.max(10, D.bucket_secs || 10));
  const winCov = Math.min(100, Math.round(((prePts.length + durPts.length + postPts.length) / expPts) * 100));
  const confLvl = (winCov >= 70 && prePts.length && postPts.length) ? 'High'
    : (winCov >= 30 && (prePts.length || postPts.length)) ? 'Medium' : 'Low';
  html += `<div style="background:#f8f7f3;border:1px solid var(--line);border-radius:8px;padding:8px 10px;margin:8px 0;font-size:12px;line-height:1.5">
    <div><b>Before:</b> ${{esc(beforeStr)}}</div>
    <div><b>During:</b> ${{esc(duringStr)}}</div>
    <div><b>Suspected contributors:</b> ${{esc(contribStr)}}</div>
    <div><b>After:</b> ${{esc(afterStr)}}</div>
    <div><b>Confidence:</b> <span class="pill ${{confLvl === 'High' ? 'good' : (confLvl === 'Low' ? 'warn' : '')}}">${{confLvl}}</span> (${{winCov}}% &plusmn;10m coverage)</div>
  </div>`;

  if (anom) {{
    const ratio = anom.baseline > 0 ? (anom.observed / anom.baseline).toFixed(1) + 'x' : 'n/a';
    const unit = (anom.metric === 'rss_mb' || anom.metric === 'leak_mb') ? ' MB' : (anom.metric === 'temp_c' ? '°C' : (anom.metric === 'load1' ? '' : '%'));
    html += `<div style="background:#fdf4f1;border:1px solid #e4b4a7;border-radius:8px;padding:8px 10px;margin:8px 0;font-size:12px">
      <div><b>Why this anomaly fired:</b> ${{esc(anom.subject)}} ${{esc(anom.metric)}} observed <b>${{anom.observed.toFixed(1)}}${{unit}}</b> vs baseline <b>${{anom.baseline.toFixed(1)}}${{unit}}</b> (${{ratio}})</div>
      <div class="hint" style="margin-top:3px">${{esc(anom.detail)}}</div>
    </div>`;
  }}
  if (ev) html += `<pre style="white-space:pre-wrap;font-size:11px;background:#f8f7f3;padding:8px;border-radius:6px">${{esc(ev.detail)}}</pre>`;

  if (nearbyProcEvents.length) {{
    html += `<div style="margin:8px 0 4px;font-size:12px;font-weight:500;color:var(--muted)">Process activity (&plusmn;5m)</div><ul style="margin:0;padding-left:18px;font-size:12px">`;
    for (const pe of nearbyProcEvents.slice(0, 5)) {{
      html += `<li>${{fmtClock(pe.ts)}} &middot; <b>${{esc(pe.identity)}}</b> (${{esc(pe.kind)}}): ${{esc(pe.detail)}}</li>`;
    }}
    html += `</ul>`;
  }}

  if (procs.length) {{
    html += `<div style="margin:8px 0 4px;font-size:12px;font-weight:500;color:var(--muted)">Active processes (PSS where available &middot; click app for memory history)</div>
      <table><tr><th>App</th><th class="num">CPU %</th><th class="num">RAM</th></tr>`;
    for (const [name, cpu, mb] of procs) {{
      html += `<tr style="cursor:pointer" onclick="selectProcessHistory(${{JSON.stringify(name)}})"><td><b>${{esc(name)}}</b></td><td class="num">${{cpu.toFixed(1)}}%</td><td class="num">${{mb}} MB</td></tr>`;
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
  const catEl = document.getElementById('eventCategory');
  const cat = catEl ? catEl.value : 'all';
  const items = [];
  if (cat === 'all' || cat === 'spike') {{
    for (const sp of D.spikes) items.push({{ ts: sp.ts, kind: 'spike', label: sp.reason, sub: sp.detail, sp }});
  }}
  if (cat === 'all' || cat === 'anomaly') {{
    for (const an of D.anomalies) items.push({{ ts: an.ts, kind: an.metric === 'leak_mb' ? 'leak' : 'anomaly', label: `${{an.subject}} ${{an.metric === 'leak_mb' ? 'leak' : 'anomaly'}}`, sub: an.detail, an }});
  }}
  if (cat === 'all' || cat === 'system') {{
    for (const ev of D.events) items.push({{ ts: ev.ts, kind: ev.kind, label: ev.kind, sub: ev.detail.split('\n')[0] || '', ev }});
  }}
  items.sort((a, b) => b.ts - a.ts);
  document.getElementById('eventCount').textContent = items.length;
  const el = document.getElementById('eventList');
  if (!items.length) {{
    el.innerHTML = '<div class="hint" style="padding:10px 0">No matching spikes, anomalies, or system events in this range.</div>';
    window._evItems = [];
    if (cat === 'all') {{
      document.getElementById('inspectorBody').innerHTML =
        '<span class="hint">Click any spike marker or point on the chart to inspect processes and context at that moment.</span>';
    }}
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
  el.innerHTML = `<table><tr><th>Time</th><th>Kind</th><th>PID</th><th>Process</th><th class="num">RAM</th><th class="num">CPU</th><th>Detail</th></tr>` +
    rows.map(r => `<tr style="cursor:pointer" onclick="inspectMoment(${{r.ts}})">
      <td class="mono">${{fmtTime(r.ts)}}</td>
      <td><span class="pill ${{r.kind === 'leak' ? 'warn' : ''}}">${{esc(r.kind)}}</span></td>
      <td class="mono hint">${{r.pid ? r.pid : 'group'}}</td>
      <td><b>${{esc(r.identity)}}</b></td>
      <td class="num">${{r.rss_mb}} MB</td>
      <td class="num">${{r.cpu.toFixed(0)}}%</td>
      <td class="hint">${{esc(r.detail)}}</td>
    </tr>`).join('') + `</table>`;
}}

function renderOffenders() {{
  const map = new Map();
  const normKey = raw => raw.endsWith(' (group)') ? raw.slice(0, -8) : raw;
  const touch = (key, name) => {{
    const k = normKey(key);
    const n = normKey(name);
    if (!map.has(k)) {{
      const seriesPts = (D.app_series && D.app_series[k]) ? D.app_series[k] : [];
      const seriesPeak = seriesPts.length ? Math.max(...seriesPts.map(p => p[1])) : 0;
      map.set(k, {{ key: k, name: n, leaks: 0, growths: 0, anomalies: 0, spikes: 0, peakMb: seriesPeak }});
    }}
    return map.get(k);
  }};
  for (const p of D.proc_events) {{
    if (p.kind !== 'leak' && p.kind !== 'growth') continue;
    const e = touch(p.identity, p.name);
    if (p.kind === 'leak') e.leaks++;
    if (p.kind === 'growth') e.growths++;
    e.peakMb = Math.max(e.peakMb, p.rss_mb || 0);
  }}
  for (const a of D.anomalies) {{
    if (a.scope !== 'app' && a.scope !== 'process') continue;
    const e = touch(a.subject, a.subject);
    e.anomalies++;
    if (a.metric === 'rss_mb' || a.metric === 'leak_mb') e.peakMb = Math.max(e.peakMb, Math.round(a.observed));
  }}
  for (const sp of D.spikes) {{
    for (const [nm, _c, mb] of (sp.procs || []).slice(0, 2)) {{
      const e = touch(nm, nm);
      e.spikes++;
      e.peakMb = Math.max(e.peakMb, mb || 0);
    }}
  }}
  const list = Array.from(map.values())
    .sort((a, b) => (b.leaks * 10 + b.anomalies * 4 + b.growths * 2 + b.spikes) - (a.leaks * 10 + a.anomalies * 4 + a.growths * 2 + a.spikes) || b.peakMb - a.peakMb)
    .slice(0, 8);
  const el = document.getElementById('offendersWrap');
  if (!list.length) {{
    el.innerHTML = '<div class="hint">No recurring problematic processes detected in this range.</div>';
    return;
  }}
  el.innerHTML = `<table><tr><th>Process Fingerprint</th><th class="num">Leaks</th><th class="num">Growth Jumps</th><th class="num">Anomalies</th><th class="num">Top-2 in Spikes</th><th class="num">Peak RAM</th></tr>` +
    list.map(o => `<tr style="cursor:pointer" onclick="document.getElementById('procFilter').value=${{JSON.stringify(o.key)}};renderProcEvents();selectProcessHistory(${{JSON.stringify(o.name)}})">
      <td><b>${{esc(o.key)}}</b></td>
      <td class="num">${{o.leaks ? `<span class="pill warn">${{o.leaks}}</span>` : '0'}}</td>
      <td class="num">${{o.growths}}</td>
      <td class="num">${{o.anomalies}}</td>
      <td class="num">${{o.spikes}}</td>
      <td class="num">${{o.peakMb ? o.peakMb + ' MB' : '—'}}</td>
    </tr>`).join('') + `</table>`;
}}

function populateProcessHistorySelect() {{
  const sel = document.getElementById('procHistorySelect');
  if (!sel) return;
  const names = Object.keys(D.app_series || {{}});
  for (const p of D.proc_events) if (!names.includes(p.name)) names.push(p.name);
  if (!names.length) {{
    sel.innerHTML = '<option value="">No tracked apps</option>';
    document.getElementById('procChart').style.display = 'none';
    document.getElementById('procHistoryDetail').innerHTML = '';
    return;
  }}
  sel.innerHTML = names.map(n => `<option value="${{esc(n)}}">${{esc(n)}}</option>`).join('');
  if (!selectedProcName || !names.includes(selectedProcName)) selectedProcName = names[0];
  sel.value = selectedProcName;
  selectProcessHistory(selectedProcName);
}}

function selectProcessHistory(name) {{
  if (!name) return;
  selectedProcName = name;
  const sel = document.getElementById('procHistorySelect');
  if (sel) {{
    if (!Array.from(sel.options).some(o => o.value === name)) {{
      const opt = document.createElement('option');
      opt.value = name; opt.textContent = name;
      sel.appendChild(opt);
    }}
    sel.value = name;
  }}
  const embedded = (D.app_series && D.app_series[name]) ? D.app_series[name] : null;
  if (embedded && embedded.length) {{
    renderProcessHistory(name, embedded);
  }} else if (IS_LIVE) {{
    fetch('/api/proc?name=' + encodeURIComponent(name) + '&range=' + encodeURIComponent(D.range_spec || '24h'))
      .then(r => r.ok ? r.json() : null)
      .then(res => {{
        if (!res || selectedProcName !== name) return;
        renderProcessHistory(name, res.points || []);
      }})
      .catch(() => renderProcessHistory(name, []));
  }} else {{
    renderProcessHistory(name, []);
  }}
}}

function renderProcessHistory(name, groupPts) {{
  const canvas = document.getElementById('procChart');
  const meta = document.getElementById('procHistoryMeta');
  const det = document.getElementById('procHistoryDetail');
  const lower = name.toLowerCase();
  const evs = D.proc_events.filter(p => p.name.toLowerCase() === lower || p.identity.toLowerCase().startsWith(lower));

  const latestMb = groupPts.length ? groupPts[groupPts.length - 1][1] : null;
  const peakMb = groupPts.length ? Math.max(...groupPts.map(p => p[1])) : null;
  const avgMb = groupPts.length ? Math.round(groupPts.reduce((a, b) => a + b[1], 0) / groupPts.length) : null;
  const leakEvs = evs.filter(e => e.kind === 'leak');
  const growthEvs = evs.filter(e => e.kind === 'growth');
  const leakStatus = leakEvs.some(e => e.detail.includes('Confirmed sustained'))
    ? '<span class="pill warn">Confirmed sustained growth</span>'
    : leakEvs.length
      ? '<span class="pill warn">Suspected leak</span>'
      : growthEvs.length
        ? '<span class="pill">Ordinary growth</span>'
        : '<span class="pill good">Stable</span>';

  meta.innerHTML = `<b>${{esc(name)}} (App-Group Total PSS)</b>: Latest <b>${{latestMb !== null ? latestMb + ' MB' : 'n/a'}}</b> &middot; Peak <b>${{peakMb !== null ? peakMb + ' MB' : 'n/a'}}</b> &middot; Avg <b>${{avgMb !== null ? avgMb + ' MB' : 'n/a'}}</b> &middot; Status: ${{leakStatus}} <span class="hint">(App-group total is plotted separately from individual PID rows below)</span>`;

  if (groupPts.length >= 2) {{
    canvas.style.display = 'block';
    const dpr = window.devicePixelRatio || 1;
    const rect = canvas.getBoundingClientRect();
    const H = 170;
    canvas.width = Math.max(300, Math.floor(rect.width * dpr));
    canvas.height = Math.floor(H * dpr);
    const ctx = canvas.getContext('2d');
    ctx.scale(dpr, dpr);
    const W = rect.width;
    const pad = {{ l: 54, r: 16, t: 12, b: 24 }};
    const cw = W - pad.l - pad.r, ch = H - pad.t - pad.b;
    ctx.clearRect(0, 0, W, H);
    const t0 = Number.isFinite(viewStart) ? Math.min(viewStart, groupPts[0][0]) : groupPts[0][0];
    const t1 = Math.max(t0 + 1, Number.isFinite(viewEnd) ? Math.max(viewEnd, groupPts[groupPts.length - 1][0]) : groupPts[groupPts.length - 1][0]);
    const yMax = Math.max(256, Math.ceil((peakMb || 256) / 256) * 256);
    const xOf = ts => pad.l + ((ts - t0) / (t1 - t0)) * cw;
    const yOf = mb => pad.t + ch - (Math.max(0, mb) / yMax) * ch;

    ctx.strokeStyle = '#ece9e1';
    ctx.fillStyle = '#7d8387';
    ctx.font = '10px system-ui, sans-serif';
    for (const frac of [0, 0.5, 1]) {{
      const val = Math.round(yMax * frac);
      const y = yOf(val);
      ctx.beginPath(); ctx.moveTo(pad.l, y); ctx.lineTo(W - pad.r, y); ctx.stroke();
      ctx.fillText(val >= 1024 ? (val / 1024).toFixed(1) + ' GB' : val + ' MB', 4, y + 3);
    }}

    // Shade recorded gaps on the process history chart too
    for (const g of D.gaps) {{
      if (g.end_ts < t0 || g.start_ts > t1) continue;
      const st = gapStyle(g.kind);
      const gx1 = Math.max(pad.l, xOf(g.start_ts)), gx2 = Math.min(W - pad.r, xOf(g.end_ts));
      ctx.fillStyle = st.fill;
      ctx.fillRect(gx1, pad.t, Math.max(2, gx2 - gx1), ch);
    }}

    // Compute natural bucket spacing from the points themselves so normal intervals connect cleanly
    const diffs = [];
    for (let i = 1; i < groupPts.length; i++) diffs.push(groupPts[i][0] - groupPts[i - 1][0]);
    diffs.sort((a, b) => a - b);
    const medStep = diffs.length ? diffs[Math.floor(diffs.length / 2)] : 360;
    const breakAfter = Math.max(medStep * 3, 1800);
    const spansGap = (a, b) => (b - a > breakAfter) || D.gaps.some(g => g.start_ts < b && g.end_ts > a);

    ctx.strokeStyle = '#3b6ea5';
    ctx.lineWidth = 2;
    ctx.beginPath();
    let started = false, prevTs = null;
    for (const p of groupPts) {{
      if (prevTs !== null && spansGap(prevTs, p[0])) started = false;
      const x = xOf(p[0]), y = yOf(p[1]);
      if (!started) {{ ctx.moveTo(x, y); started = true; }} else ctx.lineTo(x, y);
      prevTs = p[0];
    }}
    ctx.stroke();

    // Draw subtle point dots so even sparse/isolated samples remain clearly visible
    ctx.fillStyle = '#3b6ea5';
    for (const p of groupPts) {{
      ctx.beginPath();
      ctx.arc(xOf(p[0]), yOf(p[1]), 2.2, 0, Math.PI * 2);
      ctx.fill();
    }}

    for (const e of evs) {{
      if (e.ts < t0 || e.ts > t1) continue;
      const x = xOf(e.ts);
      ctx.strokeStyle = e.kind === 'leak' ? '#b91c1c' : (e.kind === 'growth' ? '#c47f17' : '#2f6f5e');
      ctx.setLineDash([3, 3]);
      ctx.beginPath(); ctx.moveTo(x, pad.t); ctx.lineTo(x, pad.t + ch); ctx.stroke();
      ctx.setLineDash([]);
    }}

    ctx.fillStyle = '#7d8387';
    for (let i = 0; i <= 4; i++) {{
      const ts = Math.round(t0 + (t1 - t0) * (i / 4));
      ctx.fillText(fmtClock(ts).slice(0,5), Math.min(W - 44, Math.max(pad.l, xOf(ts) - 16)), H - 6);
    }}
  }} else {{
    canvas.style.display = 'none';
  }}

  // Individual PID breakdown (kept strictly separate from App-Group Total; excludes pid=0 group rows)
  const pidEvs = evs.filter(e => e.pid > 0);
  if (!pidEvs.length) {{
    det.innerHTML = '<div class="hint">No individual process PID lifecycle events recorded for this app in range.</div>';
    return;
  }}
  const byPid = new Map();
  for (const e of pidEvs) {{
    const k = `${{e.pid}}:${{e.identity}}`;
    if (!byPid.has(k)) byPid.set(k, {{ pid: e.pid, identity: e.identity, peakMb: 0, latestMb: e.rss_mb, kinds: [], stopTs: null, lastDetail: e.detail }});
    const r = byPid.get(k);
    r.peakMb = Math.max(r.peakMb, e.rss_mb || 0);
    if (!r.kinds.includes(e.kind)) r.kinds.push(e.kind);
    if (e.kind === 'stop') r.stopTs = e.ts;
  }}
  const postExitNote = stopTs => {{
    if (!stopTs || groupPts.length < 2) return 'running / unknown';
    const pre = groupPts.filter(p => p[0] >= stopTs - 600 && p[0] <= stopTs);
    const post = groupPts.filter(p => p[0] > stopTs && p[0] <= stopTs + 600);
    if (!pre.length || !post.length) return 'exited (no post-exit samples)';
    const preAvg = Math.round(pre.reduce((a, b) => a + b[1], 0) / pre.length);
    const postAvg = Math.round(post.reduce((a, b) => a + b[1], 0) / post.length);
    return postAvg < preAvg - 64 ? `released (${{preAvg}} -> ${{postAvg}} MB group)` : `group stayed ~${{postAvg}} MB`;
  }};
  const pidRows = Array.from(byPid.values()).slice(0, 10);
  det.innerHTML = `<div class="hint" style="margin-bottom:4px">Individual tracked PIDs (separate from app-group total above):</div>
    <table><tr><th>PID</th><th>Role / Identity</th><th class="num">Peak PSS</th><th>Events</th><th>Post-exit check</th></tr>` +
    pidRows.map(r => `<tr>
      <td class="mono">${{r.pid || 'group'}}</td>
      <td><b>${{esc(r.identity)}}</b></td>
      <td class="num">${{r.peakMb}} MB</td>
      <td>${{r.kinds.map(k => `<span class="pill ${{k === 'leak' ? 'warn' : ''}}">${{esc(k)}}</span>`).join(' ')}}</td>
      <td class="hint">${{esc(postExitNote(r.stopTs))}}</td>
    </tr>`).join('') + `</table>`;
}}

function renderBootsAndGaps() {{
  const bw = document.getElementById('bootsWrap');
  if (!D.boots.length) {{
    bw.innerHTML = '<div class="hint">No boot lifecycle rows recorded yet.</div>';
  }} else {{
    bw.innerHTML = `<table><tr><th>Boot ID</th><th>Booted</th><th>Ended / Last seen</th><th>State</th><th class="num">Boot span / Awake</th><th class="num">Restarts / Fails</th><th class="num">Suspends</th></tr>` +
      D.boots.map(b => {{
        const end = b.ended_ts || b.last_seen_ts;
        const span = Math.max(0, end - b.kernel_boot_ts);
        const awake = Math.max(0, span - (b.suspend_secs || 0));
        const monitored = Math.max(0, end - b.first_seen_ts);
        const preBootOffset = b.first_seen_ts - b.kernel_boot_ts;
        const clockSkew = b.kernel_boot_ts > b.first_seen_ts + 60 || end < b.kernel_boot_ts;
        const cls = (b.end_reason === 'system_crash') ? 'warn' : 'good';
        const bootSub = preBootOffset > 300
          ? `<div class="hint">monitored since ${{fmtTime(b.first_seen_ts)}}</div>`
          : '';
        let spanSubParts = [];
        if (b.suspend_secs > 0) spanSubParts.push(`${{fmtDur(awake)}} awake`);
        if (preBootOffset > 300) spanSubParts.push(`${{fmtDur(monitored)}} monitored`);
        const spanSub = spanSubParts.length ? `<div class="hint">${{spanSubParts.join(' · ')}}</div>` : '';
        const skewBadge = clockSkew ? ' <span class="pill warn">clock skew</span>' : '';
        return `<tr>
          <td class="mono">${{esc(b.boot_id.slice(0,8))}}</td>
          <td>${{fmtTime(b.kernel_boot_ts)}}${{bootSub}}</td>
          <td>${{fmtTime(end)}}</td>
          <td><span class="pill ${{cls}}">${{esc(b.end_reason)}}</span>${{skewBadge}}</td>
          <td class="num">${{fmtDur(span)}}${{spanSub}}</td>
          <td class="num">${{b.restarts}} / ${{b.failures}}</td>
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
  }} else {{
    gw.innerHTML = '';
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
  const t0 = Number.isFinite(viewStart) ? Math.min(viewStart, pts[0][0]) : pts[0][0];
  const t1 = Math.max(t0 + 1, Number.isFinite(viewEnd) ? Math.max(viewEnd, pts[pts.length - 1][0]) : pts[pts.length - 1][0]);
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
  const t0 = Number.isFinite(viewStart) ? Math.min(viewStart, pts[0][0]) : pts[0][0];
  const t1 = Math.max(t0 + 1, Number.isFinite(viewEnd) ? Math.max(viewEnd, pts[pts.length - 1][0]) : pts[pts.length - 1][0]);
  const ts = tsAtClientX(e.clientX);
  const visGaps = chartGapsFor(pts, t0, t1);
  const hitGap = visGaps.find(g => ts >= g.start_ts && ts <= g.end_ts);
  if (hitGap) {{
    const st = gapStyle(hitGap.kind);
    tip.style.display = 'block';
    tip.style.left = Math.min(rect.width - 240, Math.max(10, e.clientX - rect.left + 12)) + 'px';
    tip.style.top = '18px';
    tip.innerHTML = `<div><b>${{st.full}} (${{fmtDur(hitGap.duration_secs)}})</b></div><div>${{fmtTime(hitGap.start_ts)}} &rarr; ${{fmtTime(hitGap.end_ts)}}</div><div>${{esc(hitGap.detail || 'No measurements recorded')}}</div>`;
    return;
  }}
  const p = nearestPoint(pts, ts);
  if (!p) return;
  tip.style.display = 'block';
  tip.style.left = Math.min(rect.width - 210, Math.max(10, e.clientX - rect.left + 12)) + 'px';
  tip.style.top = '18px';
  const temp = p[8] !== null ? `${{p[8].toFixed(0)}}°C` : 'n/a';
  const sio = (p[10] || 0) + (p[11] || 0);
  const swapTxt = sio > 0
    ? `${{p[5].toFixed(0)}}% (${{((p[10] || 0) / 1024).toFixed(1)}} MB in / ${{((p[11] || 0) / 1024).toFixed(1)}} MB out)`
    : (p[5] > 0 ? `${{p[5].toFixed(0)}}% (idle)` : '0%');
  const psiTxt = (p[12] !== null && p[12] !== undefined)
    ? ` &middot; PSI ${{p[12].toFixed(1)}}%/${{(p[14] || 0).toFixed(1)}}%`
    : '';
  const throtTxt = (p[16] || 0) > 0 ? ` &middot; ${{p[16]}} thr` : '';
  tip.innerHTML = `<div><b>${{fmtTime(p[0])}}</b></div><div>CPU ${{p[1].toFixed(1)}}% (pk ${{p[2].toFixed(0)}}%) &middot; RAM ${{p[3].toFixed(1)}}%${{psiTxt}}</div><div>Swap used ${{swapTxt}} &middot; Temp ${{temp}}${{throtTxt}} &middot; Load ${{p[7].toFixed(2)}}</div>`;
}});
canvas.addEventListener('mouseleave', () => {{ tip.style.display = 'none'; }});
window.addEventListener('resize', drawChart);

if (IS_LIVE) {{
  const lc = document.getElementById('liveControls');
  if (lc) lc.style.display = 'inline-flex';
  const sel = document.getElementById('rangeSelect');
  if (sel && D.range_spec) {{
    for (const opt of sel.options) {{
      if (opt.value === D.range_spec) {{
        sel.value = D.range_spec;
        break;
      }}
    }}
  }}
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
      renderOffenders();
      populateProcessHistorySelect();
      renderBootsAndGaps();
      drawChart();
    }})
    .catch(() => {{}});
}}

renderHeaderAndKpis();
renderEventList();
renderProcEvents();
renderOffenders();
populateProcessHistorySelect();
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
        assert!(html.contains("${b.restarts} / ${b.failures}"));
        assert!(!html.contains("b.daemon_restarts"));
        assert!(html.contains("SYSTEM SUSPENDED"));
        assert!(html.contains("hasGapBetween"));
        assert!(html.contains("Boot span / Awake"));
        assert!(html.contains("Recurring Offenders"));
        assert!(html.contains("Suspected contributors:"));
        assert!(html.contains("Mem PSI %"));
        assert!(html.contains("Time-window coverage breakdown"));
        assert!(html.contains("Swap Used (latest)"));
        assert!(html.contains("Memory PSI (some avg10)"));
        assert!(html.contains("Process Memory History"));
        assert!(html.contains("Why this anomaly fired:"));
        assert!(html.contains("Unknown missing"));
        assert!(html.contains("System events (crashes)"));
    }

    #[test]
    fn build_dashboard_stitches_pruned_daily_summary_with_recent_samples() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let cfg = test_cfg();

        let now = chrono::Utc::now().timestamp();
        let old_day = (Local::now() - chrono::Duration::days(45))
            .format("%Y-%m-%d")
            .to_string();
        conn.execute(
            "INSERT INTO daily_summary(day,samples,sample_secs,cpu_avg,cpu_peak,mem_avg,mem_peak,swap_peak,load_peak,temp_avg,temp_peak,rx_bytes,tx_bytes,crashes,spikes,anomalies,suspends,updated_ts)
             VALUES (?1, 800, 10, 17.5, 65.0, 48.0, 62.0, 0.0, 1.8, 52.0, 64.0, 100, 50, 0, 0, 0, 0, 1000)",
            params![old_day],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
             VALUES (?1, 41.0, 71.0, 2.0, 2.1, 67.0, 1000, 500)",
            params![now],
        )
        .unwrap();

        let (_, _, json) = build_payload_json(&conn, &cfg, "all").unwrap().unwrap();
        assert!(json.contains("17.50"), "pruned daily_summary missing from all range: {json}");
        assert!(json.contains("41.00"), "recent raw sample missing from all range: {json}");
    }
}
