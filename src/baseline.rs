//! "Today vs your usual": compares a day against the average of the previous 7 days.
use crate::{db, group, style};
use chrono::{Duration, NaiveDate};
use rusqlite::{params, Connection};
use std::collections::HashMap;
use std::fmt::Write as _;

type DayStatsRow = (f64, f64, f64, Option<f64>, Option<f64>, f64);

fn prev_7_day_window(day: &str) -> Option<(String, i64, i64)> {
    let target = NaiveDate::parse_from_str(day, "%Y-%m-%d").ok()?;
    let start_day = (target - Duration::days(7)).format("%Y-%m-%d").to_string();
    let (start_ts, _) = db::local_day_bounds(&start_day)?;
    let (end_ts, _) = db::local_day_bounds(day)?;
    Some((start_day, start_ts, end_ts))
}

pub struct Baseline {
    pub days: usize,
    pub cpu_avg: f64,
    pub mem_avg: f64,
    pub mem_peak: f64,
    pub temp_avg: Option<f64>,
    pub temp_peak: Option<f64>,
    pub load_peak: f64,
}

pub struct Today {
    pub cpu_avg: f64,
    pub mem_avg: f64,
    pub mem_peak: f64,
    pub temp_avg: Option<f64>,
    pub temp_peak: Option<f64>,
    pub load_peak: f64,
    pub data_mb: f64,
    /// (grouped process name, avg CPU% over the day; 100 = one core)
    pub proc_avg: Vec<(String, f64)>,
}

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() {
        0.0
    } else {
        v.iter().sum::<f64>() / v.len() as f64
    }
}

fn mean_opt(v: &[Option<f64>]) -> Option<f64> {
    let x: Vec<f64> = v.iter().flatten().copied().collect();
    if x.is_empty() {
        None
    } else {
        Some(mean(&x))
    }
}

/// Averages of the daily stats of the previous 7 days. Only days with at least
/// `min_samples` samples count, so a 10-minute test run doesn't skew the baseline.
pub fn load(conn: &Connection, day: &str, min_samples: i64) -> rusqlite::Result<Option<Baseline>> {
    let Some((_, start_ts, end_ts)) = prev_7_day_window(day) else {
        return Ok(None);
    };
    let mut st = conn.prepare(
        "SELECT AVG(cpu),AVG(mem_pct),MAX(mem_pct),AVG(temp),MAX(temp),MAX(load1) FROM (
           SELECT date(ts,'unixepoch','localtime') AS d, cpu, mem_pct, temp, load1
           FROM samples
           WHERE ts >= ?1 AND ts < ?2
         )
         GROUP BY d HAVING COUNT(*) >= ?3",
    )?;
    let rows: Vec<DayStatsRow> = st
        .query_map(params![start_ts, end_ts, min_samples], |r| {
            Ok((
                r.get::<_, f64>(0)?,
                r.get::<_, f64>(1)?,
                r.get::<_, f64>(2)?,
                r.get::<_, Option<f64>>(3)?,
                r.get::<_, Option<f64>>(4)?,
                r.get::<_, f64>(5)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    if rows.is_empty() {
        return Ok(None);
    }
    let col = |f: fn(&DayStatsRow) -> f64| -> f64 {
        mean(&rows.iter().map(f).collect::<Vec<_>>())
    };
    Ok(Some(Baseline {
        days: rows.len(),
        cpu_avg: col(|r| r.0),
        mem_avg: col(|r| r.1),
        mem_peak: col(|r| r.2),
        temp_avg: mean_opt(&rows.iter().map(|r| r.3).collect::<Vec<_>>()),
        temp_peak: mean_opt(&rows.iter().map(|r| r.4).collect::<Vec<_>>()),
        load_peak: col(|r| r.5),
    }))
}

/// Average daily network usage (MB, down+up, all non-loopback interfaces) over the previous 7 days.
/// Prefers indexed `net_daily` rows and falls back to `samples` deltas for legacy data.
pub fn data_mb(conn: &Connection, day: &str) -> rusqlite::Result<Option<f64>> {
    let Some((start_day, start_ts, end_ts)) = prev_7_day_window(day) else {
        return Ok(None);
    };
    let mut daily_st = conn.prepare(
        "SELECT rx + tx FROM net_daily WHERE day >= ?1 AND day < ?2 AND (rx + tx) > 0",
    )?;
    let daily_mb: Vec<f64> = daily_st
        .query_map(params![start_day, day], |r| r.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
        .map(|b| b as f64 / 1_048_576.0)
        .collect();
    if !daily_mb.is_empty() {
        return Ok(Some(mean(&daily_mb)));
    }

    let mut st = conn.prepare(
        "SELECT SUM(MAX(0, rx - prx) + MAX(0, tx - ptx)) FROM (
           SELECT date(ts,'unixepoch','localtime') AS d, net_rx AS rx, net_tx AS tx,
                  LAG(net_rx) OVER (ORDER BY ts) AS prx, LAG(net_tx) OVER (ORDER BY ts) AS ptx
           FROM samples
           WHERE ts >= ?1 AND ts < ?2
         ) WHERE prx IS NOT NULL GROUP BY d",
    )?;
    let totals = st
        .query_map(params![start_ts, end_ts], |r| r.get::<_, Option<i64>>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let mb: Vec<f64> = totals
        .into_iter()
        .flatten()
        .filter(|b| *b > 0)
        .map(|b| b as f64 / 1_048_576.0)
        .collect();
    Ok(if mb.is_empty() { None } else { Some(mean(&mb)) })
}

/// Average CPU% per grouped process name over the previous 7 days (absent = 0 for that sample).
pub fn proc_avg(conn: &Connection, day: &str) -> rusqlite::Result<HashMap<String, f64>> {
    let mut out: HashMap<String, f64> = HashMap::new();
    let Some((_, start_ts, end_ts)) = prev_7_day_window(day) else {
        return Ok(out);
    };
    let n: i64 = conn.query_row(
        "SELECT COUNT(*) FROM samples WHERE ts >= ?1 AND ts < ?2",
        params![start_ts, end_ts],
        |r| r.get(0),
    )?;
    if n == 0 {
        return Ok(out);
    }
    let mut st = conn.prepare(
        "SELECT name, SUM(cpu) FROM top_procs
         WHERE ts >= ?1 AND ts < ?2
         GROUP BY name",
    )?;
    let rows = st.query_map(params![start_ts, end_ts], |r| {
        Ok((r.get::<_, String>(0)?, r.get::<_, f64>(1)?))
    })?;
    for row in rows {
        let (name, sum) = row?;
        *out.entry(group::canonical(&name)).or_insert(0.0) += sum / (n as f64);
    }
    Ok(out)
}

/// HTML fragment (no heading): metric table + "heavier than usual" process list.
pub fn render(
    t: &Today,
    b: &Baseline,
    data_base: Option<f64>,
    procs: &HashMap<String, f64>,
) -> String {
    let mut o = String::new();
    style::table_open(&mut o);
    style::delta_head(&mut o);
    style::delta_row(&mut o, "CPU avg", t.cpu_avg, b.cpu_avg, "%", 5.0);
    style::delta_row(&mut o, "RAM avg", t.mem_avg, b.mem_avg, "%", 5.0);
    style::delta_row(&mut o, "RAM peak", t.mem_peak, b.mem_peak, "%", 5.0);
    if let (Some(a), Some(c)) = (t.temp_avg, b.temp_avg) {
        style::delta_row(&mut o, "Temp avg", a, c, "°C", 3.0);
    }
    if let (Some(a), Some(c)) = (t.temp_peak, b.temp_peak) {
        style::delta_row(&mut o, "Temp peak", a, c, "°C", 3.0);
    }
    style::delta_row(&mut o, "Load peak", t.load_peak, b.load_peak, "", 1.0);
    if let Some(d) = data_base {
        style::delta_row(&mut o, "Data used", t.data_mb, d, " MB", 500.0);
    }
    style::table_close(&mut o);

    // processes noticeably heavier than their usual
    let mut heavy: Vec<(&str, f64, f64)> = t
        .proc_avg
        .iter()
        .filter_map(|(name, today)| {
            let usual = procs.get(name).copied().unwrap_or(0.0);
            if *today >= 10.0 && *today - usual >= 10.0 && *today >= usual * 2.0 {
                Some((name.as_str(), *today, usual))
            } else {
                None
            }
        })
        .collect();
    heavy.sort_by(|a, b| {
        (b.1 - b.2)
            .partial_cmp(&(a.1 - a.2))
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    if heavy.is_empty() {
        style::note(&mut o, "No process is unusually heavy compared with normal.", style::GOOD);
    } else {
        let _ = write!(
            o,
            "<p style=\"font-size:13px;font-weight:500;color:{};margin:12px 0 6px\">Heavier than usual</p>\
             <ul style=\"margin:0;padding-left:18px;font-size:13px;color:{}\">",
            style::MUTED,
            style::INK
        );
        for (name, today, usual) in heavy.iter().take(5) {
            if *usual < 0.5 {
                let _ = write!(
                    o,
                    "<li style=\"padding:2px 0\">{} &mdash; {today:.0}% avg, new in your usual top</li>",
                    style::esc(name)
                );
            } else {
                let _ = write!(
                    o,
                    "<li style=\"padding:2px 0\">{} &mdash; {today:.0}% avg vs usual {usual:.0}%</li>",
                    style::esc(name)
                );
            }
        }
        o.push_str("</ul>");
    }
    o
}

#[derive(Clone, Debug)]
pub struct RobustStat {
    pub median: f64,
    pub mad: f64,
    pub samples: usize,
}

#[derive(Clone, Debug)]
pub struct AppBaseline {
    pub rss_mb: RobustStat,
    #[allow(dead_code)]
    pub cpu_pct: RobustStat,
}

#[derive(Clone, Debug, Default)]
pub struct SystemBaselines {
    pub mem_pct: Option<RobustStat>,
    pub swap_pct: Option<RobustStat>,
    pub load1: Option<RobustStat>,
    pub temp_c: Option<RobustStat>,
}

#[derive(Clone, Debug, Default)]
pub struct BaselineCache {
    pub apps: HashMap<String, AppBaseline>,
    pub system: SystemBaselines,
}

pub fn median(vals: &[f64]) -> Option<f64> {
    let mut v: Vec<f64> = vals.iter().copied().filter(|x| x.is_finite()).collect();
    if v.is_empty() {
        return None;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let mid = v.len() / 2;
    if v.len() % 2 == 1 {
        Some(v[mid])
    } else {
        Some((v[mid - 1] + v[mid]) / 2.0)
    }
}

pub fn median_abs_deviation(vals: &[f64], med: f64) -> f64 {
    let devs: Vec<f64> = vals
        .iter()
        .copied()
        .filter(|x| x.is_finite())
        .map(|x| (x - med).abs())
        .collect();
    median(&devs).unwrap_or(0.0)
}

pub fn robust_stat(vals: &[f64]) -> Option<RobustStat> {
    let clean: Vec<f64> = vals.iter().copied().filter(|x| x.is_finite()).collect();
    let med = median(&clean)?;
    let mad = median_abs_deviation(&clean, med);
    Some(RobustStat {
        median: med,
        mad,
        samples: clean.len(),
    })
}

/// Robust modified Z-score using 1.4826 * MAD scaling (falls back cleanly when MAD == 0).
pub fn modified_z_score(val: f64, stat: &RobustStat) -> f64 {
    let diff = val - stat.median;
    if stat.mad > 1e-6 {
        0.6745 * diff / stat.mad
    } else if stat.median > 1e-6 {
        diff / stat.median * 10.0
    } else if diff > 0.0 {
        10.0
    } else {
        0.0
    }
}

/// Computes an anomaly threshold combining MAD-scaled deviation, relative ratio, and absolute floor.
pub fn robust_threshold(
    stat: &RobustStat,
    k: f64,
    min_ratio: f64,
    min_abs_delta: f64,
    min_floor: f64,
) -> f64 {
    let mad_bound = stat.median + k * 1.4826 * stat.mad;
    let ratio_bound = stat.median * min_ratio;
    let abs_bound = stat.median + min_abs_delta;
    mad_bound.max(ratio_bound).max(abs_bound).max(min_floor)
}

/// Load rolling per-app and system baselines strictly prior to the current hour.
/// Filters out sparse hours (`samples < min_samples_per_hour`) so brief wake/boot fragments
/// do not distort baselines during low-coverage periods.
pub fn load_baselines(
    conn: &Connection,
    now_ts: i64,
    lookback_days: i64,
    min_app_hours: usize,
    min_sys_hours: usize,
    min_samples_per_hour: i64,
) -> rusqlite::Result<BaselineCache> {
    let cur_hour = now_ts - now_ts.rem_euclid(3600);
    let since_ts = cur_hour - lookback_days * 86_400;
    let min_app_samp = min_samples_per_hour.clamp(1, 30);
    let min_sys_samp = min_samples_per_hour.max(1);

    // 1) App baselines from app_hourly: (name -> map<hour_ts, (rss_mb, cpu_pct)>)
    let mut app_hours: HashMap<String, HashMap<i64, (f64, f64)>> = HashMap::new();
    {
        let mut st = conn.prepare(
            "SELECT name, hour_ts, rss_sum_kb * 1.0 / MAX(samples, 1), cpu_sum * 1.0 / MAX(samples, 1)
             FROM app_hourly
             WHERE hour_ts >= ?1 AND hour_ts < ?2 AND samples >= ?3",
        )?;
        let rows = st.query_map(params![since_ts, cur_hour, min_app_samp], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, f64>(2)? / 1024.0,
                r.get::<_, f64>(3)?,
            ))
        })?;
        for row in rows {
            let (name, h, rss_mb, cpu) = row?;
            app_hours.entry(name).or_default().insert(h, (rss_mb, cpu));
        }
    }

    // 2) Supplement from top_procs only for hours missing from app_hourly (legacy transition)
    {
        let mut st = conn.prepare(
            "SELECT name, (ts / 3600) * 3600 AS hr, AVG(rss_kb) / 1024.0, AVG(cpu)
             FROM top_procs
             WHERE ts >= ?1 AND ts < ?2
             GROUP BY name, hr
             HAVING COUNT(*) >= ?3",
        )?;
        let rows = st.query_map(params![since_ts, cur_hour, min_app_samp], |r| {
            Ok((
                group::canonical(&r.get::<_, String>(0)?),
                r.get::<_, i64>(1)?,
                r.get::<_, f64>(2)?,
                r.get::<_, f64>(3)?,
            ))
        })?;
        for row in rows {
            let (name, h, rss_mb, cpu) = row?;
            let entry = app_hours.entry(name).or_default();
            entry.entry(h).or_insert((rss_mb, cpu));
        }
    }

    let mut apps = HashMap::new();
    for (name, hours_map) in app_hours {
        if hours_map.len() < min_app_hours {
            continue;
        }
        let rss_vals: Vec<f64> = hours_map.values().map(|v| v.0).collect();
        let cpu_vals: Vec<f64> = hours_map.values().map(|v| v.1).collect();
        if let (Some(rss_mb), Some(cpu_pct)) = (robust_stat(&rss_vals), robust_stat(&cpu_vals)) {
            apps.insert(name, AppBaseline { rss_mb, cpu_pct });
        }
    }

    // 3) System hourly baselines from well-covered sample hours only
    let mut mem_vals = Vec::new();
    let mut swap_vals = Vec::new();
    let mut load_vals = Vec::new();
    let mut temp_vals = Vec::new();
    {
        let mut st = conn.prepare(
            "SELECT AVG(mem_pct), AVG(swap_pct), AVG(load1), AVG(temp)
             FROM samples
             WHERE ts >= ?1 AND ts < ?2
             GROUP BY (ts / 3600)
             HAVING COUNT(*) >= ?3",
        )?;
        let rows = st.query_map(params![since_ts, cur_hour, min_sys_samp], |r| {
            Ok((
                r.get::<_, f64>(0)?,
                r.get::<_, f64>(1)?,
                r.get::<_, f64>(2)?,
                r.get::<_, Option<f64>>(3)?,
            ))
        })?;
        for row in rows {
            let (m, sw, l, t) = row?;
            mem_vals.push(m);
            swap_vals.push(sw);
            load_vals.push(l);
            if let Some(tc) = t {
                temp_vals.push(tc);
            }
        }
    }

    let system = SystemBaselines {
        mem_pct: (mem_vals.len() >= min_sys_hours).then(|| robust_stat(&mem_vals)).flatten(),
        swap_pct: (swap_vals.len() >= min_sys_hours).then(|| robust_stat(&swap_vals)).flatten(),
        load1: (load_vals.len() >= min_sys_hours).then(|| robust_stat(&load_vals)).flatten(),
        temp_c: (temp_vals.len() >= min_sys_hours).then(|| robust_stat(&temp_vals)).flatten(),
    };

    Ok(BaselineCache { apps, system })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;

    #[test]
    fn median_and_mad_ignore_outliers() {
        let vals = [2000.0, 2050.0, 1980.0, 2100.0, 2020.0, 1990.0, 9000.0];
        let st = robust_stat(&vals).unwrap();
        assert_eq!(st.median, 2020.0);
        // Deviations from 2020: [20, 30, 40, 80, 0, 30, 6980] -> sorted [0,20,30,30,40,80,6980] -> 30
        assert_eq!(st.mad, 30.0);

        let thresh = robust_threshold(&st, 4.0, 2.0, 1024.0, 0.0);
        assert_eq!(thresh, 4040.0);
        assert!(7168.0 >= thresh);
        assert!(2500.0 < thresh);
    }

    #[test]
    fn load_baselines_reads_app_hourly_for_non_top_apps() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let now = 1_700_000_000i64;
        let cur_hr = now - now.rem_euclid(3600);
        for i in 1..=8 {
            let hr = cur_hr - i * 3600;
            // Not in top_procs at all, only in app_hourly
            db::upsert_app_hourly(
                &conn,
                hr,
                "Firefox",
                10,
                10 * 2048 * 1024,
                2200 * 1024,
                50.0,
                10.0,
            )
            .unwrap();
        }
        let cache = load_baselines(&conn, now, 14, 6, 6, 6).unwrap();
        let ff = cache.apps.get("Firefox").expect("Firefox baseline present");
        assert!((ff.rss_mb.median - 2048.0).abs() < 0.01);
        assert_eq!(ff.rss_mb.samples, 8);
    }

    #[test]
    fn load_baselines_ignores_sparse_hours() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let now = 1_700_000_000i64;
        let cur_hr = now - now.rem_euclid(3600);
        // 8 sparse hours with only 2 samples each -> should be excluded when min_samples_per_hour = 30
        for i in 1..=8 {
            let hr = cur_hr - i * 3600;
            db::upsert_app_hourly(&conn, hr, "Firefox", 2, 2 * 9000 * 1024, 9000 * 1024, 2.0, 1.0)
                .unwrap();
            for s in 0..2 {
                conn.execute(
                    "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
                     VALUES (?1, 5.0, 95.0, 0.0, 0.5, 45.0, 0, 0)",
                    params![hr + s * 10],
                )
                .unwrap();
            }
        }
        let cache = load_baselines(&conn, now, 14, 6, 6, 30).unwrap();
        assert!(!cache.apps.contains_key("Firefox"));
        assert!(cache.system.mem_pct.is_none());
    }
}
