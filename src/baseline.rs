//! "Today vs your usual": compares a day against the average of the previous 7 days.
use crate::{group, style};
use rusqlite::{params, Connection};
use std::collections::HashMap;
use std::fmt::Write as _;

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
    let mut st = conn.prepare(
        "SELECT AVG(cpu),AVG(mem_pct),MAX(mem_pct),AVG(temp),MAX(temp),MAX(load1) FROM (
           SELECT date(ts,'unixepoch','localtime') AS d, cpu, mem_pct, temp, load1 FROM samples
         ) WHERE d < ?1 AND d >= date(?1,'-7 days')
         GROUP BY d HAVING COUNT(*) >= ?2",
    )?;
    let rows = st
        .query_map(params![day, min_samples], |r| {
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
    let col = |f: fn(&(f64, f64, f64, Option<f64>, Option<f64>, f64)) -> f64| -> f64 {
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
/// If you already keep a per-day data table, swap this query for yours.
pub fn data_mb(conn: &Connection, day: &str) -> rusqlite::Result<Option<f64>> {
    let mut st = conn.prepare(
        "SELECT SUM(MAX(0, rx - prx) + MAX(0, tx - ptx)) FROM (
           SELECT date(ts,'unixepoch','localtime') AS d, net_rx AS rx, net_tx AS tx,
                  LAG(net_rx) OVER (ORDER BY ts) AS prx, LAG(net_tx) OVER (ORDER BY ts) AS ptx
           FROM samples
         ) WHERE prx IS NOT NULL AND d < ?1 AND d >= date(?1,'-7 days') GROUP BY d",
    )?;
    let totals = st
        .query_map(params![day], |r| r.get::<_, Option<i64>>(0))?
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
    let n: i64 = conn.query_row(
        "SELECT COUNT(*) FROM samples
         WHERE date(ts,'unixepoch','localtime') < ?1 AND date(ts,'unixepoch','localtime') >= date(?1,'-7 days')",
        params![day],
        |r| r.get(0),
    )?;
    if n == 0 {
        return Ok(out);
    }
    let mut st = conn.prepare(
        "SELECT name, SUM(cpu) FROM top_procs
         WHERE date(ts,'unixepoch','localtime') < ?1 AND date(ts,'unixepoch','localtime') >= date(?1,'-7 days')
         GROUP BY name",
    )?;
    let rows = st.query_map(params![day], |r| {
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
