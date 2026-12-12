use crate::group;
use chrono::{Local, NaiveDate, NaiveTime, TimeZone};
use rusqlite::{params, Connection, ErrorCode, OpenFlags, Result};
use std::collections::HashMap;
use std::path::Path;
use std::thread;
use std::time::Duration;

pub const SCHEMA_VERSION: i64 = 5;

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS samples (
  ts INTEGER PRIMARY KEY,
  cpu REAL NOT NULL,
  mem_pct REAL NOT NULL,
  swap_pct REAL NOT NULL,
  load1 REAL NOT NULL,
  temp REAL,
  net_rx INTEGER NOT NULL,
  net_tx INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS top_procs (
  ts INTEGER NOT NULL,
  name TEXT NOT NULL,
  cpu REAL NOT NULL,
  rss_kb INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_top_ts ON top_procs(ts);
CREATE TABLE IF NOT EXISTS spikes (
  id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, reason TEXT NOT NULL, detail TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS events (
  id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, kind TEXT NOT NULL, detail TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS reports (day TEXT PRIMARY KEY, created_ts INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS net_daily (
  day TEXT PRIMARY KEY,
  rx INTEGER NOT NULL,
  tx INTEGER NOT NULL,
  updated_ts INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS monthly_reports (month TEXT PRIMARY KEY, created_ts INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS data_alerts (day TEXT PRIMARY KEY, created_ts INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS outbox (
  id INTEGER PRIMARY KEY,
  day TEXT NOT NULL,
  subject TEXT NOT NULL,
  body TEXT NOT NULL,
  created_ts INTEGER NOT NULL,
  sent_ts INTEGER,
  attempts INTEGER NOT NULL DEFAULT 0,
  last_error TEXT
);
";

pub fn open(path: &Path) -> Result<Connection> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            let _ = std::fs::create_dir_all(parent);
        }
    }
    let conn = Connection::open(path)?;
    conn.busy_timeout(Duration::from_secs(5))?;

    let mut last_err = None;
    for _ in 0..5 {
        match init(&conn) {
            Ok(()) => return Ok(conn),
            Err(e) if is_locked(&e) => {
                last_err = Some(e);
                thread::sleep(Duration::from_millis(100));
            }
            Err(e) => return Err(e),
        }
    }
    Err(last_err.expect("init returned a lock error"))
}

/// Open the database for read-oriented CLI commands (`status`, `report`, `dashboard`).
/// Tries read-write first (so pending migrations can run), and falls back to read-only
/// when the file exists but isn't writable (e.g. non-root reading `/var/lib/pulse/pulse.db`).
pub fn open_for_read(path: &Path) -> Result<Connection> {
    match open(path) {
        Ok(conn) => Ok(conn),
        Err(err) if path.exists() => {
            let conn = Connection::open_with_flags(
                path,
                OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            )
            .map_err(|_| err)?;
            conn.busy_timeout(Duration::from_secs(5))?;
            Ok(conn)
        }
        Err(err) => Err(err),
    }
}

/// Convert a local calendar date (`YYYY-MM-DD`) into inclusive Unix timestamp bounds `[start, end]`.
pub fn local_day_bounds(day: &str) -> Option<(i64, i64)> {
    let d = NaiveDate::parse_from_str(day, "%Y-%m-%d").ok()?;
    let start_dt = d.and_time(NaiveTime::MIN);
    let end_dt = d.and_hms_opt(23, 59, 59)?;
    let start = Local
        .from_local_datetime(&start_dt)
        .single()
        .or_else(|| Local.from_local_datetime(&start_dt).earliest())?
        .timestamp();
    let end = Local
        .from_local_datetime(&end_dt)
        .single()
        .or_else(|| Local.from_local_datetime(&end_dt).latest())?
        .timestamp();
    Some((start, end))
}

fn init(conn: &Connection) -> Result<()> {
    let mode: String = conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?;
    if !mode.eq_ignore_ascii_case("wal") {
        conn.execute_batch("PRAGMA journal_mode=WAL;")?;
    }
    conn.execute_batch("PRAGMA synchronous=NORMAL;")?;
    conn.execute_batch("PRAGMA temp_store=MEMORY;")?;
    conn.execute_batch(SCHEMA)?;
    migrate(conn)?;
    Ok(())
}

fn migrate(conn: &Connection) -> Result<()> {
    let ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0))?;
    if ver >= SCHEMA_VERSION {
        return Ok(());
    }
    if ver < 1 {
        let txn = conn.unchecked_transaction()?;
        txn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS boots (
              id INTEGER PRIMARY KEY,
              boot_id TEXT NOT NULL UNIQUE,
              kernel_boot_ts INTEGER NOT NULL,
              first_seen_ts INTEGER NOT NULL,
              last_seen_ts INTEGER NOT NULL,
              ended_ts INTEGER,
              end_reason TEXT NOT NULL,
              daemon_restarts INTEGER NOT NULL DEFAULT 0,
              daemon_failures INTEGER NOT NULL DEFAULT 0,
              suspend_count INTEGER NOT NULL DEFAULT 0,
              suspend_secs INTEGER NOT NULL DEFAULT 0,
              detail TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_boots_boot_id ON boots(boot_id);
            CREATE TABLE IF NOT EXISTS monitoring_gaps (
              id INTEGER PRIMARY KEY,
              start_ts INTEGER NOT NULL,
              end_ts INTEGER NOT NULL,
              duration_secs INTEGER NOT NULL,
              boot_id TEXT NOT NULL,
              kind TEXT NOT NULL,
              detail TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_gaps_ts ON monitoring_gaps(start_ts, end_ts);
            CREATE TABLE IF NOT EXISTS proc_events (
              id INTEGER PRIMARY KEY,
              ts INTEGER NOT NULL,
              boot_id TEXT NOT NULL,
              pid INTEGER NOT NULL,
              proc_start_ticks INTEGER NOT NULL,
              name TEXT NOT NULL,
              raw_name TEXT NOT NULL,
              identity TEXT NOT NULL,
              kind TEXT NOT NULL,
              cpu REAL NOT NULL,
              rss_kb INTEGER NOT NULL,
              prev_rss_kb INTEGER,
              duration_secs INTEGER,
              detail TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_proc_events_ts ON proc_events(ts);
            CREATE INDEX IF NOT EXISTS idx_proc_events_name_ts ON proc_events(name, ts);
            CREATE INDEX IF NOT EXISTS idx_spikes_ts ON spikes(ts);
            CREATE INDEX IF NOT EXISTS idx_events_ts ON events(ts);
            PRAGMA user_version = 1;
            ",
        )?;
        txn.commit()?;
    }
    if ver < 2 {
        let txn = conn.unchecked_transaction()?;
        txn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS app_hourly (
              hour_ts INTEGER NOT NULL,
              name TEXT NOT NULL,
              samples INTEGER NOT NULL,
              rss_sum_kb INTEGER NOT NULL,
              rss_max_kb INTEGER NOT NULL,
              cpu_sum REAL NOT NULL,
              cpu_max REAL NOT NULL,
              PRIMARY KEY (hour_ts, name)
            );
            CREATE INDEX IF NOT EXISTS idx_app_hourly_name ON app_hourly(name, hour_ts);
            CREATE TABLE IF NOT EXISTS anomalies (
              id INTEGER PRIMARY KEY,
              ts INTEGER NOT NULL,
              scope TEXT NOT NULL,
              subject TEXT NOT NULL,
              metric TEXT NOT NULL,
              observed REAL NOT NULL,
              baseline REAL NOT NULL,
              mad REAL NOT NULL,
              z_score REAL NOT NULL,
              detail TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_anomalies_ts ON anomalies(ts);
            CREATE INDEX IF NOT EXISTS idx_anomalies_subject_ts ON anomalies(subject, ts);
            PRAGMA user_version = 2;
            ",
        )?;
        txn.commit()?;
    }
    if ver < 3 {
        let txn = conn.unchecked_transaction()?;
        txn.execute_batch(
            "
            CREATE TABLE IF NOT EXISTS daily_summary (
              day TEXT PRIMARY KEY,
              samples INTEGER NOT NULL,
              sample_secs INTEGER NOT NULL,
              cpu_avg REAL NOT NULL,
              cpu_peak REAL NOT NULL,
              mem_avg REAL NOT NULL,
              mem_peak REAL NOT NULL,
              swap_peak REAL NOT NULL,
              load_peak REAL NOT NULL,
              temp_avg REAL,
              temp_peak REAL,
              rx_bytes INTEGER NOT NULL,
              tx_bytes INTEGER NOT NULL,
              crashes INTEGER NOT NULL,
              spikes INTEGER NOT NULL,
              anomalies INTEGER NOT NULL,
              suspends INTEGER NOT NULL DEFAULT 0,
              updated_ts INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS app_daily (
              day TEXT NOT NULL,
              name TEXT NOT NULL,
              cpu_avg REAL NOT NULL,
              rss_peak_kb INTEGER NOT NULL,
              rss_avg_kb INTEGER NOT NULL,
              PRIMARY KEY (day, name)
            );
            CREATE INDEX IF NOT EXISTS idx_app_daily_day ON app_daily(day);
            CREATE TABLE IF NOT EXISTS weekly_reports (
              week TEXT PRIMARY KEY,
              created_ts INTEGER NOT NULL
            );
            PRAGMA user_version = 3;
            ",
        )?;
        txn.commit()?;
    }
    if ver < 4 {
        let txn = conn.unchecked_transaction()?;
        if !has_column(&txn, "samples", "swap_in_kb")? {
            txn.execute_batch(
                "ALTER TABLE samples ADD COLUMN swap_in_kb INTEGER NOT NULL DEFAULT 0;",
            )?;
        }
        if !has_column(&txn, "samples", "swap_out_kb")? {
            txn.execute_batch(
                "ALTER TABLE samples ADD COLUMN swap_out_kb INTEGER NOT NULL DEFAULT 0;",
            )?;
        }
        if !has_column(&txn, "daily_summary", "swap_in_kb")? {
            txn.execute_batch(
                "ALTER TABLE daily_summary ADD COLUMN swap_in_kb INTEGER NOT NULL DEFAULT 0;",
            )?;
        }
        if !has_column(&txn, "daily_summary", "swap_out_kb")? {
            txn.execute_batch(
                "ALTER TABLE daily_summary ADD COLUMN swap_out_kb INTEGER NOT NULL DEFAULT 0;",
            )?;
        }
        txn.execute_batch("PRAGMA user_version = 4;")?;
        txn.commit()?;
    }
    if ver < 5 {
        let txn = conn.unchecked_transaction()?;
        if !has_column(&txn, "samples", "mem_psi_some")? {
            txn.execute_batch("ALTER TABLE samples ADD COLUMN mem_psi_some REAL;")?;
        }
        if !has_column(&txn, "samples", "mem_psi_full")? {
            txn.execute_batch("ALTER TABLE samples ADD COLUMN mem_psi_full REAL;")?;
        }
        if !has_column(&txn, "samples", "throttle_events")? {
            txn.execute_batch(
                "ALTER TABLE samples ADD COLUMN throttle_events INTEGER NOT NULL DEFAULT 0;",
            )?;
        }
        if !has_column(&txn, "daily_summary", "mem_psi_peak")? {
            txn.execute_batch("ALTER TABLE daily_summary ADD COLUMN mem_psi_peak REAL;")?;
        }
        if !has_column(&txn, "daily_summary", "throttle_events")? {
            txn.execute_batch(
                "ALTER TABLE daily_summary ADD COLUMN throttle_events INTEGER NOT NULL DEFAULT 0;",
            )?;
        }
        txn.execute_batch("PRAGMA user_version = 5;")?;
        txn.commit()?;
    }
    Ok(())
}

fn has_column(conn: &Connection, table: &str, col: &str) -> Result<bool> {
    let mut st = conn.prepare(&format!("PRAGMA table_info({table})"))?;
    let mut rows = st.query([])?;
    while let Some(row) = rows.next()? {
        if row.get::<_, String>(1)? == col {
            return Ok(true);
        }
    }
    Ok(false)
}

fn is_locked(e: &rusqlite::Error) -> bool {
    matches!(
        e.sqlite_error_code(),
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}

pub fn meta_get(conn: &Connection, key: &str) -> Option<String> {
    conn.query_row("SELECT value FROM meta WHERE key=?1", params![key], |r| {
        r.get::<_, String>(0)
    })
    .ok()
}

pub fn meta_set(conn: &Connection, key: &str, val: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO meta(key,value) VALUES (?1,?2)
         ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        params![key, val],
    )?;
    Ok(())
}

pub fn add_usage(conn: &Connection, day: &str, rx: i64, tx: i64, ts: i64) -> Result<()> {
    conn.execute(
        "INSERT INTO net_daily(day,rx,tx,updated_ts) VALUES (?1,?2,?3,?4)
         ON CONFLICT(day) DO UPDATE SET
           rx=net_daily.rx+excluded.rx,
           tx=net_daily.tx+excluded.tx,
           updated_ts=excluded.updated_ts",
        params![day, rx, tx, ts],
    )?;
    Ok(())
}

pub fn daily_usage(conn: &Connection, day: &str) -> (i64, i64) {
    conn.query_row("SELECT rx,tx FROM net_daily WHERE day=?1", params![day], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })
    .unwrap_or((0, 0))
}

pub fn insert_event(conn: &Connection, ts: i64, kind: &str, detail: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO events(ts,kind,detail) VALUES (?1,?2,?3)",
        params![ts, kind, detail],
    )?;
    Ok(())
}

pub fn insert_spike(conn: &Connection, ts: i64, reason: &str, detail: &str) -> Result<()> {
    conn.execute(
        "INSERT INTO spikes(ts,reason,detail) VALUES (?1,?2,?3)",
        params![ts, reason, detail],
    )?;
    Ok(())
}

pub fn insert_gap(
    conn: &Connection,
    start_ts: i64,
    end_ts: i64,
    boot_id: &str,
    kind: &str,
    detail: &str,
) -> Result<()> {
    let dur = (end_ts - start_ts).max(0);
    conn.execute(
        "INSERT INTO monitoring_gaps(start_ts,end_ts,duration_secs,boot_id,kind,detail)
         VALUES (?1,?2,?3,?4,?5,?6)",
        params![start_ts, end_ts, dur, boot_id, kind, detail],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn insert_proc_event(
    conn: &Connection,
    ts: i64,
    boot_id: &str,
    pid: u32,
    proc_start_ticks: u64,
    name: &str,
    raw_name: &str,
    identity: &str,
    kind: &str,
    cpu: f64,
    rss_kb: u64,
    prev_rss_kb: Option<u64>,
    duration_secs: Option<i64>,
    detail: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO proc_events(ts,boot_id,pid,proc_start_ticks,name,raw_name,identity,kind,cpu,rss_kb,prev_rss_kb,duration_secs,detail)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13)",
        params![
            ts,
            boot_id,
            pid as i64,
            proc_start_ticks as i64,
            name,
            raw_name,
            identity,
            kind,
            cpu,
            rss_kb as i64,
            prev_rss_kb.map(|v| v as i64),
            duration_secs,
            detail
        ],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn upsert_app_hourly(
    conn: &Connection,
    hour_ts: i64,
    name: &str,
    samples: i64,
    rss_sum_kb: i64,
    rss_max_kb: i64,
    cpu_sum: f64,
    cpu_max: f64,
) -> Result<()> {
    conn.execute(
        "INSERT INTO app_hourly(hour_ts,name,samples,rss_sum_kb,rss_max_kb,cpu_sum,cpu_max)
         VALUES (?1,?2,?3,?4,?5,?6,?7)
         ON CONFLICT(hour_ts,name) DO UPDATE SET
           samples=app_hourly.samples + excluded.samples,
           rss_sum_kb=app_hourly.rss_sum_kb + excluded.rss_sum_kb,
           rss_max_kb=MAX(app_hourly.rss_max_kb, excluded.rss_max_kb),
           cpu_sum=app_hourly.cpu_sum + excluded.cpu_sum,
           cpu_max=MAX(app_hourly.cpu_max, excluded.cpu_max)",
        params![hour_ts, name, samples, rss_sum_kb, rss_max_kb, cpu_sum, cpu_max],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn insert_anomaly(
    conn: &Connection,
    ts: i64,
    scope: &str,
    subject: &str,
    metric: &str,
    observed: f64,
    baseline: f64,
    mad: f64,
    z_score: f64,
    detail: &str,
) -> Result<()> {
    conn.execute(
        "INSERT INTO anomalies(ts,scope,subject,metric,observed,baseline,mad,z_score,detail)
         VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9)",
        params![ts, scope, subject, metric, observed, baseline, mad, z_score, detail],
    )?;
    Ok(())
}

#[derive(Clone, Debug)]
pub struct DailySummaryRow {
    pub day: String,
    pub samples: i64,
    pub sample_secs: i64,
    pub cpu_avg: f64,
    pub cpu_peak: f64,
    pub mem_avg: f64,
    pub mem_peak: f64,
    pub swap_peak: f64,
    pub load_peak: f64,
    pub temp_avg: Option<f64>,
    pub temp_peak: Option<f64>,
    pub rx_bytes: i64,
    pub tx_bytes: i64,
    pub crashes: i64,
    pub spikes: i64,
    pub anomalies: i64,
    pub suspends: i64,
    pub swap_in_kb: i64,
    pub swap_out_kb: i64,
    pub mem_psi_peak: Option<f64>,
    pub throttle_events: i64,
}

pub type AppDayRow = (String, f64, i64, i64);

/// Compute a single local calendar day's summary from raw tables without mutating `daily_summary`.
pub fn compute_day_summary(
    conn: &Connection,
    day: &str,
    sample_secs: u64,
) -> Result<Option<(DailySummaryRow, Vec<AppDayRow>)>> {
    let Some((start_ts, end_ts)) = local_day_bounds(day) else {
        return Ok(None);
    };
    let stats: (i64, f64, f64, f64, f64, f64, f64, Option<f64>, Option<f64>) = conn.query_row(
        "SELECT COUNT(*), COALESCE(AVG(cpu),0), COALESCE(MAX(cpu),0),
                COALESCE(AVG(mem_pct),0), COALESCE(MAX(mem_pct),0), COALESCE(MAX(swap_pct),0),
                COALESCE(MAX(load1),0), AVG(temp), MAX(temp)
         FROM samples WHERE ts >= ?1 AND ts <= ?2",
        params![start_ts, end_ts],
        |r| {
            Ok((
                r.get(0)?,
                r.get(1)?,
                r.get(2)?,
                r.get(3)?,
                r.get(4)?,
                r.get(5)?,
                r.get(6)?,
                r.get(7)?,
                r.get(8)?,
            ))
        },
    )?;
    if stats.0 == 0 {
        return Ok(None);
    }

    let (mut rx_bytes, mut tx_bytes) = daily_usage(conn, day);
    if rx_bytes == 0 && tx_bytes == 0 {
        let (rx, tx): (i64, i64) = conn
            .query_row(
                "SELECT COALESCE(SUM(MAX(0, rx - prx)),0), COALESCE(SUM(MAX(0, tx - ptx)),0) FROM (
                   SELECT net_rx AS rx, net_tx AS tx,
                          LAG(net_rx) OVER (ORDER BY ts) AS prx,
                          LAG(net_tx) OVER (ORDER BY ts) AS ptx
                   FROM samples WHERE ts >= ?1 AND ts <= ?2
                 ) WHERE prx IS NOT NULL",
                params![start_ts, end_ts],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap_or((0, 0));
        rx_bytes = rx;
        tx_bytes = tx;
    }

    let crashes: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM events WHERE ts >= ?1 AND ts <= ?2
             AND kind IN ('system_crash','daemon_crash')",
            params![start_ts, end_ts],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let spikes: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM spikes WHERE ts >= ?1 AND ts <= ?2",
            params![start_ts, end_ts],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let anomalies: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM anomalies WHERE ts >= ?1 AND ts <= ?2",
            params![start_ts, end_ts],
            |r| r.get(0),
        )
        .unwrap_or(0);
    let suspends: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM monitoring_gaps WHERE end_ts >= ?1 AND end_ts <= ?2
             AND kind='suspend'",
            params![start_ts, end_ts],
            |r| r.get(0),
        )
        .unwrap_or(0);

    let (swap_in_kb, swap_out_kb, mem_psi_peak, throttle_events): (i64, i64, Option<f64>, i64) =
        conn.query_row(
            "SELECT COALESCE(SUM(swap_in_kb),0), COALESCE(SUM(swap_out_kb),0),
                    MAX(mem_psi_some), COALESCE(SUM(throttle_events),0)
             FROM samples WHERE ts >= ?1 AND ts <= ?2",
            params![start_ts, end_ts],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )
        .unwrap_or((0, 0, None, 0));

    let apps = compute_day_apps(conn, start_ts, end_ts, stats.0)?;
    Ok(Some((
        DailySummaryRow {
            day: day.to_string(),
            samples: stats.0,
            sample_secs: sample_secs as i64,
            cpu_avg: stats.1,
            cpu_peak: stats.2,
            mem_avg: stats.3,
            mem_peak: stats.4,
            swap_peak: stats.5,
            load_peak: stats.6,
            temp_avg: stats.7,
            temp_peak: stats.8,
            rx_bytes,
            tx_bytes,
            crashes,
            spikes,
            anomalies,
            suspends,
            swap_in_kb,
            swap_out_kb,
            mem_psi_peak,
            throttle_events,
        },
        apps,
    )))
}

fn compute_day_apps(
    conn: &Connection,
    start_ts: i64,
    end_ts: i64,
    day_samples: i64,
) -> Result<Vec<(String, f64, i64, i64)>> {
    let mut map: HashMap<String, (f64, i64, i64)> = HashMap::new();
    let denom = day_samples.max(1) as f64;

    // Prefer app_hourly (complete app coverage) when available for that day
    {
        let mut st = conn.prepare(
            "SELECT name, SUM(cpu_sum), MAX(rss_max_kb), SUM(rss_sum_kb) * 1.0 / MAX(SUM(samples), 1)
             FROM app_hourly
             WHERE hour_ts >= ?1 AND hour_ts <= ?2
             GROUP BY name",
        )?;
        let rows = st.query_map(params![start_ts, end_ts], |r| {
            Ok((
                group::canonical(&r.get::<_, String>(0)?),
                r.get::<_, f64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, f64>(3)? as i64,
            ))
        })?;
        for row in rows {
            let (name, cpu_sum, rss_peak, rss_avg) = row?;
            let e = map.entry(name).or_insert((0.0, 0, 0));
            e.0 += cpu_sum / denom;
            e.1 = e.1.max(rss_peak);
            e.2 += rss_avg;
        }
    }

    // Fallback to top_procs for legacy days prior to app_hourly
    if map.is_empty() {
        let mut st = conn.prepare(
            "SELECT name, SUM(cpu), MAX(rss_kb), AVG(rss_kb)
             FROM top_procs
             WHERE ts >= ?1 AND ts <= ?2
             GROUP BY name",
        )?;
        let rows = st.query_map(params![start_ts, end_ts], |r| {
            Ok((
                group::canonical(&r.get::<_, String>(0)?),
                r.get::<_, f64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, f64>(3)? as i64,
            ))
        })?;
        for row in rows {
            let (name, cpu_sum, rss_peak, rss_avg) = row?;
            let e = map.entry(name).or_insert((0.0, 0, 0));
            e.0 += cpu_sum / denom;
            e.1 = e.1.max(rss_peak);
            e.2 += rss_avg;
        }
    }

    let mut out: Vec<(String, f64, i64, i64)> = map
        .into_iter()
        .map(|(n, (c, p, a))| (n, c, p, a))
        .collect();
    out.sort_by(|a, b| {
        b.2.cmp(&a.2)
            .then_with(|| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal))
    });
    out.truncate(24);
    Ok(out)
}

/// Materialize finished calendar days from `samples` into `daily_summary` & `app_daily`.
pub fn ensure_daily_summaries(conn: &Connection, sample_secs: u64) -> Result<usize> {
    let today = Local::now().format("%Y-%m-%d").to_string();
    let days: Vec<String> = {
        let mut st = conn.prepare(
            "SELECT DISTINCT date(ts,'unixepoch','localtime') AS d FROM samples
             WHERE d < ?1
               AND (d NOT IN (SELECT day FROM daily_summary) OR d >= date(?1, '-2 days'))
             ORDER BY d",
        )?;
        let v = st
            .query_map(params![today], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>>>()?;
        v
    };

    let now = chrono::Utc::now().timestamp();
    let mut written = 0;
    for day in days {
        let Some((sum, apps)) = compute_day_summary(conn, &day, sample_secs)? else {
            continue;
        };
        let txn = conn.unchecked_transaction()?;
        txn.execute(
            "INSERT INTO daily_summary(
               day,samples,sample_secs,cpu_avg,cpu_peak,mem_avg,mem_peak,swap_peak,load_peak,
               temp_avg,temp_peak,rx_bytes,tx_bytes,crashes,spikes,anomalies,suspends,
               swap_in_kb,swap_out_kb,mem_psi_peak,throttle_events,updated_ts
             ) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21,?22)
             ON CONFLICT(day) DO UPDATE SET
               samples=excluded.samples, sample_secs=excluded.sample_secs,
               cpu_avg=excluded.cpu_avg, cpu_peak=excluded.cpu_peak,
               mem_avg=excluded.mem_avg, mem_peak=excluded.mem_peak,
               swap_peak=excluded.swap_peak, load_peak=excluded.load_peak,
               temp_avg=excluded.temp_avg, temp_peak=excluded.temp_peak,
               rx_bytes=excluded.rx_bytes, tx_bytes=excluded.tx_bytes,
               crashes=excluded.crashes, spikes=excluded.spikes,
               anomalies=excluded.anomalies, suspends=excluded.suspends,
               swap_in_kb=excluded.swap_in_kb, swap_out_kb=excluded.swap_out_kb,
               mem_psi_peak=excluded.mem_psi_peak, throttle_events=excluded.throttle_events,
               updated_ts=excluded.updated_ts",
            params![
                sum.day,
                sum.samples,
                sum.sample_secs,
                sum.cpu_avg,
                sum.cpu_peak,
                sum.mem_avg,
                sum.mem_peak,
                sum.swap_peak,
                sum.load_peak,
                sum.temp_avg,
                sum.temp_peak,
                sum.rx_bytes,
                sum.tx_bytes,
                sum.crashes,
                sum.spikes,
                sum.anomalies,
                sum.suspends,
                sum.swap_in_kb,
                sum.swap_out_kb,
                sum.mem_psi_peak,
                sum.throttle_events,
                now
            ],
        )?;
        txn.execute("DELETE FROM app_daily WHERE day=?1", params![sum.day])?;
        for (name, cpu_avg, rss_peak, rss_avg) in apps {
            txn.execute(
                "INSERT INTO app_daily(day,name,cpu_avg,rss_peak_kb,rss_avg_kb)
                 VALUES (?1,?2,?3,?4,?5)",
                params![sum.day, name, cpu_avg, rss_peak, rss_avg],
            )?;
        }
        txn.commit()?;
        written += 1;
    }
    Ok(written)
}

pub fn prune(conn: &Connection, days: i64, summary_days: i64, sample_secs: u64) -> Result<()> {
    let _ = ensure_daily_summaries(conn, sample_secs);
    let now = chrono::Utc::now().timestamp();
    let cut = now - days * 86_400;
    let long_cut = now - days * 3 * 86_400;
    conn.execute("DELETE FROM samples WHERE ts < ?1", params![cut])?;
    conn.execute("DELETE FROM top_procs WHERE ts < ?1", params![cut])?;
    conn.execute("DELETE FROM spikes WHERE ts < ?1", params![long_cut])?;
    conn.execute("DELETE FROM monitoring_gaps WHERE end_ts < ?1", params![long_cut])?;
    conn.execute("DELETE FROM proc_events WHERE ts < ?1", params![long_cut])?;
    conn.execute("DELETE FROM app_hourly WHERE hour_ts < ?1", params![long_cut])?;
    conn.execute("DELETE FROM anomalies WHERE ts < ?1", params![long_cut])?;
    if summary_days > 0 {
        let cut_day = (Local::now() - chrono::Duration::days(summary_days))
            .format("%Y-%m-%d")
            .to_string();
        conn.execute("DELETE FROM daily_summary WHERE day < ?1", params![cut_day])?;
        conn.execute("DELETE FROM app_daily WHERE day < ?1", params![cut_day])?;
        conn.execute("DELETE FROM net_daily WHERE day < ?1", params![cut_day])?;
    }
    conn.execute(
        "DELETE FROM outbox WHERE sent_ts IS NOT NULL AND sent_ts < ?1",
        params![cut],
    )?;
    Ok(())
}

#[cfg(test)]
pub fn init_for_test(conn: &Connection) -> Result<()> {
    conn.execute_batch(SCHEMA)?;
    migrate(conn)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fresh_db_migrates_to_latest() {
        let conn = Connection::open_in_memory().unwrap();
        init(&conn).unwrap();
        let ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(ver, SCHEMA_VERSION);
        for table in [
            "samples",
            "boots",
            "monitoring_gaps",
            "proc_events",
            "app_hourly",
            "anomalies",
            "daily_summary",
            "app_daily",
            "weekly_reports",
        ] {
            let count: i64 = conn
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |r| r.get(0))
                .unwrap();
            assert_eq!(count, 0);
        }
    }

    #[test]
    fn migrates_legacy_v0_preserving_data() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute(
            "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
             VALUES (1700000000, 12.5, 45.0, 0.0, 0.8, 52.0, 1000, 500)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO meta(key,value) VALUES ('clean_shutdown','1'),('boot_id','old-boot')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO net_daily(day,rx,tx,updated_ts) VALUES ('2026-11-28', 1234, 5678, 1700000000)",
            [],
        )
        .unwrap();

        init(&conn).unwrap();

        let ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(ver, SCHEMA_VERSION);
        let cpu: f64 = conn
            .query_row("SELECT cpu FROM samples WHERE ts=1700000000", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cpu, 12.5);
        assert_eq!(meta_get(&conn, "boot_id").as_deref(), Some("old-boot"));
        assert_eq!(daily_usage(&conn, "2026-11-28"), (1234, 5678));
    }

    #[test]
    fn migrates_v1_to_v2_preserving_data() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch(
            "CREATE TABLE boots (
              id INTEGER PRIMARY KEY, boot_id TEXT NOT NULL UNIQUE, kernel_boot_ts INTEGER NOT NULL,
              first_seen_ts INTEGER NOT NULL, last_seen_ts INTEGER NOT NULL, ended_ts INTEGER,
              end_reason TEXT NOT NULL, daemon_restarts INTEGER NOT NULL DEFAULT 0,
              daemon_failures INTEGER NOT NULL DEFAULT 0, suspend_count INTEGER NOT NULL DEFAULT 0,
              suspend_secs INTEGER NOT NULL DEFAULT 0, detail TEXT
            );
            CREATE TABLE monitoring_gaps (
              id INTEGER PRIMARY KEY, start_ts INTEGER NOT NULL, end_ts INTEGER NOT NULL,
              duration_secs INTEGER NOT NULL, boot_id TEXT NOT NULL, kind TEXT NOT NULL, detail TEXT NOT NULL
            );
            CREATE TABLE proc_events (
              id INTEGER PRIMARY KEY, ts INTEGER NOT NULL, boot_id TEXT NOT NULL, pid INTEGER NOT NULL,
              proc_start_ticks INTEGER NOT NULL, name TEXT NOT NULL, raw_name TEXT NOT NULL,
              identity TEXT NOT NULL, kind TEXT NOT NULL, cpu REAL NOT NULL, rss_kb INTEGER NOT NULL,
              prev_rss_kb INTEGER, duration_secs INTEGER, detail TEXT NOT NULL
            );
            INSERT INTO boots(boot_id,kernel_boot_ts,first_seen_ts,last_seen_ts,end_reason)
            VALUES ('b1', 1000, 1005, 2000, 'clean_shutdown');
            PRAGMA user_version = 1;",
        )
        .unwrap();

        init(&conn).unwrap();

        let ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(ver, SCHEMA_VERSION);
        let reason: String = conn
            .query_row("SELECT end_reason FROM boots WHERE boot_id='b1'", [], |r| r.get(0))
            .unwrap();
        assert_eq!(reason, "clean_shutdown");
        let cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM app_hourly", [], |r| r.get(0))
            .unwrap();
        assert_eq!(cnt, 0);
    }

    #[test]
    fn prune_materializes_and_retains_daily_summaries() {
        let conn = Connection::open_in_memory().unwrap();
        init(&conn).unwrap();

        let old_ts = chrono::Utc::now().timestamp() - 45 * 86_400;
        let old_day = chrono::DateTime::from_timestamp(old_ts, 0)
            .unwrap()
            .with_timezone(&Local)
            .format("%Y-%m-%d")
            .to_string();
        let old_hr = old_ts - old_ts.rem_euclid(3600);

        conn.execute(
            "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
             VALUES (?1, 25.0, 60.0, 2.0, 1.5, 58.0, 1000, 500)",
            params![old_ts],
        )
        .unwrap();
        upsert_app_hourly(&conn, old_hr, "Firefox", 2, 4_000_000, 2_100_000, 30.0, 20.0).unwrap();
        add_usage(&conn, &old_day, 5_000_000, 1_000_000, old_ts).unwrap();

        prune(&conn, 30, 365, 10).unwrap();

        // Raw sample from 45 days ago is pruned
        let raw_cnt: i64 = conn
            .query_row("SELECT COUNT(*) FROM samples", [], |r| r.get(0))
            .unwrap();
        assert_eq!(raw_cnt, 0);

        // Daily summary & app_daily survive raw pruning
        let (samples, cpu_avg, rx): (i64, f64, i64) = conn
            .query_row(
                "SELECT samples, cpu_avg, rx_bytes FROM daily_summary WHERE day=?1",
                params![old_day],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
            )
            .unwrap();
        assert_eq!(samples, 1);
        assert_eq!(cpu_avg, 25.0);
        assert_eq!(rx, 5_000_000);

        let peak_kb: i64 = conn
            .query_row(
                "SELECT rss_peak_kb FROM app_daily WHERE day=?1 AND name='Firefox'",
                params![old_day],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(peak_kb, 2_100_000);
    }

    #[test]
    fn migrates_v3_to_v4_adding_swap_io_columns() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch(
            "CREATE TABLE daily_summary (
              day TEXT PRIMARY KEY, samples INTEGER NOT NULL, sample_secs INTEGER NOT NULL,
              cpu_avg REAL NOT NULL, cpu_peak REAL NOT NULL, mem_avg REAL NOT NULL,
              mem_peak REAL NOT NULL, swap_peak REAL NOT NULL, load_peak REAL NOT NULL,
              temp_avg REAL, temp_peak REAL, rx_bytes INTEGER NOT NULL, tx_bytes INTEGER NOT NULL,
              crashes INTEGER NOT NULL, spikes INTEGER NOT NULL, anomalies INTEGER NOT NULL,
              suspends INTEGER NOT NULL DEFAULT 0, updated_ts INTEGER NOT NULL
            );
            INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
            VALUES (1700000000, 10.0, 50.0, 100.0, 1.0, 55.0, 100, 50);
            PRAGMA user_version = 3;",
        )
        .unwrap();

        init(&conn).unwrap();

        let ver: i64 = conn.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(ver, SCHEMA_VERSION);
        let (sin, sout, psi, throt): (i64, i64, Option<f64>, i64) = conn
            .query_row(
                "SELECT swap_in_kb, swap_out_kb, mem_psi_some, throttle_events FROM samples WHERE ts=1700000000",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .unwrap();
        assert_eq!((sin, sout, psi, throt), (0, 0, None, 0));
    }
}
