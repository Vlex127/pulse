use rusqlite::{params, Connection, ErrorCode, Result};
use std::path::Path;
use std::thread;
use std::time::Duration;

pub const SCHEMA_VERSION: i64 = 2;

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
    Ok(())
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

pub fn prune(conn: &Connection, days: i64) -> Result<()> {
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
}
