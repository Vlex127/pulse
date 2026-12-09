use rusqlite::{params, Connection, ErrorCode, OpenFlags, Result};
use std::path::Path;
use std::thread;
use std::time::Duration;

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

pub fn prune(conn: &Connection, days: i64) -> Result<()> {
    let now = chrono::Utc::now().timestamp();
    let cut = now - days * 86_400;
    conn.execute("DELETE FROM samples WHERE ts < ?1", params![cut])?;
    conn.execute("DELETE FROM top_procs WHERE ts < ?1", params![cut])?;
    conn.execute("DELETE FROM spikes WHERE ts < ?1", params![now - days * 3 * 86_400])?;
    conn.execute(
        "DELETE FROM outbox WHERE sent_ts IS NOT NULL AND sent_ts < ?1",
        params![cut],
    )?;
    Ok(())
}
