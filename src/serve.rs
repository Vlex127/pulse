//! Optional localhost-only HTTP server (`pulse serve`) using `std::net::TcpListener`.
use crate::{config::Config, dashboard, db};
use rusqlite::{Connection, OpenFlags};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

pub struct HttpResponse {
    pub status: u16,
    pub reason: &'static str,
    pub content_type: &'static str,
    pub body: String,
}

impl HttpResponse {
    fn ok(content_type: &'static str, body: String) -> Self {
        Self {
            status: 200,
            reason: "OK",
            content_type,
            body,
        }
    }

    fn err(status: u16, reason: &'static str, content_type: &'static str, body: String) -> Self {
        Self {
            status,
            reason,
            content_type,
            body,
        }
    }

    fn to_bytes(&self) -> Vec<u8> {
        format!(
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{}",
            self.status,
            self.reason,
            self.content_type,
            self.body.len(),
            self.body
        )
        .into_bytes()
    }
}

pub fn run(
    cfg: &Config,
    addr_override: Option<String>,
    running: Arc<AtomicBool>,
) -> Result<(), String> {
    if !cfg.db_path.exists() {
        return Err(format!(
            "database not found at {} (set PULSE_DB?)",
            cfg.db_path.display()
        ));
    }
    // Best-effort migration: request connections are read-only, so apply any
    // pending schema migrations now if we have write access.
    if let Err(e) = db::open(&cfg.db_path) {
        eprintln!("[pulse] could not open db read-write for migration: {e}");
    }
    let addr = addr_override.unwrap_or_else(|| cfg.dashboard_addr.clone());
    let listener = TcpListener::bind(&addr).map_err(|e| format!("failed to bind {addr}: {e}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("failed to configure listener: {e}"))?;

    eprintln!(
        "[pulse] serving dashboard on http://{addr} (db: {}, Ctrl-C to stop)",
        cfg.db_path.display()
    );

    while running.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((mut stream, _peer)) => {
                let _ = handle_connection(&mut stream, cfg);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(50));
            }
            Err(e) => {
                eprintln!("[pulse] accept error: {e}");
                thread::sleep(Duration::from_millis(100));
            }
        }
    }
    eprintln!("[pulse] server stopped");
    Ok(())
}

fn open_ro(cfg: &Config) -> rusqlite::Result<Connection> {
    let conn = Connection::open_with_flags(
        &cfg.db_path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_secs(2))?;
    Ok(conn)
}

fn handle_connection(stream: &mut TcpStream, cfg: &Config) -> std::io::Result<()> {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));

    let mut buf = [0u8; 4096];
    let n = stream.read(&mut buf)?;
    if n == 0 {
        return Ok(());
    }
    let req = String::from_utf8_lossy(&buf[..n]);
    let resp = match parse_request_line(&req) {
        Some((method, target)) => match open_ro(cfg) {
            Ok(conn) => handle_request(&conn, cfg, method, target),
            Err(e) => HttpResponse::err(
                500,
                "Internal Server Error",
                "text/plain; charset=utf-8",
                format!("database error: {e}"),
            ),
        },
        None => HttpResponse::err(
            400,
            "Bad Request",
            "text/plain; charset=utf-8",
            "bad request".into(),
        ),
    };
    stream.write_all(&resp.to_bytes())?;
    stream.flush()
}

pub fn parse_request_line(req: &str) -> Option<(&str, &str)> {
    let line = req.lines().next()?.trim_end_matches('\r');
    let mut parts = line.split_whitespace();
    let method = parts.next()?;
    let target = parts.next()?;
    let _proto = parts.next()?;
    Some((method, target))
}

pub fn query_param<'a>(query: &'a str, key: &str) -> Option<&'a str> {
    query.split('&').find_map(|pair| {
        let (k, v) = pair.split_once('=')?;
        (k == key && !v.is_empty()).then_some(v)
    })
}

pub fn handle_request(conn: &Connection, cfg: &Config, method: &str, target: &str) -> HttpResponse {
    if method != "GET" {
        return HttpResponse::err(
            405,
            "Method Not Allowed",
            "text/plain; charset=utf-8",
            "only GET is supported".into(),
        );
    }

    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    match path {
        "/" => {
            let range = query_param(query, "range").unwrap_or("24h");
            match dashboard::build_dashboard(conn, cfg, range) {
                Ok(Some((_title, html))) => HttpResponse::ok("text/html; charset=utf-8", html),
                Ok(None) => HttpResponse::ok(
                    "text/html; charset=utf-8",
                    "<!doctype html><html><body style=\"font-family:sans-serif;padding:24px\"><h2>pulse</h2><p>No samples recorded yet for this range.</p></body></html>".into(),
                ),
                Err(e) => HttpResponse::err(400, "Bad Request", "text/plain; charset=utf-8", e),
            }
        }
        "/api/data" => {
            let range = query_param(query, "range").unwrap_or("24h");
            match dashboard::build_payload_json(conn, cfg, range) {
                Ok(Some((_host, _label, json))) => {
                    HttpResponse::ok("application/json; charset=utf-8", json)
                }
                Ok(None) => HttpResponse::ok(
                    "application/json; charset=utf-8",
                    "{\"series\":[],\"spikes\":[],\"anomalies\":[],\"events\":[],\"gaps\":[],\"boots\":[],\"proc_events\":[],\"snapshots\":[]}".into(),
                ),
                Err(e) => HttpResponse::err(
                    400,
                    "Bad Request",
                    "application/json; charset=utf-8",
                    format!("{{\"error\":{}}}", dashboard::json_escape(&e)),
                ),
            }
        }
        "/api/inspect" => {
            let Some(ts) = query_param(query, "ts").and_then(|v| v.parse::<i64>().ok()) else {
                return HttpResponse::err(
                    400,
                    "Bad Request",
                    "application/json; charset=utf-8",
                    "{\"error\":\"missing or invalid ts\"}".into(),
                );
            };
            HttpResponse::ok(
                "application/json; charset=utf-8",
                dashboard::build_inspect_json(conn, ts),
            )
        }
        "/health" => HttpResponse::ok("application/json; charset=utf-8", "{\"ok\":true}".into()),
        _ => HttpResponse::err(
            404,
            "Not Found",
            "text/plain; charset=utf-8",
            "not found".into(),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;
    use rusqlite::params;

    #[test]
    fn parses_http_request_and_query_params() {
        assert_eq!(
            parse_request_line("GET /api/data?range=7d HTTP/1.1\r\nHost: localhost\r\n\r\n"),
            Some(("GET", "/api/data?range=7d"))
        );
        assert_eq!(query_param("foo=1&range=30d&bar=2", "range"), Some("30d"));
        assert_eq!(query_param("range=", "range"), None);
    }

    #[test]
    fn routes_dashboard_api_inspect_and_errors() {
        let conn = Connection::open_in_memory().unwrap();
        db::init_for_test(&conn).unwrap();
        let cfg = Config::for_test();

        let ts = 1_700_000_000i64;
        conn.execute(
            "INSERT INTO samples(ts,cpu,mem_pct,swap_pct,load1,temp,net_rx,net_tx)
             VALUES (?1, 33.0, 61.0, 2.0, 1.4, 63.0, 100, 50)",
            params![ts],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO top_procs(ts,name,cpu,rss_kb) VALUES (?1,'Firefox',22.0,3000000)",
            params![ts],
        )
        .unwrap();

        let root = handle_request(&conn, &cfg, "GET", "/");
        assert_eq!(root.status, 200);
        assert!(root.body.contains("<!DOCTYPE html>"));

        let data = handle_request(&conn, &cfg, "GET", "/api/data?range=24h");
        assert_eq!(data.status, 200);
        assert!(data.body.contains("\"series\":[[1700000000"));

        let inspect = handle_request(&conn, &cfg, "GET", "/api/inspect?ts=1700000005");
        assert_eq!(inspect.status, 200);
        assert!(inspect.body.contains("Firefox"));

        let bad_inspect = handle_request(&conn, &cfg, "GET", "/api/inspect");
        assert_eq!(bad_inspect.status, 400);

        let missing = handle_request(&conn, &cfg, "GET", "/nope");
        assert_eq!(missing.status, 404);

        let post = handle_request(&conn, &cfg, "POST", "/");
        assert_eq!(post.status, 405);
    }
}
