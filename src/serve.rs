//! Optional localhost-only HTTP server (`pulse serve`) using `std::net::TcpListener`.
use crate::{config::Config, dashboard, db};
use rusqlite::{Connection, OpenFlags};
use std::io::{Read, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

const MAX_CONCURRENT_CONNS: usize = 16;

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
            "HTTP/1.1 {} {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nCache-Control: no-store\r\nX-Content-Type-Options: nosniff\r\nX-Frame-Options: DENY\r\nReferrer-Policy: no-referrer\r\nConnection: close\r\n\r\n{}",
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
    let socket_addr = parse_loopback_addr(&addr)?;
    let listener =
        TcpListener::bind(socket_addr).map_err(|e| format!("failed to bind {socket_addr}: {e}"))?;
    listener
        .set_nonblocking(true)
        .map_err(|e| format!("failed to configure listener: {e}"))?;

    eprintln!(
        "[pulse] serving dashboard on http://{socket_addr} (db: {}, Ctrl-C to stop)",
        cfg.db_path.display()
    );

    let active = Arc::new(AtomicUsize::new(0));
    while running.load(Ordering::SeqCst) {
        match listener.accept() {
            Ok((mut stream, _peer)) => {
                if active.load(Ordering::SeqCst) >= MAX_CONCURRENT_CONNS {
                    let resp = HttpResponse::err(
                        503,
                        "Service Unavailable",
                        "text/plain; charset=utf-8",
                        "too many concurrent connections".into(),
                    );
                    let _ = stream.write_all(&resp.to_bytes());
                    continue;
                }
                active.fetch_add(1, Ordering::SeqCst);
                let active_c = active.clone();
                let cfg_c = cfg.clone();
                thread::spawn(move || {
                    struct Guard(Arc<AtomicUsize>);
                    impl Drop for Guard {
                        fn drop(&mut self) {
                            self.0.fetch_sub(1, Ordering::SeqCst);
                        }
                    }
                    let _guard = Guard(active_c);
                    let _ = handle_connection(&mut stream, &cfg_c);
                });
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
        Some((method, target)) => {
            if let Err(msg) = validate_loopback_headers(&req) {
                HttpResponse::err(403, "Forbidden", "text/plain; charset=utf-8", msg)
            } else {
                match open_ro(cfg) {
                    Ok(conn) => handle_request(&conn, cfg, method, target),
                    Err(e) => HttpResponse::err(
                        500,
                        "Internal Server Error",
                        "text/plain; charset=utf-8",
                        format!("database error: {e}"),
                    ),
                }
            }
        }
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

fn is_loopback_host(host: &str) -> bool {
    let h = host.trim().to_ascii_lowercase();
    if let Some(rest) = h.strip_prefix('[') {
        let Some((ip, tail)) = rest.split_once(']') else {
            return false;
        };
        if !(tail.is_empty() || tail.starts_with(':')) {
            return false;
        }
        return ip.parse::<std::net::IpAddr>().is_ok_and(|addr| addr.is_loopback());
    }
    let name = match h.rsplit_once(':') {
        Some((n, port)) if port.chars().all(|c| c.is_ascii_digit()) => n,
        _ => h.as_str(),
    };
    name == "localhost"
        || name
            .parse::<std::net::IpAddr>()
            .is_ok_and(|addr| addr.is_loopback())
}

fn validate_loopback_headers(req: &str) -> Result<(), String> {
    for line in req.lines().skip(1) {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            break;
        }
        let Some((name, val)) = line.split_once(':') else {
            continue;
        };
        if name.eq_ignore_ascii_case("host") && !is_loopback_host(val) {
            return Err("forbidden host header".into());
        }
        if name.eq_ignore_ascii_case("origin") {
            let trimmed = val.trim();
            let origin_host = trimmed
                .strip_prefix("http://")
                .or_else(|| trimmed.strip_prefix("https://"))
                .unwrap_or(trimmed);
            let origin_host = origin_host.split('/').next().unwrap_or(origin_host);
            if !is_loopback_host(origin_host) {
                return Err("forbidden cross-origin request".into());
            }
        }
    }
    Ok(())
}

fn parse_loopback_addr(addr: &str) -> Result<SocketAddr, String> {
    let socket_addr: SocketAddr = addr.parse().map_err(|_| {
        format!(
            "invalid bind address {addr:?}; use a loopback IP such as 127.0.0.1:8080 or [::1]:8080"
        )
    })?;
    if !socket_addr.ip().is_loopback() {
        return Err(format!(
            "refusing non-loopback bind address {addr:?}; pulse serve exposes private monitoring data and only supports 127.0.0.1 or [::1]"
        ));
    }
    Ok(socket_addr)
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
                Ok(None) => match dashboard::empty_payload_json(conn, cfg, range) {
                    Ok(json) => HttpResponse::ok("application/json; charset=utf-8", json),
                    Err(e) => HttpResponse::err(
                        400,
                        "Bad Request",
                        "application/json; charset=utf-8",
                        format!("{{\"error\":{}}}", dashboard::json_escape(&e)),
                    ),
                },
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
        "/api/proc" => {
            let Some(raw_name) = query_param(query, "name") else {
                return HttpResponse::err(
                    400,
                    "Bad Request",
                    "application/json; charset=utf-8",
                    "{\"error\":\"missing name\"}".into(),
                );
            };
            let name = percent_decode(raw_name);
            let range = query_param(query, "range").unwrap_or("24h");
            match dashboard::build_proc_history_json(conn, cfg, &name, range) {
                Ok(json) => HttpResponse::ok("application/json; charset=utf-8", json),
                Err(e) => HttpResponse::err(
                    400,
                    "Bad Request",
                    "application/json; charset=utf-8",
                    format!("{{\"error\":{}}}", dashboard::json_escape(&e)),
                ),
            }
        }
        "/favicon.ico" => HttpResponse::err(204, "No Content", "image/x-icon", String::new()),
        "/health" => HttpResponse::ok("application/json; charset=utf-8", "{\"ok\":true}".into()),
        _ => HttpResponse::err(
            404,
            "Not Found",
            "text/plain; charset=utf-8",
            "not found".into(),
        ),
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(hex) = std::str::from_utf8(&bytes[i + 1..i + 3]) {
                if let Ok(val) = u8::from_str_radix(hex, 16) {
                    out.push(val);
                    i += 3;
                    continue;
                }
            }
        } else if bytes[i] == b'+' {
            out.push(b' ');
            i += 1;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db;
    use rusqlite::params;

    #[test]
    fn serve_only_accepts_loopback_socket_addresses() {
        assert_eq!(
            parse_loopback_addr("127.0.0.1:8080").unwrap(),
            "127.0.0.1:8080".parse().unwrap()
        );
        assert_eq!(
            parse_loopback_addr("[::1]:8080").unwrap(),
            "[::1]:8080".parse().unwrap()
        );
        assert!(parse_loopback_addr("0.0.0.0:8080").is_err());
        assert!(parse_loopback_addr("192.168.1.2:8080").is_err());
        assert!(parse_loopback_addr("localhost:8080").is_err());
    }

    #[test]
    fn rejects_non_loopback_host_and_origin_headers() {
        assert!(validate_loopback_headers("GET / HTTP/1.1\r\nHost: 127.0.0.1:8080\r\n\r\n").is_ok());
        assert!(validate_loopback_headers("GET / HTTP/1.1\r\nHost: [::1]:8080\r\n\r\n").is_ok());
        assert!(validate_loopback_headers("GET / HTTP/1.1\r\nHost: localhost:8080\r\n\r\n").is_ok());
        assert!(validate_loopback_headers("GET / HTTP/1.1\r\nHost: evil.example:8080\r\n\r\n").is_err());
        assert!(validate_loopback_headers(
            "GET /api/data HTTP/1.1\r\nHost: 127.0.0.1:8080\r\nOrigin: https://evil.example\r\n\r\n"
        )
        .is_err());
        assert!(validate_loopback_headers(
            "GET /api/data HTTP/1.1\r\nHost: 127.0.0.1:8080\r\nOrigin: http://127.0.0.1:8080\r\n\r\n"
        )
        .is_ok());
    }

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

        let proc_hist = handle_request(&conn, &cfg, "GET", "/api/proc?name=Firefox&range=24h");
        assert_eq!(proc_hist.status, 200);
        assert!(proc_hist.body.contains("\"name\":\"Firefox\""));
        assert!(proc_hist.body.contains("2929"));

        let bad_inspect = handle_request(&conn, &cfg, "GET", "/api/inspect");
        assert_eq!(bad_inspect.status, 400);

        let missing = handle_request(&conn, &cfg, "GET", "/nope");
        assert_eq!(missing.status, 404);

        let fav = handle_request(&conn, &cfg, "GET", "/favicon.ico");
        assert_eq!(fav.status, 204);

        let empty_day = handle_request(&conn, &cfg, "GET", "/api/data?range=2020-01-01");
        assert_eq!(empty_day.status, 200);
        assert!(empty_day.body.contains("\"start_ts\":"));
        assert!(empty_day.body.contains("\"bucket_secs\":"));

        let post = handle_request(&conn, &cfg, "POST", "/");
        assert_eq!(post.status, 405);
    }
}
