//! Collapse multi-process apps (Firefox, XFCE, Rust builds...) into one display name.
use std::collections::HashMap;

/// (lowercase prefix of /proc comm, display name). The kernel truncates comm to 15 chars,
/// so these are prefixes. Add your own rows here.
const RULES: &[(&str, &str)] = &[
    ("firefox", "Firefox"),
    ("isolated web co", "Firefox"),
    ("isolated servic", "Firefox"),
    ("web content", "Firefox"),
    ("webextensions", "Firefox"),
    ("privileged cont", "Firefox"),
    ("rdd process", "Firefox"),
    ("socket process", "Firefox"),
    ("utility process", "Firefox"),
    ("exif extract", "Firefox"),
    ("chromium", "Chromium"),
    ("chrome", "Chrome"),
    ("brave", "Brave"),
    ("xfce4-", "XFCE desktop"),
    ("rustc", "Rust toolchain"),
    ("cargo", "Rust toolchain"),
    ("rust-lld", "Rust toolchain"),
    ("node", "Node"),
    ("nodejs", "Node"),
    ("python", "Python"),
];

/// Map a raw process name to its app name. Unknown names pass through unchanged.
pub fn canonical(comm: &str) -> String {
    let c = comm.to_lowercase();
    for (prefix, label) in RULES {
        if c.starts_with(prefix) {
            return (*label).to_string();
        }
    }
    comm.to_string()
}

/// Extract a compact, safe individual process identity from `comm` and optional `/proc/<pid>/cmdline`.
/// Preserves script/project context for Node, Python, and Cargo without leaking CLI flag values or inline code.
pub fn process_identity(comm: &str, cmdline: Option<&[String]>) -> String {
    let lower = comm.to_lowercase();
    let Some(args) = cmdline.filter(|a| !a.is_empty()) else {
        return comm.to_string();
    };

    if lower == "node" || lower == "nodejs" {
        if let Some(target) = extract_node_target(&args[1..]) {
            return format!("{comm} ({target})");
        }
    } else if lower.starts_with("python") {
        if let Some(target) = extract_python_target(&args[1..]) {
            return format!("{comm} ({target})");
        }
    } else if lower == "cargo" {
        if let Some(sub) = args[1..].iter().find(|a| !a.starts_with('-')) {
            return format!("cargo {}", sanitize_label(sub, 32));
        }
    }
    comm.to_string()
}

fn extract_node_target(args: &[String]) -> Option<String> {
    let mut skip_next = false;
    for arg in args {
        if skip_next {
            skip_next = false;
            continue;
        }
        if arg == "--" {
            continue;
        }
        if matches!(
            arg.as_str(),
            "-e" | "--eval" | "-p" | "--print" | "-c" | "--check" | "--input-type"
        ) {
            return None; // avoid capturing inline scripts or flag arguments
        }
        if matches!(arg.as_str(), "-r" | "--require" | "--import" | "--loader" | "--env-file") {
            skip_next = true;
            continue;
        }
        if arg.starts_with('-') {
            continue;
        }
        return Some(compact_script_path(arg));
    }
    None
}

fn extract_python_target(args: &[String]) -> Option<String> {
    let mut iter = args.iter();
    while let Some(arg) = iter.next() {
        if arg == "-c" {
            return None; // inline script
        }
        if arg == "-m" {
            let module = iter.next()?;
            return Some(format!("-m {}", sanitize_label(module, 40)));
        }
        if arg == "-W" || arg == "-X" || arg == "--check-hash-based-pycs" {
            let _ = iter.next();
            continue;
        }
        if arg.starts_with('-') {
            continue;
        }
        return Some(compact_script_path(arg));
    }
    None
}

fn compact_script_path(raw: &str) -> String {
    let parts: Vec<&str> = raw.split('/').filter(|p| !p.is_empty() && *p != ".").collect();
    let label = if let Some(bin_idx) = parts.windows(2).position(|w| w == ["node_modules", ".bin"]) {
        let tool = parts.get(bin_idx + 2).copied().unwrap_or("bin");
        if bin_idx > 0 {
            format!("{}/{tool}", parts[bin_idx - 1])
        } else {
            tool.to_string()
        }
    } else if parts.len() >= 2 {
        format!("{}/{}", parts[parts.len() - 2], parts[parts.len() - 1])
    } else if let Some(last) = parts.last() {
        (*last).to_string()
    } else {
        raw.to_string()
    };
    sanitize_label(&label, 48)
}

fn sanitize_label(s: &str, max_chars: usize) -> String {
    let clean: String = s
        .chars()
        .filter(|c| !c.is_control())
        .take(max_chars)
        .collect();
    clean
}

/// Re-group (name, cpu_sum, rss_kb) rows by canonical name. Works on old DB rows too,
/// so history recorded before grouping existed still merges correctly in reports.
/// RSS is summed per group (peaks of different members may not coincide, so slight overestimate).
pub fn merge(rows: Vec<(String, f64, i64)>) -> Vec<(String, f64, i64)> {
    let mut m: HashMap<String, (f64, i64)> = HashMap::new();
    for (name, cpu, rss) in rows {
        let e = m.entry(canonical(&name)).or_insert((0.0, 0));
        e.0 += cpu;
        e.1 += rss;
    }
    m.into_iter().map(|(n, (c, r))| (n, c, r)).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn firefox_family() {
        assert_eq!(canonical("Isolated Web Co"), "Firefox");
        assert_eq!(canonical("firefox-esr"), "Firefox");
        assert_eq!(canonical("Web Content"), "Firefox");
    }

    #[test]
    fn passthrough_and_idempotent() {
        assert_eq!(canonical("opencode"), "opencode");
        assert_eq!(canonical(&canonical("rustc")), "Rust toolchain");
    }

    #[test]
    fn merge_sums() {
        let r = merge(vec![
            ("Isolated Web Co".into(), 10.0, 100),
            ("firefox-esr".into(), 5.0, 50),
            ("opencode".into(), 7.0, 70),
        ]);
        let ff = r.iter().find(|x| x.0 == "Firefox").unwrap();
        assert_eq!((ff.1, ff.2), (15.0, 150));
        assert_eq!(r.len(), 2);
    }

    #[test]
    fn node_and_python_identity() {
        let node_cmd = vec![
            "/usr/bin/node".into(),
            "--max-old-space-size=4096".into(),
            "/home/kali/projects/my-api/server.js".into(),
            "--port".into(),
            "3000".into(),
        ];
        assert_eq!(
            process_identity("node", Some(&node_cmd)),
            "node (my-api/server.js)"
        );

        let vite_cmd = vec![
            "node".into(),
            "/home/kali/apps/frontend/node_modules/.bin/vite".into(),
        ];
        assert_eq!(
            process_identity("node", Some(&vite_cmd)),
            "node (frontend/vite)"
        );

        let py_mod = vec!["python3".into(), "-u".into(), "-m".into(), "http.server".into()];
        assert_eq!(
            process_identity("python3", Some(&py_mod)),
            "python3 (-m http.server)"
        );

        let py_inline = vec!["python3".into(), "-c".into(), "print('secret')".into()];
        assert_eq!(process_identity("python3", Some(&py_inline)), "python3");
        assert_eq!(canonical("node"), "Node");
        assert_eq!(canonical("python3.12"), "Python");
    }
}
