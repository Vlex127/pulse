//! Collapse multi-process apps (Firefox, XFCE, Rust builds...) into one display name.
use std::collections::HashMap;

/// (lowercase prefix of /proc comm, display name). The kernel truncates comm to 15 chars,
/// so these are prefixes. Add your own rows here.
const RULES: &[(&str, &str)] = &[
    ("firefox", "Firefox"),
    ("geckomain", "Firefox"),
    ("forkserver", "Firefox"),
    ("glxtest", "Firefox"),
    ("vaapitest", "Firefox"),
    ("isolated web co", "Firefox"),
    ("isolated servic", "Firefox"),
    ("web content", "Firefox"),
    ("webextensions", "Firefox"),
    ("privileged cont", "Firefox"),
    ("rdd process", "Firefox"),
    ("socket process", "Firefox"),
    ("utility process", "Firefox"),
    ("exif extract", "Firefox"),
    ("librewolf", "LibreWolf"),
    ("zen-bin", "Zen Browser"),
    ("webkitwebproces", "WebKit"),
    ("webkitnetworkpr", "WebKit"),
    ("webkitgpup", "WebKit"),
    ("webkitstoragepr", "WebKit"),
    ("epiphany", "WebKit"),
    ("chromium", "Chromium"),
    ("chrome", "Chrome"),
    ("brave", "Brave"),
    ("vivaldi", "Vivaldi"),
    ("msedge", "Edge"),
    ("opera", "Opera"),
    ("xfce4-", "XFCE desktop"),
    ("rust-analyzer", "rust-analyzer"),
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
/// Separates browser subprocess roles (parent, renderer, extensions, gpu, utility) and preserves
/// script/project context for Node, Python, and Cargo without leaking CLI flag values or inline code.
pub fn process_identity(comm: &str, cmdline: Option<&[String]>) -> String {
    let lower = comm.to_lowercase();

    if let Some(browser_role) = classify_browser_role(&lower, cmdline) {
        return browser_role;
    }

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

fn classify_browser_role(lower: &str, cmdline: Option<&[String]>) -> Option<String> {
    // Firefox subprocess roles from kernel comm
    if lower.starts_with("firefox") || lower.starts_with("geckomain") {
        return Some("Firefox (parent)".into());
    }
    if lower.starts_with("isolated web co")
        || lower.starts_with("isolated servic")
        || lower.starts_with("web content")
    {
        return Some("Firefox (renderer)".into());
    }
    if lower.starts_with("webextensions") {
        return Some("Firefox (extensions)".into());
    }
    if lower.starts_with("privileged cont") {
        return Some("Firefox (privileged)".into());
    }
    if lower.starts_with("rdd process")
        || lower.starts_with("utility process")
        || lower.starts_with("socket process")
        || lower.starts_with("exif extract")
        || lower.starts_with("forkserver")
        || lower.starts_with("glxtest")
        || lower.starts_with("vaapitest")
    {
        return Some("Firefox (utility)".into());
    }

    // WebKit / Epiphany subprocess roles
    if lower.starts_with("epiphany") {
        return Some("WebKit (parent)".into());
    }
    if lower.starts_with("webkitwebproces") {
        return Some("WebKit (renderer)".into());
    }
    if lower.starts_with("webkitgpup") {
        return Some("WebKit (gpu)".into());
    }
    if lower.starts_with("webkitnetworkpr") || lower.starts_with("webkitstoragepr") {
        return Some("WebKit (utility)".into());
    }

    // Chromium-family subprocess roles from --type= flag
    let chromium_family = if lower.starts_with("chromium") {
        Some("Chromium")
    } else if lower.starts_with("chrome") {
        Some("Chrome")
    } else if lower.starts_with("brave") {
        Some("Brave")
    } else if lower.starts_with("vivaldi") {
        Some("Vivaldi")
    } else if lower.starts_with("msedge") {
        Some("Edge")
    } else if lower.starts_with("opera") {
        Some("Opera")
    } else {
        None
    };
    if let Some(brand) = chromium_family {
        if let Some(args) = cmdline {
            let mut is_ext = false;
            let mut proc_type: Option<&str> = None;
            for a in args {
                if a == "--extension-process" {
                    is_ext = true;
                } else if let Some(t) = a.strip_prefix("--type=") {
                    proc_type = Some(t);
                }
            }
            if is_ext {
                return Some(format!("{brand} (extensions)"));
            }
            let role = match proc_type {
                Some("renderer") => "renderer",
                Some("gpu-process") => "gpu",
                Some("utility") | Some("zygote") | Some("broker") | Some("crashpad-handler") => {
                    "utility"
                }
                Some(other) => return Some(format!("{brand} ({})", sanitize_label(other, 20))),
                None => "parent",
            };
            return Some(format!("{brand} ({role})"));
        }
        return Some(format!("{brand} (parent)"));
    }

    None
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
        assert_eq!(canonical("GeckoMain"), "Firefox");
        assert_eq!(canonical("WebKitWebProces"), "WebKit");
        assert_eq!(canonical("WebKitNetworkPr"), "WebKit");
        assert_eq!(canonical("rust-analyzer-p"), "rust-analyzer");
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

    #[test]
    fn browser_subprocess_roles() {
        assert_eq!(process_identity("firefox-esr", None), "Firefox (parent)");
        assert_eq!(process_identity("Isolated Web Co", None), "Firefox (renderer)");
        assert_eq!(process_identity("WebExtensions", None), "Firefox (extensions)");
        assert_eq!(process_identity("Utility Process", None), "Firefox (utility)");
        assert_eq!(process_identity("WebKitWebProces", None), "WebKit (renderer)");
        assert_eq!(process_identity("WebKitNetworkPr", None), "WebKit (utility)");

        let cr_rend = vec!["chromium".into(), "--type=renderer".into()];
        assert_eq!(process_identity("chromium", Some(&cr_rend)), "Chromium (renderer)");
        let cr_ext = vec!["chrome".into(), "--type=renderer".into(), "--extension-process".into()];
        assert_eq!(process_identity("chrome", Some(&cr_ext)), "Chrome (extensions)");
        let cr_parent = vec!["brave".into(), "https://example.com".into()];
        assert_eq!(process_identity("brave", Some(&cr_parent)), "Brave (parent)");
    }
}
