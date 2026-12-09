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
}
