//! Raw /proc and /sys readers. Linux only, zero dependencies.
use std::fs;
use std::path::Path;

pub struct CpuTimes {
    pub total: u64,
    pub idle: u64,
}

#[derive(Default)]
pub struct Mem {
    pub mem_pct: f64,
    pub swap_pct: f64,
}

pub struct ProcStat {
    pub pid: u32,
    pub start_ticks: u64,
    pub name: String,
    pub ticks: u64,
    pub rss_kb: u64,
}

pub fn boot_id() -> String {
    fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map(|s| s.trim().to_string())
        .unwrap_or_default()
}

/// Seconds elapsed since kernel boot (CLOCK_BOOTTIME, includes suspend time).
pub fn read_uptime_secs() -> Option<u64> {
    let s = fs::read_to_string("/proc/uptime").ok()?;
    let secs: f64 = s.split_whitespace().next()?.parse().ok()?;
    if secs.is_finite() && secs >= 0.0 {
        Some(secs as u64)
    } else {
        None
    }
}

/// Read null-separated arguments from `/proc/<pid>/cmdline`.
pub fn read_cmdline(pid: u32) -> Option<Vec<String>> {
    let bytes = fs::read(format!("/proc/{pid}/cmdline")).ok()?;
    if bytes.is_empty() {
        return None;
    }
    let args: Vec<String> = bytes
        .split(|&b| b == 0)
        .filter(|s| !s.is_empty())
        .map(|s| String::from_utf8_lossy(s).into_owned())
        .collect();
    if args.is_empty() {
        None
    } else {
        Some(args)
    }
}

pub fn hostname() -> String {
    fs::read_to_string("/etc/hostname")
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "kali".into())
}

pub fn read_cpu_times() -> Option<CpuTimes> {
    let s = fs::read_to_string("/proc/stat").ok()?;
    let line = s.lines().next()?;
    let v: Vec<u64> = line
        .split_whitespace()
        .skip(1)
        .filter_map(|x| x.parse().ok())
        .collect();
    if v.len() < 5 {
        return None;
    }
    // user nice system idle iowait irq softirq steal
    let idle = v[3] + v[4];
    let total: u64 = v.iter().take(8).sum();
    Some(CpuTimes { total, idle })
}

pub fn read_mem() -> Mem {
    let Ok(s) = fs::read_to_string("/proc/meminfo") else {
        return Mem::default();
    };
    let (mut total, mut avail, mut stotal, mut sfree) = (0u64, 0u64, 0u64, 0u64);
    for l in s.lines() {
        let mut it = l.split_whitespace();
        let (Some(k), Some(v)) = (it.next(), it.next().and_then(|x| x.parse::<u64>().ok())) else {
            continue;
        };
        match k {
            "MemTotal:" => total = v,
            "MemAvailable:" => avail = v,
            "SwapTotal:" => stotal = v,
            "SwapFree:" => sfree = v,
            _ => {}
        }
    }
    let pct = |used: u64, all: u64| {
        if all > 0 {
            used as f64 / all as f64 * 100.0
        } else {
            0.0
        }
    };
    Mem {
        mem_pct: pct(total.saturating_sub(avail), total),
        swap_pct: pct(stotal.saturating_sub(sfree), stotal),
    }
}

pub fn read_load1() -> f64 {
    fs::read_to_string("/proc/loadavg")
        .ok()
        .and_then(|s| s.split_whitespace().next().and_then(|x| x.parse().ok()))
        .unwrap_or(0.0)
}

/// Cumulative rx/tx bytes across all non-loopback interfaces.
pub fn read_net() -> (u64, u64) {
    let (mut rx, mut tx) = (0u64, 0u64);
    if let Ok(s) = fs::read_to_string("/proc/net/dev") {
        for line in s.lines().skip(2) {
            let Some((iface, rest)) = line.split_once(':') else {
                continue;
            };
            if iface.trim() == "lo" {
                continue;
            }
            let f: Vec<&str> = rest.split_whitespace().collect();
            if f.len() >= 9 {
                rx += f[0].parse::<u64>().unwrap_or(0);
                tx += f[8].parse::<u64>().unwrap_or(0);
            }
        }
    }
    (rx, tx)
}

fn millic(path: &Path) -> Option<f64> {
    let v: f64 = fs::read_to_string(path).ok()?.trim().parse().ok()?;
    let c = v / 1000.0;
    if c > 0.0 && c < 150.0 {
        Some(c)
    } else {
        None
    }
}

/// Hottest temperature (°C) across thermal zones and hwmon sensors.
pub fn read_temp() -> Option<f64> {
    let mut best: Option<f64> = None;
    let mut push = |c: Option<f64>| {
        if let Some(c) = c {
            best = Some(best.map_or(c, |b| b.max(c)));
        }
    };
    if let Ok(rd) = fs::read_dir("/sys/class/thermal") {
        for e in rd.flatten() {
            if e.file_name().to_string_lossy().starts_with("thermal_zone") {
                push(millic(&e.path().join("temp")));
            }
        }
    }
    if let Ok(rd) = fs::read_dir("/sys/class/hwmon") {
        for e in rd.flatten() {
            if let Ok(inner) = fs::read_dir(e.path()) {
                for f in inner.flatten() {
                    let n = f.file_name().to_string_lossy().to_string();
                    if n.starts_with("temp") && n.ends_with("_input") {
                        push(millic(&f.path()));
                    }
                }
            }
        }
    }
    best
}

/// One entry per process: cumulative CPU ticks (utime+stime) and RSS.
pub fn read_procs() -> Vec<ProcStat> {
    let mut out = Vec::new();
    let Ok(rd) = fs::read_dir("/proc") else {
        return out;
    };
    let page_kb = 4; // 4 KiB pages (x86_64)
    for e in rd.flatten() {
        let fname = e.file_name();
        let Some(pid) = fname.to_str().and_then(|s| s.parse::<u32>().ok()) else {
            continue;
        };
        let Ok(s) = fs::read_to_string(format!("/proc/{pid}/stat")) else {
            continue;
        };
        // comm is in parens and may itself contain spaces/parens
        let (Some(l), Some(r)) = (s.find('('), s.rfind(')')) else {
            continue;
        };
        let name = s[l + 1..r].to_string();
        let f: Vec<&str> = s[r + 1..].split_whitespace().collect();
        if f.len() < 22 {
            continue;
        }
        // f[0] = field 3 (state) -> utime=f[11], stime=f[12], starttime=f[19], rss=f[21]
        let utime: u64 = f[11].parse().unwrap_or(0);
        let stime: u64 = f[12].parse().unwrap_or(0);
        let start_ticks: u64 = f[19].parse().unwrap_or(0);
        let rss: u64 = f[21].parse().unwrap_or(0);
        out.push(ProcStat {
            pid,
            start_ticks,
            name,
            ticks: utime + stime,
            rss_kb: rss * page_kb,
        });
    }
    out
}
