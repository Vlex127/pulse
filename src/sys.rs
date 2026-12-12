//! Raw /proc and /sys readers. Linux only, zero dependencies.
use std::fs;
use std::path::Path;

pub struct CpuTimes {
    pub total: u64,
    pub idle: u64,
}

#[derive(Default, Debug, Clone, Copy)]
pub struct Mem {
    pub mem_pct: f64,
    pub swap_pct: f64,
    pub mem_total_kb: u64,
    pub swap_total_kb: u64,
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
    fs::read_to_string("/proc/sys/kernel/hostname")
        .or_else(|_| fs::read_to_string("/etc/hostname"))
        .map(|s| s.trim().to_string())
        .ok()
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "localhost".into())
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
    parse_meminfo(&s)
}

fn parse_meminfo(s: &str) -> Mem {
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
            (used as f64 / all as f64 * 100.0).clamp(0.0, 100.0)
        } else {
            0.0
        }
    };
    let swap_used = stotal.saturating_sub(sfree);
    Mem {
        mem_pct: pct(total.saturating_sub(avail), total),
        swap_pct: pct(swap_used, stotal),
        mem_total_kb: total,
        swap_total_kb: stotal,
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

/// Cumulative swap-in / swap-out volume (KiB) from `/proc/vmstat` (`pswpin`/`pswpout`).
pub fn read_vmstat_swap() -> Option<(u64, u64)> {
    let s = fs::read_to_string("/proc/vmstat").ok()?;
    parse_vmstat_swap(&s)
}

/// Memory Pressure Stall Information (PSI) from `/proc/pressure/memory`: `(some_avg10, full_avg10)` in %.
pub fn read_mem_psi() -> Option<(f64, f64)> {
    let s = fs::read_to_string("/proc/pressure/memory").ok()?;
    parse_mem_psi(&s)
}

fn parse_mem_psi(s: &str) -> Option<(f64, f64)> {
    let (mut some, mut full) = (None, None);
    for line in s.lines() {
        let mut parts = line.split_whitespace();
        let Some(kind) = parts.next() else {
            continue;
        };
        let avg10 = parts
            .find_map(|tok| tok.strip_prefix("avg10="))
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.0);
        match kind {
            "some" => some = avg10,
            "full" => full = avg10,
            _ => {}
        }
    }
    Some((some?, full.unwrap_or(0.0)))
}

/// Cumulative hardware thermal throttle counts `(core_sum, package_sum)` from sysfs,
/// deduplicated by physical core / package so HT siblings aren't double-counted.
pub fn read_thermal_throttle() -> Option<(u64, u64)> {
    let rd = fs::read_dir("/sys/devices/system/cpu").ok()?;
    let mut cores: std::collections::HashMap<(u32, u32), u64> = std::collections::HashMap::new();
    let mut pkgs: std::collections::HashMap<u32, u64> = std::collections::HashMap::new();
    let mut found = false;

    for e in rd.flatten() {
        let fname = e.file_name();
        let Some(name) = fname.to_str() else { continue };
        let Some(cpu_num) = name.strip_prefix("cpu").and_then(|n| n.parse::<u32>().ok()) else {
            continue;
        };
        let base = e.path();
        let tdir = base.join("thermal_throttle");
        if !tdir.exists() {
            continue;
        }
        let pkg_id = fs::read_to_string(base.join("topology/physical_package_id"))
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .unwrap_or(0);
        let core_id = fs::read_to_string(base.join("topology/core_id"))
            .ok()
            .and_then(|s| s.trim().parse::<u32>().ok())
            .unwrap_or(cpu_num);

        if let Ok(raw) = fs::read_to_string(tdir.join("core_throttle_count")) {
            if let Ok(v) = raw.trim().parse::<u64>() {
                let entry = cores.entry((pkg_id, core_id)).or_insert(0);
                *entry = (*entry).max(v);
                found = true;
            }
        }
        if let Ok(raw) = fs::read_to_string(tdir.join("package_throttle_count")) {
            if let Ok(v) = raw.trim().parse::<u64>() {
                let entry = pkgs.entry(pkg_id).or_insert(0);
                *entry = (*entry).max(v);
                found = true;
            }
        }
    }
    if !found {
        return None;
    }
    Some((cores.values().sum(), pkgs.values().sum()))
}

fn parse_vmstat_swap(s: &str) -> Option<(u64, u64)> {
    let (mut pin, mut pout) = (None, None);
    for line in s.lines() {
        let mut it = line.split_whitespace();
        let (Some(k), Some(v)) = (it.next(), it.next().and_then(|x| x.parse::<u64>().ok())) else {
            continue;
        };
        match k {
            "pswpin" => pin = Some(v.saturating_mul(4)),
            "pswpout" => pout = Some(v.saturating_mul(4)),
            _ => {}
        }
        if pin.is_some() && pout.is_some() {
            break;
        }
    }
    Some((pin?, pout?))
}

/// Proportional Set Size (KiB) from `/proc/<pid>/smaps_rollup` to avoid double-counting
/// shared libraries and IPC pages when summing multi-process app groups.
pub fn read_pss_kb(pid: u32) -> Option<u64> {
    let s = fs::read_to_string(format!("/proc/{pid}/smaps_rollup")).ok()?;
    parse_pss_kb(&s)
}

fn parse_pss_kb(s: &str) -> Option<u64> {
    for line in s.lines() {
        if let Some(rest) = line.strip_prefix("Pss:") {
            return rest.split_whitespace().next()?.parse::<u64>().ok();
        }
    }
    None
}

/// One entry per process: cumulative CPU ticks (utime+stime) and physical memory (PSS when
/// readable for processes >= 8 MiB, falling back to RSS).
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
        let raw_rss_kb = rss.saturating_mul(page_kb);
        let mem_kb = if raw_rss_kb >= 8192 {
            read_pss_kb(pid).unwrap_or(raw_rss_kb)
        } else {
            raw_rss_kb
        };
        out.push(ProcStat {
            pid,
            start_ticks,
            name,
            ticks: utime + stime,
            rss_kb: mem_kb,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_smaps_rollup_pss_and_vmstat_swap() {
        let smaps = "55b0d757a000-7ffcefe05000 ---p 00000000 00:00 0 [rollup]\n\
                     Rss:                2196 kB\n\
                     Pss:                 168 kB\n\
                     Shared_Clean:       2040 kB\n";
        assert_eq!(parse_pss_kb(smaps), Some(168));
        assert_eq!(parse_pss_kb("Rss: 2196 kB\n"), None);

        let vmstat = "nr_free_pages 12345\npswpin 100\npswpout 250\npgfault 999\n";
        assert_eq!(parse_vmstat_swap(vmstat), Some((400, 1000)));
        assert_eq!(parse_vmstat_swap("nr_free_pages 10\n"), None);

        let psi = "some avg10=12.50 avg60=4.20 avg300=1.00 total=19600\n\
                   full avg10=3.25 avg60=1.10 avg300=0.20 total=4200\n";
        assert_eq!(parse_mem_psi(psi), Some((12.5, 3.25)));
        assert_eq!(parse_mem_psi("invalid\n"), None);

        let meminfo = "MemTotal:       16219408 kB\n\
                       MemAvailable:    7439964 kB\n\
                       SwapTotal:      16615420 kB\n\
                       SwapFree:       16236188 kB\n";
        let m = parse_meminfo(meminfo);
        assert_eq!(m.mem_total_kb, 16_219_408);
        assert_eq!(m.swap_total_kb, 16_615_420);
        assert!((m.swap_pct - 2.2824).abs() < 0.01);
        assert!((m.mem_pct - 54.129).abs() < 0.01);
    }
}
