use std::env;
use std::path::PathBuf;

#[derive(Clone, Debug)]
pub struct Config {
    pub db_path: PathBuf,
    pub sample_secs: u64,
    pub retention_days: i64,
    pub summary_retention_days: i64,
    pub cpu_spike: f64,
    pub mem_spike: f64,
    pub temp_spike: f64,
    pub data_alert_gb: f64,
    pub proc_min_life_secs: u64,
    pub proc_rss_mb: u64,
    pub proc_cpu_pct: f64,
    pub proc_growth_mb: u64,
    pub proc_growth_pct: f64,
    pub dashboard_addr: String,
    pub smtp_host: String,
    pub smtp_pass: Option<String>,
    pub mail_from: Option<String>,
    pub mail_to: Option<String>,
    pub smtp_user: Option<String>,
}

fn var(k: &str) -> Option<String> {
    env::var(k)
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn num<T: std::str::FromStr>(k: &str, default: T) -> T {
    var(k).and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn is_root() -> bool {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|line| line.starts_with("Uid:"))
                .and_then(|line| line.split_whitespace().nth(1))
                .map(|uid| uid == "0")
        })
        .unwrap_or(false)
}

fn load_root_env() {
    if !is_root() {
        return;
    }
    let Ok(text) = std::fs::read_to_string("/etc/pulse/pulse.env") else {
        return;
    };
    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line).trim();
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        let key = key.trim();
        if key.is_empty() || env::var_os(key).is_some() {
            continue;
        }
        let value = value.trim().trim_matches('"').trim_matches('\'').to_string();
        env::set_var(key, value);
    }
}

fn default_db() -> PathBuf {
    let service = PathBuf::from("/var/lib/pulse/pulse.db");
    if service.exists() {
        service
    } else {
        PathBuf::from("pulse.db")
    }
}

impl Config {
    pub fn from_env() -> Self {
        load_root_env();
        let smtp_user = var("SMTP_USER");
        Config {
            db_path: var("PULSE_DB").map(PathBuf::from).unwrap_or_else(default_db),
            sample_secs: num("SAMPLE_SECS", 10u64).max(1),
            retention_days: num("RETENTION_DAYS", 30i64),
            summary_retention_days: num("SUMMARY_RETENTION_DAYS", 365i64),
            cpu_spike: num("CPU_SPIKE", 90.0f64),
            mem_spike: num("MEM_SPIKE", 90.0f64),
            temp_spike: num("TEMP_SPIKE", 85.0f64),
            data_alert_gb: num("DATA_ALERT_GB", 5.0f64),
            proc_min_life_secs: num("PROC_MIN_LIFE_SECS", 60u64),
            proc_rss_mb: num("PROC_RSS_MB", 256u64),
            proc_cpu_pct: num("PROC_CPU_PCT", 35.0f64),
            proc_growth_mb: num("PROC_GROWTH_MB", 256u64),
            proc_growth_pct: num("PROC_GROWTH_PCT", 50.0f64),
            dashboard_addr: var("DASHBOARD_ADDR").unwrap_or_else(|| "127.0.0.1:8080".into()),
            smtp_host: var("SMTP_HOST").unwrap_or_else(|| "smtp.gmail.com".into()),
            smtp_pass: var("SMTP_PASS"),
            mail_from: var("MAIL_FROM").or_else(|| smtp_user.clone()),
            mail_to: var("MAIL_TO").or_else(|| smtp_user.clone()),
            smtp_user,
        }
    }

    pub fn mail_ready(&self) -> bool {
        self.smtp_user.is_some() && self.smtp_pass.is_some() && self.mail_to.is_some()
    }

    #[cfg(test)]
    pub fn for_test() -> Self {
        Config {
            db_path: PathBuf::from(":memory:"),
            sample_secs: 10,
            retention_days: 30,
            summary_retention_days: 365,
            cpu_spike: 90.0,
            mem_spike: 90.0,
            temp_spike: 85.0,
            data_alert_gb: 5.0,
            proc_min_life_secs: 60,
            proc_rss_mb: 256,
            proc_cpu_pct: 35.0,
            proc_growth_mb: 256,
            proc_growth_pct: 50.0,
            dashboard_addr: "127.0.0.1:8080".into(),
            smtp_host: "smtp.gmail.com".into(),
            smtp_pass: None,
            mail_from: None,
            mail_to: None,
            smtp_user: None,
        }
    }
}
