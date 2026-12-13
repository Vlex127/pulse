# pulse

A single-binary Linux system monitor written in Rust. Samples hardware and process telemetry into SQLite every 10 seconds, detects crashes, anomalies, and memory leaks, renders self-contained interactive HTML dashboards, and emails daily/weekly/monthly reports.

![Rust](https://img.shields.io/badge/Rust-2021-orange?style=flat-square)
![Platform](https://img.shields.io/badge/Platform-Linux-blue?style=flat-square)
![Storage](https://img.shields.io/badge/Storage-SQLite%20WAL-003B57?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)

![Pulse interactive dashboard overview](docs/dashboard-overview.png)

<details>
<summary>Preview daily email report</summary>

![Sample daily email report](docs/sample-report.png)

</details>

## Highlights

- **Accurate Linux telemetry (10s sampling):** tracks CPU, RAM, occupied swap, `/proc/vmstat` swap-in/swap-out I/O, `/proc/pressure/memory` PSI (`some` and `full`), CPU thermal throttling counters, load average, temperatures, and network traffic in SQLite WAL mode.
- **PSS process attribution:** reads `/proc/<pid>/smaps_rollup` PSS (falling back to RSS) so shared libraries across browser tabs and Node workers are not double-counted.
- **Process lifecycle, grouping & leak detection:** tracks `(boot_id, pid, start_ticks)` identity across `start`, `growth`, `leak`, and `stop` events, separates browser subprocess roles (Firefox, WebKit, Chromium), preserves Node/Python/Cargo script context, and flags monotonic memory growth that fails to release.
- **Suspend- & crash-aware history:** breaks timelines across missing intervals, splits time windows into monitored, suspended, shutdown, failure, and unknown time, distinguishes boot span from awake uptime, and logs `daemon_crash` / `system_crash` incidents with `journalctl` context.
- **Baseline anomalies & investigation timeline:** rolling median + MAD baselines (coverage-aware) spot sustained deviations and generate `Before / During / Suspected contributors / After / Confidence` incident summaries.
- **Offline HTML dashboard & optional local UI:** export a standalone HTML file (`pulse dashboard`) or browse live on loopback (`pulse serve` on `127.0.0.1` / `[::1]` only) with zero web framework dependencies.
- **Offline-first email reports:** queues daily, weekly, monthly, and data-threshold HTML reports while offline and flushes with backoff once connectivity returns.

## Quick start (local, no systemd or email)

```bash
cargo build --release

# Start sampling into a local SQLite database (Ctrl-C to stop)
PULSE_DB=./pulse.db ./target/release/pulse run

# Inspect status, export reports, or open the interactive dashboard
PULSE_DB=./pulse.db ./target/release/pulse status
PULSE_DB=./pulse.db ./target/release/pulse dashboard 24h > dash.html
PULSE_DB=./pulse.db ./target/release/pulse serve                 # http://127.0.0.1:8080
PULSE_DB=./pulse.db ./target/release/pulse report > today.html
PULSE_DB=./pulse.db ./target/release/pulse weekly-report 2026-W48
PULSE_DB=./pulse.db ./target/release/pulse monthly-report 2026-11
```

Set `PULSE_DB` explicitly to keep local experiments separate from an installed service database.

## Install as a systemd service

```bash
./deploy/install.sh              # builds, installs, enables, and restarts pulse
sudo nano /etc/pulse/pulse.env   # optional: configure SMTP credentials
sudo systemctl restart pulse     # apply env changes
sudo /usr/local/bin/pulse test-mail
journalctl -u pulse -f
```

Re-running `./deploy/install.sh` safely upgrades an active installation.

| Path | Purpose |
| --- | --- |
| `/usr/local/bin/pulse` | compiled binary |
| `/etc/pulse/pulse.env` | SMTP and tuning settings (root-only) |
| `/var/lib/pulse/pulse.db` | service SQLite database |
| `/etc/systemd/system/pulse.service` | systemd unit |

Without `PULSE_DB`, `pulse` opens `/var/lib/pulse/pulse.db` when present (falling back to read-only for non-root CLI queries) and `./pulse.db` otherwise. When run as root, it automatically loads `/etc/pulse/pulse.env` (use the full path `/usr/local/bin/pulse` under `sudo`).

## Commands

| Command | Description |
| --- | --- |
| `pulse run` | Run collector + reporter loop (used by systemd) |
| `pulse status` | Show DB stats, boot state, queue depth, today's traffic, and SMTP status |
| `pulse dashboard [RANGE]` | Export standalone interactive HTML (`24h\|7d\|30d\|90d\|all\|YYYY-MM-DD`) |
| `pulse serve [ADDR]` | Serve read-only interactive UI on a loopback address (`127.0.0.1:PORT` or `[::1]:PORT`) |
| `pulse report [YYYY-MM-DD]` | Print a day's HTML report to stdout |
| `pulse weekly-report [YYYY-Www]` | Print a week's intelligence HTML report to stdout |
| `pulse monthly-report [YYYY-MM]` | Print a month's summary HTML report to stdout |
| `pulse test-mail` | Send a test email using the active SMTP settings |

## Configuration

All settings are environment variables (read from `/etc/pulse/pulse.env` for the systemd service, or your shell for local runs).

<details>
<summary>All environment variables</summary>

| Variable | Default | Meaning |
| --- | --- | --- |
| `PULSE_DB` | service DB if present, else `pulse.db` | SQLite database path |
| `SAMPLE_SECS` | `10` | Sampling interval in seconds |
| `RETENTION_DAYS` | `30` | Raw `samples` / `top_procs` retention |
| `SUMMARY_RETENTION_DAYS` | `365` | `daily_summary` / `app_daily` retention (`0` = forever) |
| `CPU_SPIKE` | `90` | CPU % threshold for spike capture |
| `MEM_SPIKE` | `90` | RAM % threshold for spike capture |
| `TEMP_SPIKE` | `85` | Temperature °C threshold for spike capture |
| `DATA_ALERT_GB` | `5` | Daily down+up traffic alert threshold (`0` disables) |
| `PROC_MIN_LIFE_SECS` | `60` | Minimum lifetime before non-memory-heavy process start logs |
| `PROC_RSS_MB` | `256` | Memory threshold (MB) for process lifecycle tracking |
| `PROC_CPU_PCT` | `35` | CPU % threshold for process lifecycle tracking |
| `PROC_GROWTH_MB` | `256` | Minimum memory jump (MB) for growth events |
| `PROC_GROWTH_PCT` | `50` | Minimum relative memory jump (%) for growth events |
| `DASHBOARD_ADDR` | `127.0.0.1:8080` | Loopback address for `pulse serve` (`127.0.0.1:PORT` or `[::1]:PORT` only) |
| `SMTP_HOST` | `smtp.gmail.com` | SMTP relay host |
| `SMTP_USER` | — | SMTP username (and default sender/recipient) |
| `SMTP_PASS` | — | SMTP password (for Gmail, use an App Password) |
| `MAIL_FROM` | `SMTP_USER` | Sender address |
| `MAIL_TO` | `SMTP_USER` | Recipient address |

</details>

## Architecture

| Module | Role |
| --- | --- |
| `src/sys.rs` | `/proc` and `/sys` readers (PSS via `smaps_rollup`, `vmstat`, PSI, throttling, net, sensors) |
| `src/collector.rs` | 10s sampling loop, process lifecycle & leak detector, suspend/stall detection, MAD anomalies |
| `src/db.rs` | Versioned SQLite migrations (`user_version`), WAL setup, daily rollups, retention pruning |
| `src/baseline.rs` | Coverage-aware 7-day baselines and rolling median/MAD statistics |
| `src/group.rs` | Canonical app groups, browser role classification, and Node/Python/Cargo identity |
| `src/crash.rs` | Boot history, clean shutdown reconciliation, daemon failure, and crash detection |
| `src/dashboard.rs` | Standalone offline HTML/Canvas dashboard, timelines, and JSON snapshot builder |
| `src/serve.rs` | Hardened loopback-only HTTP server (`std::net::TcpListener`, no web framework) |
| `src/report.rs` | Daily/weekly/monthly reports, incident timelines, outbox queue, and retry sender |
| `src/mailer.rs` | SMTP delivery via `lettre` |
| `src/style.rs` | Inline HTML styles for email clients |
| `deploy/` | Systemd unit, env template, and installer script |

## Troubleshooting

- **OpenSSL build error:** `lettre` uses native TLS. Install headers with `sudo apt install pkg-config libssl-dev` and rerun `cargo build --release`.
- **Empty journal on crash reports:** enable persistent journald storage: `sudo mkdir -p /var/log/journal && sudo systemctl restart systemd-journald`.
- **SMTP auth failure:** verify `SMTP_USER`, `SMTP_PASS`, and `MAIL_FROM` in `/etc/pulse/pulse.env`, then test with `sudo /usr/local/bin/pulse test-mail`. Gmail requires a 2FA App Password.
- **Unexpected or empty DB:** run `pulse status` and check the `db:` line. Set `PULSE_DB` explicitly to target a specific file.

## Notes and limits

- Built for Linux (`USER_HZ=100` and 4 KiB pages assumed).
- `vnStat` and `pulse` can differ slightly due to sampling timing; interface counter resets are handled by ignoring negative deltas.
- GPU utilization, active-window time, and SMART disk health are not collected.

## Uninstall

```bash
sudo systemctl disable --now pulse
sudo rm /etc/systemd/system/pulse.service /etc/pulse/pulse.env /usr/local/bin/pulse
sudo systemctl daemon-reload
sudo rm -rf /var/lib/pulse   # optional: deletes collected history
```

## Development

```bash
cargo test
cargo clippy --all-targets -- -D warnings
cargo build --release
```

## License

MIT — see [LICENSE](LICENSE).
