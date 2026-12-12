# pulse

A small Linux monitor that samples your machine into SQLite and emails you a readable report. It runs as a systemd service, queues mail while offline, and catches up on missed days after a reboot or crash.

![Sample daily report](docs/sample-report.png)

## What it does

- **Every 10s:** samples CPU, RAM, swap (+ swap-in/swap-out I/O from `/proc/vmstat`), memory PSI (`/proc/pressure/memory`), CPU thermal throttling counters, load, temperature, network counters and the top processes (using Linux PSS from `smaps_rollup` when readable to avoid double-counting shared pages, falling back to RSS) into `samples` / `top_procs`, and aggregates all active apps into `app_hourly`.
- **Spikes, anomalies & leak detection:** CPU/RAM/temp/PSI/active-swap/throttling over threshold gets a snapshot of who was running (60s cooldown); rolling median + MAD baselines detect unusual app RAM spikes and system resource anomalies; a monotonic memory leak detector flags processes growing steadily across 15+ minutes without releasing memory.
- **Process lifecycle & fingerprinting:** tracks `(boot_id, pid, start_ticks)` identity and logs `start`, `growth`, `leak`, and `stop` events for resource-heavy apps, groups browser families (Firefox, WebKit, Chromium, etc.) plus `rust-analyzer`, preserves script/project context for Node/Python/Cargo, and highlights recurring offenders.
- **Boots, suspends & crashes:** records boot history, boot span vs awake uptime, clean shutdowns, system suspends (monotonic vs boottime delta), daemon failures, and `system_crash` events (`boot_id` + `journalctl`).
- **Daily & weekly intelligence emails:** sample coverage indicator, daily summary, structured Anomaly Investigation Timeline (`Before / During / Suspected contributors / After / Confidence`), crashes, data usage, classified gaps, spikes, anomalies, recurring offenders, and weekly week-over-week narrative explanations (`RAM usage increased ...`, `Temperature improved ...`).
- **Interactive dashboard:** export a self-contained offline HTML dashboard (`pulse dashboard [24h|7d|30d|all|YYYY-MM-DD]`) or run the optional localhost-only UI (`pulse serve`).
- **Monthly email:** per-day traffic and aggregate stats for each finished month (preserved via `daily_summary` even after raw samples prune).
- **Baseline:** compares today with the average of up to 7 previous full days, including processes that are heavier than usual. It appears once there is at least one hour of samples on a previous day.
- **Data alert:** one email per day when down+up traffic crosses `DATA_ALERT_GB` (default 5 GB). Counter drops are treated as zero delta, so a Wi-Fi interface reset does not inflate usage.

## Try it without systemd or email

```bash
cargo build --release
PULSE_DB=./pulse.db ./target/release/pulse run                    # Ctrl-C to stop
PULSE_DB=./pulse.db ./target/release/pulse status                 # in another terminal
PULSE_DB=./pulse.db ./target/release/pulse report > today.html    # open in a browser
PULSE_DB=./pulse.db ./target/release/pulse weekly-report 2026-W48
PULSE_DB=./pulse.db ./target/release/pulse monthly-report 2026-11
PULSE_DB=./pulse.db ./target/release/pulse dashboard 24h > dash.html
PULSE_DB=./pulse.db ./target/release/pulse serve                  # http://127.0.0.1:8080
```

Set `PULSE_DB` explicitly to keep a test run separate from an installed service.

## Install as a service

```bash
./deploy/install.sh             # builds, installs, enables and restarts the service
sudo nano /etc/pulse/pulse.env  # first install: replace the SMTP placeholders
sudo systemctl restart pulse    # only needed after editing the env file
sudo /usr/local/bin/pulse test-mail
journalctl -u pulse -f
```

Re-running `install.sh` is a real upgrade path: it rebuilds, reinstalls and restarts an already-active service.

Installed paths:

| Path | Purpose |
| --- | --- |
| `/usr/local/bin/pulse` | binary |
| `/etc/pulse/pulse.env` | SMTP and tuning env file, root-only |
| `/var/lib/pulse/pulse.db` | service database |
| `/etc/systemd/system/pulse.service` | systemd unit |

If no `PULSE_DB` is set, pulse uses `/var/lib/pulse/pulse.db` when it exists and `./pulse.db` otherwise. When run as root it also reads `/etc/pulse/pulse.env`, so `sudo /usr/local/bin/pulse test-mail` works without sourcing the file yourself. Use the full path with sudo: `sudo pulse ...` can fail because sudo uses a restricted `secure_path`.

## Configuration

All settings are environment variables. The service reads `/etc/pulse/pulse.env`; non-root local runs read your shell.

| Variable | Default | Meaning |
| --- | --- | --- |
| `PULSE_DB` | service DB if present, else `pulse.db` | SQLite path |
| `SAMPLE_SECS` | `10` | sampling interval |
| `RETENTION_DAYS` | `30` | raw `samples`/`top_procs` retention |
| `SUMMARY_RETENTION_DAYS` | `365` | `daily_summary`/`app_daily` retention (`0` = forever) |
| `CPU_SPIKE` | `90` | CPU % that records a spike |
| `MEM_SPIKE` | `90` | RAM % that records a spike |
| `TEMP_SPIKE` | `85` | temperature °C that records a spike |
| `DATA_ALERT_GB` | `5` | daily down+up alert threshold; `0` disables it |
| `PROC_MIN_LIFE_SECS` | `60` | minimum lifetime before non-RSS-heavy process start logs |
| `PROC_RSS_MB` | `256` | RSS MB threshold to track process lifecycle |
| `PROC_CPU_PCT` | `35` | CPU % threshold to track process lifecycle |
| `PROC_GROWTH_MB` | `256` | minimum RSS jump (MB) for growth events |
| `PROC_GROWTH_PCT` | `50` | minimum relative RSS jump (%) for growth events |
| `DASHBOARD_ADDR` | `127.0.0.1:8080` | loopback IP and port for optional `pulse serve` (`127.0.0.1:PORT` or `[::1]:PORT` only) |
| `SMTP_HOST` | `smtp.gmail.com` | SMTP relay |
| `SMTP_USER` | — | login and default sender/recipient |
| `SMTP_PASS` | — | Gmail App Password |
| `MAIL_FROM` | `SMTP_USER` | from address |
| `MAIL_TO` | `SMTP_USER` | destination address |

For Gmail, enable 2-step verification and create an **App Password**. Use that as `SMTP_PASS`, never your account password.

## Commands

| Command | What it does |
| --- | --- |
| `pulse run` | collector + reporter, used by systemd |
| `pulse report [YYYY-MM-DD]` | print one day's HTML to stdout |
| `pulse weekly-report [YYYY-Www]` | print one week's intelligence HTML report |
| `pulse monthly-report [YYYY-MM]` | print one month's HTML |
| `pulse dashboard [RANGE]` | export standalone interactive HTML (`24h\|7d\|30d\|90d\|all\|YYYY-MM-DD`) |
| `pulse serve [ADDR]` | optional interactive web UI bound only to a loopback IP; no authentication, so it is local-machine access only |
| `pulse status` | DB stats, boot state, queue depth, today's usage, SMTP readiness |
| `pulse test-mail` | send a test email using the current env |

## How the pieces fit

| File | Role |
| --- | --- |
| `src/collector.rs` | samples `/proc` and `/sys`, process lifecycle, suspend/stall detection, MAD anomalies |
| `src/db.rs` | versioned migrations (`user_version`), WAL open, daily rollups, retention pruning |
| `src/report.rs` | daily/weekly/monthly/alerts, incident timeline, outbox queue, sender loop |
| `src/baseline.rs` | 7-day baseline, rolling median/MAD statistics, "heavier than usual" comparisons |
| `src/dashboard.rs` | standalone offline HTML/Canvas dashboard & JSON snapshots |
| `src/serve.rs` | optional read-only localhost HTTP server (`std::net::TcpListener`) |
| `src/group.rs` | canonical app groups and Node/Python/Cargo process identity |
| `src/sys.rs` | low-level `/proc` and `/sys` readers |
| `src/crash.rs` | boot history, clean shutdown, daemon failure, and crash detection |
| `src/mailer.rs` | SMTP over `lettre`, outbox flush with backoff |
| `src/style.rs` | shared inline HTML styles for email clients |
| `deploy/` | service unit, env template, installer |

## Troubleshooting

- **OpenSSL build error:** `lettre` uses native TLS, so install the dev headers: `sudo apt install pkg-config libssl-dev`, then rerun `cargo build --release`.
- **Crash reports have an empty journal:** journald must persist logs across boots: `sudo mkdir -p /var/log/journal && sudo systemctl restart systemd-journald`.
- **SMTP auth failure:** check `SMTP_USER`, `SMTP_PASS`, and `MAIL_FROM` in `/etc/pulse/pulse.env`, then run `sudo /usr/local/bin/pulse test-mail` and `journalctl -u pulse -f`. Gmail needs an App Password, not the account password.
- **Wrong or empty database:** run `pulse status` and check the `db:` line. Set `PULSE_DB` explicitly if you meant the service DB or a local test DB.

## Uninstall

```bash
sudo systemctl disable --now pulse
sudo rm /etc/systemd/system/pulse.service /etc/pulse/pulse.env /usr/local/bin/pulse
sudo systemctl daemon-reload
sudo rm -rf /var/lib/pulse   # deletes all collected data
```

Skip the last line if you want to keep the database.

## Notes and limits

- Linux assumed; `USER_HZ=100` and 4 KiB pages are hard-coded.
- `vnStat` and `pulse` can still differ slightly because they snapshot counters at different times and track interfaces differently. Large divergences were caused by interface counter resets and are handled by ignoring negative deltas.
- A crash report can be a false alarm if the machine dies before pulse persists the clean-shutdown flag.
- GPU stats, active-window time, and SMART disk health are not collected.

## Development

```bash
cargo test
cargo build --release
cargo clippy --all-targets
```

## License

MIT — see [LICENSE](LICENSE).
