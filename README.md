# pulse

A small Linux monitor that samples your machine into SQLite and emails you a readable report. It runs as a systemd service, queues mail while offline, and catches up on missed days after a reboot or crash.

![Sample daily report](docs/sample-report.png)

## What it does

- **Every 10s:** samples CPU, RAM, swap, load, temperature, network counters and the top processes into `samples` / `top_procs`.
- **Spikes:** CPU/RAM/temp over threshold gets a snapshot of who was running, with a 60s cooldown.
- **Crashes:** marks the DB as unclean on start and clean on SIGTERM. If the flag is still unclean next start, the event is logged; a changed `boot_id` means the whole machine went down.
- **Daily email:** summary, crashes, data usage, monitoring gaps, spikes, grouped CPU/RAM users, and an hour-by-hour chart.
- **Monthly email:** per-day traffic and aggregate stats for each finished month.
- **Baseline:** compares today with the average of up to 7 previous full days, including processes that are heavier than usual. It appears once there is at least one hour of samples on a previous day.
- **Data alert:** one email per day when down+up traffic crosses `DATA_ALERT_GB` (default 5 GB). Counter drops are treated as zero delta, so a Wi-Fi interface reset does not inflate usage.

## Try it without systemd or email

```bash
cargo build --release
PULSE_DB=./pulse.db ./target/release/pulse run                    # Ctrl-C to stop
PULSE_DB=./pulse.db ./target/release/pulse status                 # in another terminal
PULSE_DB=./pulse.db ./target/release/pulse report > today.html    # open in a browser
PULSE_DB=./pulse.db ./target/release/pulse monthly-report 2026-11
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
| `RETENTION_DAYS` | `30` | old rows pruned daily |
| `CPU_SPIKE` | `90` | CPU % that records a spike |
| `MEM_SPIKE` | `90` | RAM % that records a spike |
| `TEMP_SPIKE` | `85` | temperature °C that records a spike |
| `DATA_ALERT_GB` | `5` | daily down+up alert threshold; `0` disables it |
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
| `pulse monthly-report [YYYY-MM]` | print one month's HTML |
| `pulse status` | DB stats, queue depth, today's usage, SMTP readiness |
| `pulse test-mail` | send a test email using the current env |

## How the pieces fit

| File | Role |
| --- | --- |
| `src/collector.rs` | samples `/proc` and `/sys`, handles counter resets |
| `src/db.rs` | schema, retry-safe open with WAL, usage upserts |
| `src/report.rs` | daily/monthly/alerts, outbox queue, sender loop |
| `src/baseline.rs` | 7-day baseline and "heavier than usual" comparisons |
| `src/group.rs` | canonical names for multi-process apps such as Firefox |
| `src/sys.rs` | low-level system readers |
| `src/crash.rs` | unclean shutdown and boot-id detection |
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
cargo test                 # grouping unit tests
cargo build --release
cargo clippy --release     # style-only warnings are pre-existing
```

## License

MIT — see [LICENSE](LICENSE).
