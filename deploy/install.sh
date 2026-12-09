#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

cargo build --release
sudo install -m 755 target/release/pulse /usr/local/bin/pulse

sudo mkdir -p /etc/pulse
if [ ! -f /etc/pulse/pulse.env ]; then
  sudo install -m 600 deploy/pulse.env.example /etc/pulse/pulse.env
  echo ">> edit /etc/pulse/pulse.env with your SMTP details"
fi

# keep the previous boot's logs so crash reports can include them
sudo mkdir -p /var/log/journal
sudo systemctl restart systemd-journald || true

sudo install -m 644 deploy/pulse.service /etc/systemd/system/pulse.service
sudo systemctl daemon-reload
sudo systemctl enable pulse
sudo systemctl restart pulse
echo ">> running. check:  systemctl status pulse   |   pulse status"
