#!/bin/sh
# Install stream_to_influx.py as a systemd service that starts on boot and restarts if it crashes.
# Run on the Pi: sudo sh server/install-service.sh
set -e
[ "$(id -u)" -eq 0 ] || { echo "Run with sudo: sudo sh $0"; exit 1; }

DIR="$(cd "$(dirname "$0")" && pwd)"
USER_NAME="${SUDO_USER:-$(id -un)}"

cat > /etc/systemd/system/imu-stream.service <<EOF
[Unit]
Description=MPU6050 stream to InfluxDB and live page
Wants=network-online.target
After=network-online.target

[Service]
User=$USER_NAME
WorkingDirectory=$DIR
ExecStart=/usr/bin/python3 $DIR/stream_to_influx.py
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable --now imu-stream.service
systemctl --no-pager status imu-stream.service
