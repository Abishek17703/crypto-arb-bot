#!/usr/bin/env bash
set -euo pipefail

IMAGE="${1:-ghcr.io/abishek17703/crypto-arb-bot:mt5}"
DATA_DIR="/opt/exness-mt5/mt5"
ENV_FILE="/opt/exness-mt5/.env"

echo "=== [0/3] Cleaning old docker build cache & checking Docker ==="
pkill -9 -f 'docker-buildx' 2>/dev/null || true
docker builder prune -af >/dev/null 2>&1 || true
if ! command -v docker >/dev/null 2>&1; then
  dnf install -y -q docker
fi
systemctl enable docker
systemctl start docker

echo "=== [1/3] Pulling Lean 64-bit Exness MT5 Image (${IMAGE}) ==="
docker pull "${IMAGE}"
mkdir -p "${DATA_DIR}"

echo "=== [2/3] Installing RAM-Capped exness-mt5.service (420MB RAM + 1.5GB Swap) ==="
if [ ! -f "${ENV_FILE}" ]; then
  touch "${ENV_FILE}"
  chmod 600 "${ENV_FILE}"
fi

cat >/etc/systemd/system/exness-mt5.service <<UNIT
[Unit]
Description=Headless Exness MT5 (WineHQ 64-bit + Xvfb, RAM-capped)
After=network-online.target docker.service
Requires=docker.service

[Service]
Type=simple
Restart=always
RestartSec=10
ExecStartPre=-/usr/bin/docker rm -f exness-mt5
ExecStart=/usr/bin/docker run --rm --name exness-mt5 \
  --memory=420m --memory-swap=1500m --cpus=0.8 \
  --env-file /opt/exness-mt5/.env \
  -v /opt/exness-mt5/mt5:/opt/mt5 \
  ${IMAGE} run
ExecStop=/usr/bin/docker stop -t 15 exness-mt5

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable exness-mt5.service

echo "=== [3/3] Starting Live Exness USC MT5 & Verifying Login ==="
systemctl restart exness-mt5.service
sleep 30
systemctl is-active exness-mt5.service || true
docker stats --no-stream exness-mt5 || true
echo "=== USC BOT HEARTBEAT ==="
cat "${DATA_DIR}/MQL5/Files/usc_bot_status.json" 2>/dev/null || echo "(heartbeat_not_written_yet)"
echo "=== MT5 EXPERT LOGS ==="
find "${DATA_DIR}/MQL5/Logs" -type f -exec tail -n 20 {} + 2>/dev/null || true
echo "=== MT5 TERMINAL LOGS ==="
find "${DATA_DIR}/logs" -type f -exec tail -n 20 {} + 2>/dev/null || true
echo "=== SYSTEM RAM / DISK / ORDERFLOW ==="
free -m
df -h /
curl -fsS --max-time 5 http://127.0.0.1:8765/api/status | head -c 240 || true
echo ""
