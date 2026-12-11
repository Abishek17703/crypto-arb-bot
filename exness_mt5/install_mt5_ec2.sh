#!/usr/bin/env bash
set -euo pipefail

IMAGE="${1:-ghcr.io/abishek17703/exness-mt5:latest}"
DATA_DIR="/opt/exness-mt5/mt5"
ENV_FILE="/opt/exness-mt5/.env"

echo "=== [0/4] Stopping any old slow local build & freeing build cache ==="
pkill -9 -f 'docker-buildx' 2>/dev/null || true
docker builder prune -af >/dev/null 2>&1 || true
free -m
df -h /

echo "=== [1/4] Ensuring Docker is running ==="
if ! command -v docker >/dev/null 2>&1; then
  dnf install -y -q docker
fi
systemctl enable docker
systemctl start docker

echo "=== [2/4] Pulling Prebuilt 64-bit Exness MT5 Image (${IMAGE}) ==="
docker pull "${IMAGE}"
mkdir -p "${DATA_DIR}"

# Seed persistent host /opt/exness-mt5/mt5 from image once if terminal64.exe missing
if [ ! -f "${DATA_DIR}/terminal64.exe" ]; then
  CID=$(docker create "${IMAGE}")
  docker cp "${CID}:/opt/mt5/." "${DATA_DIR}/"
  docker rm -f "${CID}" >/dev/null
fi
ls -lh "${DATA_DIR}/terminal64.exe"

echo "=== [3/4] Running 15s Headless Exness MT5 Smoke Test on Tokyo ==="
docker rm -f exness-mt5-smoke >/dev/null 2>&1 || true
docker run --rm --name exness-mt5-smoke \
  --memory=450m --memory-swap=1500m --cpus=0.8 \
  -v "${DATA_DIR}:/opt/mt5" \
  "${IMAGE}" smoke

echo "=== [4/4] Installing RAM-Capped exness-mt5.service (420MB RAM + 1.5GB Swap) ==="
if [ ! -f "${ENV_FILE}" ]; then
  touch "${ENV_FILE}"
  chmod 600 "${ENV_FILE}"
fi

cat >/etc/systemd/system/exness-mt5.service <<UNIT
[Unit]
Description=Headless Exness MT5 (Wine64 + Xvfb, RAM-capped)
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

if grep -q "^MT5_LOGIN=" "${ENV_FILE}" 2>/dev/null; then
  systemctl restart exness-mt5.service
  sleep 10
  systemctl is-active exness-mt5.service
else
  echo "MT5_READY: Installed & smoke-tested! Add Exness USC credentials to start live trading."
fi

echo "=== Post-Install Tokyo RAM, Disk & OrderFlow Status ==="
free -m
df -h /
curl -fsS --max-time 5 http://127.0.0.1:8765/api/status | head -c 240 || true
echo ""
