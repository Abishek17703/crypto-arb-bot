#!/usr/bin/env bash
set -euo pipefail

SHA="${1:?missing sha}"
BASE_URL="https://raw.githubusercontent.com/Abishek17703/crypto-arb-bot/${SHA}/exness_mt5"
BUILD_DIR="/opt/exness-mt5/build"
DATA_DIR="/opt/exness-mt5/mt5"
WINE_DIR="/opt/exness-mt5/wineprefix"
ENV_FILE="/opt/exness-mt5/.env"

echo "=== [0/5] Pre-install RAM & Disk Check ==="
free -m
df -h /

echo "=== [1/5] Installing Docker on Amazon Linux 2023 ==="
if ! command -v docker >/dev/null 2>&1; then
  dnf install -y -q docker
fi
systemctl enable docker
systemctl start docker

echo "=== [2/5] Downloading Headless MT5 Build Files (${SHA:0:7}) ==="
mkdir -p "${BUILD_DIR}" "${DATA_DIR}" "${WINE_DIR}"
curl -fsSL "${BASE_URL}/Dockerfile" | tr -d '\r' > "${BUILD_DIR}/Dockerfile"
curl -fsSL "${BASE_URL}/entrypoint.sh" | tr -d '\r' > "${BUILD_DIR}/entrypoint.sh"
chmod +x "${BUILD_DIR}/entrypoint.sh"

echo "=== [3/5] Building Lean exness-mt5:latest Image ==="
docker build -t exness-mt5:latest "${BUILD_DIR}"

echo "=== [4/5] Running Initial Exness MT5 Install + Headless Smoke Test ==="
docker rm -f exness-mt5-smoke >/dev/null 2>&1 || true
docker run --rm --name exness-mt5-smoke \
  --memory=500m --memory-swap=1600m --cpus=0.9 \
  -v "${DATA_DIR}:/opt/mt5" \
  -v "${WINE_DIR}:/opt/wineprefix" \
  exness-mt5:latest smoke

echo "=== [5/5] Installing exness-mt5.service (RAM-Capped 420MB + 1.5GB Swap) ==="
if [ ! -f "${ENV_FILE}" ]; then
  touch "${ENV_FILE}"
  chmod 600 "${ENV_FILE}"
fi

cat >/etc/systemd/system/exness-mt5.service <<'UNIT'
[Unit]
Description=Headless Exness MT5 (Wine + Xvfb, RAM-capped)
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
  -v /opt/exness-mt5/wineprefix:/opt/wineprefix \
  exness-mt5:latest run
ExecStop=/usr/bin/docker stop -t 15 exness-mt5

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable exness-mt5.service

if grep -q "^MT5_LOGIN=" "${ENV_FILE}" 2>/dev/null; then
  systemctl restart exness-mt5.service
  sleep 8
  systemctl is-active exness-mt5.service
else
  echo "MT5 installed and verified! Waiting for Exness USC credentials in ${ENV_FILE} before starting live trading."
fi

echo "=== Post-Install RAM, Disk & OrderFlow Health ==="
free -m
df -h /
ls -lh "${DATA_DIR}/terminal64.exe"
curl -fsS --max-time 5 http://127.0.0.1:8765/api/status | head -c 220 || true
echo ""
