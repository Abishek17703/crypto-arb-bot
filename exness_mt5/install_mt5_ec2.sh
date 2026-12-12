#!/usr/bin/env bash
set -euo pipefail

IMAGE="${1:-ghcr.io/abishek17703/crypto-arb-bot:mt5}"
SHA="${2:-main}"
DATA_DIR="/opt/exness-mt5/mt5"
WINE_DIR="/opt/exness-mt5/wineprefix"
ENTRY_FILE="/opt/exness-mt5/entrypoint.sh"
ENV_FILE="/opt/exness-mt5/.env"

echo "=== [0/3] Cleaning old cache, liveupdate bloat & ensuring Docker ==="
pkill -9 -f 'docker-buildx' 2>/dev/null || true
docker builder prune -af >/dev/null 2>&1 || true
docker image prune -f >/dev/null 2>&1 || true
if ! command -v docker >/dev/null 2>&1; then
  dnf install -y -q docker
fi
systemctl enable docker
systemctl start docker

echo "=== [1/3] Syncing entrypoint & persistent Wine prefix ==="
mkdir -p "${DATA_DIR}" "${WINE_DIR}"
curl -fsSL "https://raw.githubusercontent.com/Abishek17703/crypto-arb-bot/${SHA}/exness_mt5/entrypoint.sh" | tr -d '\r' > "${ENTRY_FILE}"
chmod +x "${ENTRY_FILE}"

# Copy pre-initialized wineprefix out of image ONCE so future restarts boot in ~15s instead of 4m!
if [ ! -f "${WINE_DIR}/system.reg" ]; then
  if docker ps -q -f name=^exness-mt5$ | grep -q .; then
    echo "Copying already-initialized Wine prefix from live container..."
    docker cp exness-mt5:/opt/wineprefix/. "${WINE_DIR}/" || true
  fi
fi
if [ ! -f "${WINE_DIR}/system.reg" ]; then
  docker pull "${IMAGE}"
  CID=$(docker create "${IMAGE}")
  docker cp "${CID}:/opt/wineprefix/." "${WINE_DIR}/"
  docker rm -f "${CID}" >/dev/null
fi
# Purge bloated MT5 liveupdate temp installers inside Wine prefix
rm -rf "${WINE_DIR}"/drive_c/users/root/AppData/Roaming/MetaQuotes/Terminal/*/liveupdate 2>/dev/null || true

echo "=== [2/3] Installing Fast-Boot RAM-Capped exness-mt5.service ==="
if [ ! -f "${ENV_FILE}" ]; then
  touch "${ENV_FILE}"
  chmod 600 "${ENV_FILE}"
fi

cat >/etc/systemd/system/exness-mt5.service <<UNIT
[Unit]
Description=Headless Exness MT5 (WineHQ 64-bit + Persistent Prefix, RAM-capped)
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
  -v /opt/exness-mt5/entrypoint.sh:/opt/mt5_scripts/entrypoint.sh:ro \
  ${IMAGE} run
ExecStop=/usr/bin/docker stop -t 15 exness-mt5

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable exness-mt5.service

echo "=== [3/3] Restarting Fast-Boot Exness USC MT5 ==="
systemctl restart exness-mt5.service
sleep 25
systemctl is-active exness-mt5.service || true
docker stats --no-stream exness-mt5 || true
echo "=== DISK AND RAM ==="
df -h /
free -m
