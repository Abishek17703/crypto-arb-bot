#!/usr/bin/env bash
set -euo pipefail

SHA="${1:?missing sha}"
DOMAIN="${2:?missing domain}"
touch /tmp/lighter_pause.flag
BASE_URL="https://raw.githubusercontent.com/Abishek17703/crypto-arb-bot/${SHA}/orderflow_pro"

echo "[0/5] Stopping & disabling all idle bots/services to free 100% CPU for OrderFlow Pro..."
for svc in tokyo-telemetry.service breakout-8h.service lighter-go.service arena-go.service tick-collector.service; do
  systemctl stop "$svc" 2>/dev/null || true
  systemctl disable "$svc" 2>/dev/null || true
done
pkill -9 -f '/opt/crypto-arb-bot/arena_go' 2>/dev/null || true
pkill -9 -f '/opt/crypto-arb-bot/tick_collector_go' 2>/dev/null || true
pkill -9 -f '/opt/crypto-arb-bot/lighter_go_bot' 2>/dev/null || true
pkill -9 -f 'telemetry_sync.py' 2>/dev/null || true
pkill -9 -f 'breakout_8h_cloud.py' 2>/dev/null || true
echo "=== CPU/MEM/TOP BEFORE START ==="
uptime
free -m
ps aux --sort=-%cpu | head -n 8

echo "[1/5] Downloading OrderFlow Pro (${SHA:0:7})..."
mkdir -p /opt/orderflow-pro
curl -fsSL "${BASE_URL}/server.py" -o /opt/orderflow-pro/server.py.new
curl -fsSL "${BASE_URL}/index.html" -o /opt/orderflow-pro/index.html.new
curl -fsSL "${BASE_URL}/usc.html" -o /opt/orderflow-pro/usc.html.new
python3 -m py_compile /opt/orderflow-pro/server.py.new
mv /opt/orderflow-pro/server.py.new /opt/orderflow-pro/server.py
mv /opt/orderflow-pro/index.html.new /opt/orderflow-pro/index.html
mv /opt/orderflow-pro/usc.html.new /opt/orderflow-pro/usc.html

echo "[2/5] Setting up Python venv..."
pkill -f "caddyserver.com" || true
if [ ! -x /opt/orderflow-pro/venv/bin/python ]; then
  if command -v apt-get >/dev/null 2>&1; then
    apt-get update -qq || true
    apt-get install -y -qq python3-venv python3-pip || true
  elif command -v dnf >/dev/null 2>&1; then
    dnf install -y -q python3-pip || true
  elif command -v yum >/dev/null 2>&1; then
    yum install -y -q python3-pip || true
  fi
  python3 -m venv /opt/orderflow-pro/venv
fi
if ! /opt/orderflow-pro/venv/bin/python -c "import fastapi, uvicorn, aiohttp, websockets, orjson, uvloop" 2>/dev/null; then
  /opt/orderflow-pro/venv/bin/pip install --prefer-binary --no-cache-dir -q fastapi uvicorn aiohttp websockets orjson uvloop
fi

echo "[3/5] Installing orderflow-pro.service..."
cat >/etc/systemd/system/orderflow-pro.service <<'UNIT'
[Unit]
Description=OrderFlow Pro 24/7 Server
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/orderflow-pro
Environment=HOST=127.0.0.1
Environment=PORT=8765
Environment=MALLOC_ARENA_MAX=2
Nice=-5
ExecStart=/opt/orderflow-pro/venv/bin/python -u /opt/orderflow-pro/server.py
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable orderflow-pro.service
systemctl restart orderflow-pro.service

echo "[4/5] Installing Caddy for permanent HTTPS (${DOMAIN})..."
if [ ! -x /usr/local/bin/caddy ]; then
  ARCH="$(uname -m)"
  if [ "$ARCH" = "aarch64" ] || [ "$ARCH" = "arm64" ]; then
    CA="arm64"
  else
    CA="amd64"
  fi
  curl -fsSL --max-time 45 "https://github.com/caddyserver/caddy/releases/download/v2.8.4/caddy_2.8.4_linux_${CA}.tar.gz" -o /tmp/caddy.tar.gz
  tar -xzf /tmp/caddy.tar.gz -C /tmp caddy
  mv /tmp/caddy /usr/local/bin/caddy
  chmod +x /usr/local/bin/caddy
  rm -f /tmp/caddy.tar.gz
fi
CADDY_BIN="/usr/local/bin/caddy"
mkdir -p /etc/caddy /var/lib/caddy

cat >/etc/caddy/Caddyfile <<CADDY
${DOMAIN} {
    reverse_proxy 127.0.0.1:8765
}
CADDY

cat >/etc/systemd/system/caddy.service <<UNIT
[Unit]
Description=Caddy Automatic HTTPS
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=${CADDY_BIN} run --environ --config /etc/caddy/Caddyfile
ExecReload=${CADDY_BIN} reload --config /etc/caddy/Caddyfile --force
Restart=always
RestartSec=3

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable caddy.service
systemctl restart caddy.service

echo "[5/5] Verifying local server & services..."
OK=0
for i in $(seq 1 10); do
  if curl -fsS --max-time 3 http://127.0.0.1:8765/api/status | head -c 200; then
    OK=1; break
  fi
  sleep 2
done
echo ""
[ "$OK" -eq 1 ]
systemctl is-active orderflow-pro.service caddy.service
echo "DEPLOY_DONE https://${DOMAIN}"
