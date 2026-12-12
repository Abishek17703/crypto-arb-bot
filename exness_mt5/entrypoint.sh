#!/usr/bin/env bash
set -euo pipefail

MT5_DIR="/opt/mt5"
SEED_DIR="/opt/mt5_seed"
TERM_EXE="${MT5_DIR}/terminal64.exe"

# Seed portable MT5 binary & broker servers if missing, and always sync latest compiled EA
mkdir -p "${MT5_DIR}/Config" "${MT5_DIR}/MQL5/Experts" "${MT5_DIR}/MQL5/Files"
if [ ! -f "${TERM_EXE}" ]; then
  cp -a "${SEED_DIR}/terminal64.exe" "${TERM_EXE}"
fi
if [ ! -f "${MT5_DIR}/Config/servers.dat" ] && [ -f "${SEED_DIR}/Config/servers.dat" ]; then
  cp -a "${SEED_DIR}/Config/servers.dat" "${MT5_DIR}/Config/servers.dat"
fi
if [ ! -f "${MT5_DIR}/Config/terminal.lic" ] && [ -f "${SEED_DIR}/Config/terminal.lic" ]; then
  cp -a "${SEED_DIR}/Config/terminal.lic" "${MT5_DIR}/Config/terminal.lic"
fi
if [ -f "${SEED_DIR}/MQL5/Experts/Exness_USC_MultiEngine.ex5" ]; then
  cp -f "${SEED_DIR}/MQL5/Experts/Exness_USC_MultiEngine.ex5" "${MT5_DIR}/MQL5/Experts/Exness_USC_MultiEngine.ex5"
fi

# Start lightweight 16-bit virtual framebuffer
rm -f /tmp/.X99-lock
Xvfb :99 -screen 0 800x600x16 -nolisten tcp >/tmp/xvfb.log 2>&1 &
XVFB_PID=$!
sleep 1

cleanup() {
  wineserver -k 2>/dev/null || true
  kill "$XVFB_PID" 2>/dev/null || true
}
trap cleanup EXIT

# Lean low-RAM common.ini (zero news, max 5000 bars, Algo Trading enabled)
cat >"${MT5_DIR}/Config/common.ini" <<'EOF'
[Common]
NewsEnable=0
MaxBars=5000
CertInstall=0
[Experts]
AllowLiveTrading=1
Enabled=1
Account=0
Profile=0
AllowDllImport=0
EOF

START_ARGS=("/portable" "/skipupdate")
if [ -n "${MT5_LOGIN:-}" ] && [ -n "${MT5_PASSWORD:-}" ] && [ -n "${MT5_SERVER:-}" ]; then
  cat >"${MT5_DIR}/startup.ini" <<EOF
[Common]
Login=${MT5_LOGIN}
Password=${MT5_PASSWORD}
Server=${MT5_SERVER}
KeepPrivate=1
NewsEnable=0
CertInstall=0
[Charts]
MaxBars=5000
[Experts]
Enabled=1
AllowLiveTrading=1
AllowDllImport=0
[StartUp]
Expert=${MT5_EA_NAME:-Exness_USC_MultiEngine}
Symbol=${MT5_EA_SYMBOL:-XAUUSDc}
Period=${MT5_EA_PERIOD:-M1}
ShutdownTerminal=0
EOF
  START_ARGS+=("/config:startup.ini")
  echo "[MT5] Launching Exness MT5 (${MT5_LOGIN} @ ${MT5_SERVER}, EA=${MT5_EA_NAME:-Exness_USC_MultiEngine})..."
else
  echo "[MT5] Launching Exness MT5 (no account configured)..."
fi

if [ "${1:-run}" = "smoke" ]; then
  cd "${MT5_DIR}"
  wine "${TERM_EXE}" "${START_ARGS[@]}" >/tmp/mt5_smoke.log 2>&1 &
  sleep 18
  if ps -ef | grep -i "[t]erminal64.exe" >/dev/null; then
    echo "[MT5] SMOKE_OK: terminal64.exe running under $(wine --version)!"
    ps -eo pid,rss,pmem,comm --sort=-rss | head -n 8
  else
    echo "[MT5] SMOKE_FAIL: terminal64.exe exited early"
    cat /tmp/mt5_smoke.log 2>/dev/null | tail -n 25 || true
  fi
  find "${MT5_DIR}/logs" "${MT5_DIR}/MQL5/Logs" -type f -exec tail -n 15 {} + 2>/dev/null || true
  exit 0
fi

cd "${MT5_DIR}"
exec wine "${TERM_EXE}" "${START_ARGS[@]}"
