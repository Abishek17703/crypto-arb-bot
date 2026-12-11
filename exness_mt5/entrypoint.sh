#!/usr/bin/env bash
set -euo pipefail

MT5_DIR="/opt/mt5"
TERM_EXE="${MT5_DIR}/terminal64.exe"
INSTALLER="/tmp/exness5setup.exe"

# Start lightweight 16-bit virtual framebuffer (minimal RAM)
rm -f /tmp/.X99-lock
Xvfb :99 -screen 0 800x600x16 -nolisten tcp >/tmp/xvfb.log 2>&1 &
XVFB_PID=$!
sleep 1

cleanup() {
  kill "$XVFB_PID" 2>/dev/null || true
}
trap cleanup EXIT

# Initialize Wine prefix as Windows 10 (required by MT5 2024+)
if [ ! -f "${WINEPREFIX}/system.reg" ]; then
  echo "[MT5] Initializing Wine64 Win10 prefix..."
  wineboot --init >/dev/null 2>&1 || true
  wineserver -w || true
  wine reg add "HKCU\\Software\\Wine" /v Version /t REG_SZ /d win10 /f >/dev/null 2>&1 || true
  wine reg add "HKLM\\Software\\Microsoft\\Windows NT\\CurrentVersion" /v CurrentVersion /t REG_SZ /d 10.0 /f >/dev/null 2>&1 || true
  wineserver -w || true
fi

# Download & install Exness MT5 into persistent /opt/mt5 volume if missing
if [ ! -f "${TERM_EXE}" ]; then
  echo "[MT5] Downloading official Exness MT5 installer..."
  curl -fsSL -A "Mozilla/5.0" \
    "https://download.mql5.com/cdn/web/exness.technologies.ltd/mt5/exness5setup.exe" \
    -o "${INSTALLER}"

  echo "[MT5] Running silent Exness MT5 installer (/auto) under $(wine --version)..."
  WINEDEBUG=err+all wine "${INSTALLER}" /auto >/tmp/mt5_install.log 2>&1 &
  INST_PID=$!

  # Poll up to 180s until terminal64.exe finishes downloading & writing
  FOUND_DIR=""
  for i in $(seq 1 90); do
    CAND=$(find "${WINEPREFIX}/drive_c" -maxdepth 5 -iname "terminal64.exe" 2>/dev/null | head -n 1 || true)
    if [ -n "${CAND}" ] && [ -s "${CAND}" ]; then
      # Wait until installer exits or file settles
      sleep 15
      FOUND_DIR=$(dirname "${CAND}")
      break
    fi
    # If installer exited early without creating terminal64.exe, stop waiting
    if ! kill -0 "$INST_PID" 2>/dev/null; then
      sleep 2
      CAND=$(find "${WINEPREFIX}/drive_c" -maxdepth 5 -iname "terminal64.exe" 2>/dev/null | head -n 1 || true)
      if [ -n "${CAND}" ] && [ -s "${CAND}" ]; then
        FOUND_DIR=$(dirname "${CAND}")
      fi
      break
    fi
    sleep 2
  done

  kill "$INST_PID" 2>/dev/null || true
  wineserver -k 2>/dev/null || true
  rm -f "${INSTALLER}"

  if [ -z "${FOUND_DIR}" ]; then
    echo "[MT5] ERROR: terminal64.exe not found after install!"
    cat /tmp/mt5_install.log 2>/dev/null | tail -n 40 || true
    find "${WINEPREFIX}/drive_c/Program Files" -maxdepth 3 2>/dev/null || true
    exit 1
  fi

  echo "[MT5] Copying portable Exness MT5 from ${FOUND_DIR} -> ${MT5_DIR}..."
  cp -a "${FOUND_DIR}/." "${MT5_DIR}/"
  ls -lh "${TERM_EXE}"
fi

if [ "${1:-run}" = "install_only" ]; then
  echo "[MT5] Pre-install complete: ${TERM_EXE}"
  exit 0
fi

# Ensure lean low-RAM config (zero news, max 5000 bars, Algo Trading enabled)
mkdir -p "${MT5_DIR}/config"
cat >"${MT5_DIR}/config/common.ini" <<'EOF'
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

# Build startup.ini if Exness login credentials are provided via env
START_ARGS=("/portable")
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
EOF
  if [ -n "${MT5_EA_NAME:-}" ]; then
    cat >>"${MT5_DIR}/startup.ini" <<EOF
[StartUp]
Expert=${MT5_EA_NAME}
Symbol=${MT5_EA_SYMBOL:-XAUUSDc}
Period=${MT5_EA_PERIOD:-M1}
ExpertParameters=${MT5_EA_SET:-}
ShutdownTerminal=0
EOF
  fi
  START_ARGS+=("/config:startup.ini")
  echo "[MT5] Starting headless Exness MT5 for login ${MT5_LOGIN} @ ${MT5_SERVER}..."
else
  echo "[MT5] Starting headless Exness MT5 (no account configured yet — ready mode)..."
fi

if [ "${1:-run}" = "smoke" ]; then
  cd "${MT5_DIR}"
  wine "${TERM_EXE}" /portable >/tmp/mt5_smoke.log 2>&1 &
  MPID=$!
  sleep 15
  if ps -ef | grep -i "[t]erminal64.exe" >/dev/null; then
    echo "[MT5] SMOKE_OK: terminal64.exe is running under Wine + Xvfb!"
    ps -eo pid,rss,pmem,comm,args --sort=-rss | head -n 10
  else
    echo "[MT5] SMOKE_WARN: terminal64.exe exited early; checking logs..."
    find "${MT5_DIR}/logs" -type f -exec tail -n 20 {} + 2>/dev/null || true
    tail -n 20 /tmp/mt5_smoke.log 2>/dev/null || true
  fi
  wineserver -k 2>/dev/null || true
  exit 0
fi

cd "${MT5_DIR}"
exec wine "${TERM_EXE}" "${START_ARGS[@]}"
