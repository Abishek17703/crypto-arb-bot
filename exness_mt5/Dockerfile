FROM debian:bookworm-slim
LABEL org.opencontainers.image.source="https://github.com/Abishek17703/crypto-arb-bot"

ENV DEBIAN_FRONTEND=noninteractive \
    WINEPREFIX=/opt/wineprefix \
    WINEARCH=win64 \
    WINEDEBUG=-all \
    WINEDLLOVERRIDES="mscoree,mshtml=" \
    DISPLAY=:99

RUN apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends \
        ca-certificates curl gnupg xvfb xauth procps libgnutls30 \
        libx11-6 libxext6 libxrender1 libfreetype6 libfontconfig1 \
        fonts-liberation && \
    mkdir -pm755 /etc/apt/keyrings && \
    curl -fsSL https://dl.winehq.org/wine-builds/winehq.key -o /etc/apt/keyrings/winehq-archive.key && \
    curl -fsSL https://dl.winehq.org/wine-builds/debian/dists/bookworm/winehq-bookworm.sources -o /etc/apt/sources.list.d/winehq-bookworm.sources && \
    apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends wine-stable-amd64 && \
    ( [ -x /opt/wine-stable/bin/wine ] || ln -sf /opt/wine-stable/bin/wine64 /opt/wine-stable/bin/wine ) && \
    ln -sf /opt/wine-stable/bin/wine /usr/local/bin/wine && \
    ln -sf /opt/wine-stable/bin/wine64 /usr/local/bin/wine64 && \
    ln -sf /opt/wine-stable/bin/wineboot /usr/local/bin/wineboot && \
    ln -sf /opt/wine-stable/bin/wineserver /usr/local/bin/wineserver && \
    wine --version && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

RUN mkdir -p /opt/wineprefix /opt/mt5 /opt/mt5_seed/MQL5/Experts /opt/mt5_scripts && \
    curl -fsSL "https://github.com/Abishek17703/crypto-arb-bot/releases/download/mt5-runtime-v1/mt5-portable-x64.tar.gz" \
        -o /tmp/mt5.tar.gz && \
    tar -xzf /tmp/mt5.tar.gz -C /opt/mt5_seed && \
    rm -f /tmp/mt5.tar.gz && \
    ls -lh /opt/mt5_seed/terminal64.exe

COPY Exness_USC_MultiEngine.ex5 /opt/mt5_seed/MQL5/Experts/Exness_USC_MultiEngine.ex5
COPY entrypoint.sh /opt/mt5_scripts/entrypoint.sh
RUN tr -d '\r' < /opt/mt5_scripts/entrypoint.sh > /opt/mt5_scripts/entrypoint.sh.lf && \
    mv /opt/mt5_scripts/entrypoint.sh.lf /opt/mt5_scripts/entrypoint.sh && \
    chmod +x /opt/mt5_scripts/entrypoint.sh

# Fast bounded Wine64 Win10 prefix init (NEVER uses wineserver -w so it cannot hang!)
RUN (Xvfb :99 -screen 0 800x600x16 -nolisten tcp & \
     XPID=$!; sleep 1; \
     timeout 25 wine wineboot --init || true; \
     timeout 10 wine reg add "HKCU\\Software\\Wine" /v Version /t REG_SZ /d win10 /f || true; \
     wineserver -k || true; \
     kill $XPID 2>/dev/null || true) && \
    ls -la /opt/wineprefix/system.reg

ENTRYPOINT ["/opt/mt5_scripts/entrypoint.sh"]
