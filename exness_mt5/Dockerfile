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
        ca-certificates curl gnupg xvfb xauth procps xdotool fonts-liberation && \
    mkdir -pm755 /etc/apt/keyrings && \
    curl -fsSL https://dl.winehq.org/wine-builds/winehq.key -o /etc/apt/keyrings/winehq-archive.key && \
    curl -fsSL https://dl.winehq.org/wine-builds/debian/dists/bookworm/winehq-bookworm.sources -o /etc/apt/sources.list.d/winehq-bookworm.sources && \
    dpkg --add-architecture i386 && \
    apt-get update -qq && \
    apt-get install -y -qq --install-recommends winehq-stable && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

RUN mkdir -p /opt/wineprefix /opt/mt5 /opt/mt5_scripts

COPY entrypoint.sh /opt/mt5_scripts/entrypoint.sh
RUN tr -d '\r' < /opt/mt5_scripts/entrypoint.sh > /opt/mt5_scripts/entrypoint.sh.lf && \
    mv /opt/mt5_scripts/entrypoint.sh.lf /opt/mt5_scripts/entrypoint.sh && \
    chmod +x /opt/mt5_scripts/entrypoint.sh

RUN /opt/mt5_scripts/entrypoint.sh install_only

ENTRYPOINT ["/opt/mt5_scripts/entrypoint.sh"]
