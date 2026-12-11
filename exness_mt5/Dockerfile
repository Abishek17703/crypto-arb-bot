FROM debian:bookworm-slim

ENV DEBIAN_FRONTEND=noninteractive \
    WINEPREFIX=/opt/wineprefix \
    WINEARCH=win64 \
    WINEDEBUG=-all \
    WINEDLLOVERRIDES="mscoree,mshtml=" \
    DISPLAY=:99

RUN dpkg --add-architecture i386 && \
    apt-get update -qq && \
    apt-get install -y -qq --no-install-recommends \
        ca-certificates curl xvfb xauth procps \
        wine64 wine32:i386 wine \
        libgnutls30 libgnutls30:i386 \
        fonts-liberation && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

RUN mkdir -p /opt/wineprefix /opt/mt5 /opt/mt5_scripts

COPY entrypoint.sh /opt/mt5_scripts/entrypoint.sh
RUN chmod +x /opt/mt5_scripts/entrypoint.sh

ENTRYPOINT ["/opt/mt5_scripts/entrypoint.sh"]
