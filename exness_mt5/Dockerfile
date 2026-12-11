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
        ca-certificates curl xvfb xauth procps \
        wine64 wine libgnutls30 fonts-liberation && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

RUN mkdir -p /opt/wineprefix /opt/mt5 /opt/mt5_scripts

COPY entrypoint.sh /opt/mt5_scripts/entrypoint.sh
RUN tr -d '\r' < /opt/mt5_scripts/entrypoint.sh > /opt/mt5_scripts/entrypoint.sh.lf && \
    mv /opt/mt5_scripts/entrypoint.sh.lf /opt/mt5_scripts/entrypoint.sh && \
    chmod +x /opt/mt5_scripts/entrypoint.sh

# Pre-initialize Wine64 Win10 prefix & pre-install official 64-bit Exness MT5 during fast CI build
RUN /opt/mt5_scripts/entrypoint.sh install_only

ENTRYPOINT ["/opt/mt5_scripts/entrypoint.sh"]
