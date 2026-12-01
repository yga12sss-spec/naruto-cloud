FROM node:20-slim

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONUNBUFFERED=1 \
    NODE_OPTIONS="--max-old-space-size=300" \
    GAME_DIR="/app/game" \
    GAME_PORT="8080" \
    PORT="10000"

RUN apt-get update && apt-get install -y --no-install-recommends \
    python3 \
    ca-certificates \
    curl \
    tar \
    gzip \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app

COPY start_cloud.sh cloud_proxy.py backup_sync.py /app/
RUN sed -i 's/\r$//' /app/start_cloud.sh && chmod +x /app/start_cloud.sh

EXPOSE 10000

CMD ["/app/start_cloud.sh"]
