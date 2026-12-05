#!/usr/bin/env bash
set -euo pipefail

export GAME_DIR="${GAME_DIR:-/app/game}"
export GAME_PORT="${GAME_PORT:-8080}"
export PORT="${PORT:-10000}"
export BACKUP_INTERVAL="${BACKUP_INTERVAL:-180}"
export SAVE_FILE="${GAME_DIR}/data/save.json"
export LOG_DIR="/tmp/naruto_logs"

mkdir -p "${GAME_DIR}" "${LOG_DIR}"

echo "[start_cloud] Booting Ninja Rebirth Cloud on PORT=${PORT} (internal GAME_PORT=${GAME_PORT})"

# 1. Start reverse proxy FIRST so Render healthcheck & waiting page respond immediately
python3 /app/cloud_proxy.py > "${LOG_DIR}/proxy.log" 2>&1 &
PROXY_PID=$!
echo "[start_cloud] cloud_proxy.py started (PID=${PROXY_PID})"

# 2. Download & extract game code bundle from Hugging Face (if not present)
if [ ! -f "${GAME_DIR}/server/index.js" ]; then
    echo "[start_cloud] Downloading pgame_bundle.tar.gz from Hugging Face..."
    python3 /app/backup_sync.py download-bundle "${GAME_DIR}" >> "${LOG_DIR}/sync.log" 2>&1
fi

# 3. Restore latest player save & proxy ACL from Hugging Face BEFORE starting game server
echo "[start_cloud] Restoring latest player save & ACL from Hugging Face..."
python3 /app/backup_sync.py restore-save "${SAVE_FILE}" >> "${LOG_DIR}/sync.log" 2>&1 || true
python3 /app/backup_sync.py restore-acl "${GAME_DIR}/data/proxy_acl.json" >> "${LOG_DIR}/sync.log" 2>&1 || true

# Ensure valid save.json exists
mkdir -p "$(dirname "${SAVE_FILE}")"
if [ ! -s "${SAVE_FILE}" ]; then
    echo '{"nextUserId":1000,"nextPlayerId":1,"accounts":{},"players":{},"ranking":{}}' > "${SAVE_FILE}"
fi

# 4. Determine public host for get_server_list()
PUBLIC_HOST="${PUBLIC_HOST:-}"
if [ -z "${PUBLIC_HOST}" ] && [ -n "${RENDER_EXTERNAL_HOSTNAME:-}" ]; then
    PUBLIC_HOST="${RENDER_EXTERNAL_HOSTNAME}"
fi
if [ -z "${PUBLIC_HOST}" ] && [ -n "${RENDER_EXTERNAL_URL:-}" ]; then
    PUBLIC_HOST="$(echo "${RENDER_EXTERNAL_URL}" | sed -E 's#^https?://##; s#/.*$##')"
fi
PUBLIC_HOST="${PUBLIC_HOST:-127.0.0.1}"
PUBLIC_PORT="${PUBLIC_PORT:-443}"

echo "[start_cloud] Starting Node.js game server (HOST=${PUBLIC_HOST}, SV_PORT=${PUBLIC_PORT})..."

# Keep game server alive automatically if it ever exits
run_game_loop() {
    while true; do
        cd "${GAME_DIR}/server"
        PORT="${GAME_PORT}" \
        HOST="${PUBLIC_HOST}" \
        NR_SV1_PORT="${PUBLIC_PORT}" \
        NR_SV2_PORT="${PUBLIC_PORT}" \
        NR_SAVE_FILE="${SAVE_FILE}" \
        NODE_OPTIONS="--max-old-space-size=300" \
        node index.js >> "${LOG_DIR}/game.log" 2>&1 || true
        echo "[start_cloud] Game server exited, restarting in 2s..." >> "${LOG_DIR}/game.log"
        sleep 2
    done
}
run_game_loop &
GAME_LOOP_PID=$!

# 5. Start background auto-save daemon (every 3 minutes)
python3 /app/backup_sync.py daemon "${SAVE_FILE}" "${BACKUP_INTERVAL}" >> "${LOG_DIR}/sync.log" 2>&1 &
SYNC_PID=$!
echo "[start_cloud] backup_sync.py daemon started (PID=${SYNC_PID}, interval=${BACKUP_INTERVAL}s)"

# Graceful shutdown: force one final save upload on SIGTERM
cleanup() {
    echo "[start_cloud] SIGTERM received, flushing final save to Hugging Face..."
    python3 /app/backup_sync.py backup-save "${SAVE_FILE}" --force >> "${LOG_DIR}/sync.log" 2>&1 || true
    kill "${GAME_LOOP_PID}" "${SYNC_PID}" "${PROXY_PID}" 2>/dev/null || true
    exit 0
}
trap cleanup SIGTERM SIGINT

wait "${PROXY_PID}"
