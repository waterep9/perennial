#!/bin/sh
set -e

# 首次启动（数据库不存在）时写入演示数据，这样 `docker compose up` 后
# 打开控制台就能看到实例，而不是一个空面板。
if [ ! -f "${PERENNIAL_DATA_DIR}/perennial.db" ]; then
  echo "[entrypoint] 首次启动，写入演示数据…"
  perennial seed || echo "[entrypoint] seed 失败，继续启动空库"
fi

if [ -f "${PERENNIAL_DATA_DIR}/perennial.token" ]; then
  echo "[entrypoint] 控制台令牌: $(cat "${PERENNIAL_DATA_DIR}/perennial.token")"
fi

exec "$@"
