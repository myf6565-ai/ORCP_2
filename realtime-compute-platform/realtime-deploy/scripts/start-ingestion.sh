#!/usr/bin/env bash
set -euo pipefail

# 后台启动 ingestion-service
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_HOME="$(cd "$SCRIPT_DIR/../.." && pwd)"
JAR_PATH="$APP_HOME/realtime-ingestion-service/target/realtime-ingestion-service-1.0.0-SNAPSHOT.jar"

if [[ ! -f "$JAR_PATH" ]]; then
  echo "未找到 jar: $JAR_PATH（请先执行 build.sh）" >&2
  exit 1
fi

PROFILE="${SPRING_PROFILES_ACTIVE:-prod}"

nohup java -jar "$JAR_PATH" \
  --spring.profiles.active="$PROFILE" \
  > "$APP_HOME/ingestion-service.log" 2>&1 &

echo "ingestion-service 已启动 profile=$PROFILE pid=$!"
