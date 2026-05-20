#!/usr/bin/env bash
set -euo pipefail

# 后台启动 admin-service
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_HOME="$(cd "$SCRIPT_DIR/../.." && pwd)"
JAR_PATH="$APP_HOME/realtime-admin-service/target/realtime-admin-service-1.0.0-SNAPSHOT.jar"

if [[ ! -f "$JAR_PATH" ]]; then
  echo "未找到 jar: $JAR_PATH（请先执行 build.sh）" >&2
  exit 1
fi

PROFILE="${SPRING_PROFILES_ACTIVE:-prod}"

nohup java -jar "$JAR_PATH" \
  --spring.profiles.active="$PROFILE" \
  > "$APP_HOME/admin-service.log" 2>&1 &

echo "admin-service 已启动 profile=$PROFILE pid=$!"
