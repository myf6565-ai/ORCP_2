#!/usr/bin/env bash
set -euo pipefail

# 提交 Flink SQL 作业到集群
#
# 用法:
#   ./submit-flink-job.sh                          # 使用 jar 内默认参数
#   ./submit-flink-job.sh --kafka.bootstrap k1:9092 \
#       --jdbc.url 'jdbc:oceanbase://...'          # 覆盖任意 ${...} 占位符
#
# 任何额外参数都会原样透传给作业 main 方法，由 ParameterTool 解析。

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_HOME="$(cd "$SCRIPT_DIR/../.." && pwd)"
JAR_PATH="$APP_HOME/realtime-flink-jobs/target/realtime-flink-jobs-1.0.0-SNAPSHOT.jar"

if [[ ! -f "$JAR_PATH" ]]; then
  echo "未找到 jar: $JAR_PATH（请先执行 build.sh）" >&2
  exit 1
fi

flink run \
  -d \
  -c com.example.realtime.flink.OrderCityMinuteAggJob \
  "$JAR_PATH" \
  "$@"
