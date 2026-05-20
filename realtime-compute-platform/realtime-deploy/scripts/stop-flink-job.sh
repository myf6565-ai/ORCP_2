#!/usr/bin/env bash
set -euo pipefail

# 取消正在运行的 Flink job（可选触发 savepoint）。
#
# 使用方式：
#   ./stop-flink-job.sh <jobId> [savepointDir]
#
# 示例：
#   ./stop-flink-job.sh 0123abcd
#   ./stop-flink-job.sh 0123abcd file:///tmp/flink-savepoints

if [[ $# -lt 1 ]]; then
  echo "用法: $0 <jobId> [savepointDir]" >&2
  exit 1
fi

JOB_ID="$1"
SAVEPOINT_DIR="${2:-}"

if [[ -n "$SAVEPOINT_DIR" ]]; then
  flink stop --savepointPath "$SAVEPOINT_DIR" "$JOB_ID"
else
  flink cancel "$JOB_ID"
fi
