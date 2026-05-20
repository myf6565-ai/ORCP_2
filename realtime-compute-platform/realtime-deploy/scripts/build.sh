#!/usr/bin/env bash
set -euo pipefail

# 一键构建全部模块。部署阶段通常跳过测试以加快打包速度。
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"

cd "$ROOT_DIR"
mvn clean package -DskipTests
