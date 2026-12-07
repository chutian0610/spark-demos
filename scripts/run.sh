#!/usr/bin/env bash
# 普通运行一个 demo
#   用法: ./scripts/run.sh demos.d1.HelloSpark
set -euo pipefail
cd "$(dirname "$0")/.."

# 加载 JDK / sbt 环境（JAVA_TOOL_OPTIONS 里的 --add-opens 会被 fork 的 JVM 继承）
# shellcheck disable=SC1091
source "$HOME/Study/env.sh" >/dev/null 2>&1 || true

MAIN="${1:-demos.d1.HelloSpark}"
echo ">>> 运行 $MAIN"
exec sbt -batch "runMain $MAIN"
