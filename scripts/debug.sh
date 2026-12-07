#!/usr/bin/env bash
# 带 JDWP 调试端口运行一个 demo
#   用法: ./scripts/debug.sh demos.d3.DebugTarget
#
# 启动后 JVM 会在 5005 端口等待调试器。
# IDEA 里新建 Run Configuration -> Remote JVM Debug -> host=localhost, port=5005
set -euo pipefail
cd "$(dirname "$0")/.."

# shellcheck disable=SC1091
source "$HOME/Study/env.sh" >/dev/null 2>&1 || true

MAIN="${1:-demos.d3.DebugTarget}"

# 5005 被占用时先杀掉残留进程，避免 "Address already in use"
if lsof -ti tcp:5005 >/dev/null 2>&1; then
  echo ">>> 5005 端口被占用，先清理"
  lsof -ti tcp:5005 | xargs kill -9 2>/dev/null || true
  sleep 1
fi

echo ">>> 调试模式运行 $MAIN，IDEA 里 attach 到 localhost:5005"
exec sbt -batch -Ddemos.jdwp=true "runMain $MAIN"
