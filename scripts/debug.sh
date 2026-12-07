#!/usr/bin/env bash
# 以 JDWP 调试端口运行一个 demo
#
#   用法:
#     ./scripts/debug.sh                        # 默认跑 demos.d3.DebugTarget
#     ./scripts/debug.sh demos.d3.DebugTarget
#
# 启动后 JVM 会在 5005 端口等待调试器。
# IDEA: Run > Edit Configurations > Remote JVM Debug
#       host=localhost, port=5005
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v sbt >/dev/null 2>&1; then
  echo "错误: 找不到 sbt。请先安装: brew install sbt / sdk install sbt" >&2
  exit 1
fi

MAIN="${1:-demos.d3.DebugTarget}"
shift || true
JDWP_PORT="${JDWP_PORT:-5005}"

# 端口被上次残留进程占用时会报 "Address already in use"，先清掉
if command -v lsof >/dev/null 2>&1 && lsof -ti "tcp:${JDWP_PORT}" >/dev/null 2>&1; then
  echo ">>> ${JDWP_PORT} 端口被占用，先清理残留进程"
  lsof -ti "tcp:${JDWP_PORT}" | xargs kill -9 2>/dev/null || true
  sleep 1
fi

echo ">>> 调试模式运行 $MAIN"
echo ">>> 在 IDEA 里 attach 到 localhost:${JDWP_PORT}（见 docs/02-断点调试指南.md）"
exec sbt -batch -Ddemos.jdwp=true -Ddemos.jdwp.port="${JDWP_PORT}" "runMain $MAIN $*"
