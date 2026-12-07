#!/usr/bin/env bash
# 运行一个 demo
#
#   用法:
#     ./scripts/run.sh                        # 默认跑 demos.d1.HelloSpark
#     ./scripts/run.sh demos.d2.StageSplitDemo
#
# 前置条件: JDK 17、sbt 1.9+ 在 PATH 中
set -euo pipefail
cd "$(dirname "$0")/.."

if ! command -v sbt >/dev/null 2>&1; then
  echo "错误: 找不到 sbt。请先安装一个:" >&2
  echo "  macOS:            brew install sbt" >&2
  echo "  sdkman:           sdk install sbt" >&2
  echo "  手动: https://www.scala-sbt.org/download.html" >&2
  exit 1
fi

if ! command -v java >/dev/null 2>&1; then
  echo "错误: 找不到 java。请安装 JDK 17。" >&2
  exit 1
fi

JAVA_MAJOR="$(java -version 2>&1 | head -1 | sed -E 's/.*version "([0-9]+).*/\1/')"
if [ "${JAVA_MAJOR:-0}" -lt 17 ]; then
  echo "警告: 检测到 Java ${JAVA_MAJOR:-?},本项目在 JDK 17 上验证通过。" >&2
  echo "      可用 JAVA_HOME 指定 JDK 17 后重试。" >&2
fi

MAIN="${1:-demos.d1.HelloSpark}"
shift || true
echo ">>> 运行 $MAIN $*"
exec sbt -batch "runMain $MAIN $*"
