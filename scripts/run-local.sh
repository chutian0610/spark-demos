#!/usr/bin/env bash
# 用「本地编译的 Spark 源码」跑 demo —— 改一行 Spark 源码，立刻在 demo 里看到效果。
#
# 用法:
#   ./scripts/run-local.sh <spark 源码目录> [main class]
#   ./scripts/run-local.sh /path/to/spark
#   ./scripts/run-local.sh /path/to/spark demos.d2.StageSplitDemo
#
# 前置: 先在 Spark 源码目录打包一次
#   cd /path/to/spark && sbt core/package
#
# 为什么不用 sbt 的 fork:
#   sbt fork 时会把 classpath 里的 jar 复制到 target/bg-jobs/ 的 maven-like 布局，
#   同名 jar 会互相覆盖，本地那份就被 Maven 上的顶掉了。而且复制的是 jar，
#   「classes 目录」形式的本地 class 会在导出时因同名冲突被丢弃。
#   所以这里绕开 sbt 的 fork，直接用 java 启动，classpath 完全可控。
set -euo pipefail
cd "$(dirname "$0")/.."

SPARK_SRC="${1:-}"
MAIN="${2:-demos.d1.HelloSpark}"

if [ -z "$SPARK_SRC" ]; then
  echo "用法: ./scripts/run-local.sh <spark 源码目录> [main class]" >&2
  echo "例:  ./scripts/run-local.sh \$HOME/Study/spark demos.d3.DebugTarget" >&2
  exit 1
fi

JAR="$SPARK_SRC/core/target/scala-2.12/spark-core_2.12-3.5.10.jar"
if [ ! -f "$JAR" ]; then
  echo "错误: 找不到 $JAR" >&2
  echo "先在 Spark 源码目录执行: sbt core/package" >&2
  exit 1
fi

if ! command -v java >/dev/null 2>&1; then
  echo "错误: 找不到 java。" >&2
  exit 1
fi

# 换名，避开与 Maven 上的同名 jar 冲突
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT
LOCAL_JAR="$TMP_DIR/spark-core-LOCAL.jar"
cp "$JAR" "$LOCAL_JAR"

echo ">>> 导出 classpath ..."
# sbt 的 export 输出里，classpath 是最后一行（以 / 开头，无 [info] 前缀）
CP="$(sbt -batch -Dsbt.color=false "export Runtime / fullClasspath" 2>/dev/null | grep -E '^/' | tail -1)"
if [ -z "$CP" ]; then
  echo "错误: 拿不到 classpath，先确认 sbt 能正常加载本项目。" >&2
  exit 1
fi

JVM_OPTS="$(tr '\n' ' ' < scripts/jvm-options.txt)"

echo ">>> 运行 $MAIN（Spark 来自本地编译产物）"
exec java $JVM_OPTS -cp "$LOCAL_JAR:$CP" "$MAIN" "$@"
