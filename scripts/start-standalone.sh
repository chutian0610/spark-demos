#!/usr/bin/env bash
# 起一个本地 standalone 集群（master + worker），给 d5 的 cluster 模式用。
#
# 用法:
#   ./scripts/start-standalone.sh start [--cores 4] [--memory 4g]
#   ./scripts/start-standalone.sh status
#   ./scripts/start-standalone.sh stop
#
# 需要一份 Spark 发行版（jars 目录齐全）。用 SPARK_DIST 指定：
#   SPARK_DIST=/path/to/spark-3.5.10-bin-hadoop3 ./scripts/start-standalone.sh start
#
# 为什么不用发行版自带的 sbin/start-master.sh:
#   那套脚本靠 ssh 把 worker 拉起来，本机没配 ssh key 时会失败。
#   这里直接用 spark-class 拉起两个进程，pid 记在本仓库 .standalone/ 下，方便 stop。
set -euo pipefail
cd "$(dirname "$0")/.."

RUN_DIR="$PWD/.standalone"
LOG_DIR="$RUN_DIR/logs"

CORES=4
MEMORY=4g
MASTER_PORT=7077
MASTER_WEBUI=8080
WORKER_WEBUI=8081
ACTION="${1:-start}"

while [ $# -gt 0 ]; do
  case "$1" in
    --cores) CORES="$2"; shift 2 ;;
    --memory) MEMORY="$2"; shift 2 ;;
    --port) MASTER_PORT="$2"; shift 2 ;;
    --webui-port) MASTER_WEBUI="$2"; WORKER_WEBUI="$3"; shift 3 ;;
    *) break ;;
  esac
done

if [ -z "${SPARK_DIST:-}" ]; then
  echo "错误: 未设置 SPARK_DIST。" >&2
  echo "      Spark 发行版（不是本仓库）里才有 jars 目录，需要它来起 master/worker。" >&2
  echo "      例: SPARK_DIST=\$HOME/Study/spark-3.5.10-bin-hadoop3 ./scripts/start-standalone.sh start" >&2
  exit 1
fi

SPARK_CLASS="$SPARK_DIST/bin/spark-class"
if [ ! -x "$SPARK_CLASS" ]; then
  echo "错误: $SPARK_CLASS 不存在或不可执行，检查 SPARK_DIST 指向的目录。" >&2
  exit 1
fi
if [ ! -d "$SPARK_DIST/jars" ]; then
  echo "错误: $SPARK_DIST/jars 不存在 —— 这不像一份 Spark 发行版。" >&2
  exit 1
fi

# JDK 17 的模块封装：Spark 的 StorageUtils 要访问 sun.nio.ch.DirectBuffer。
# Spark 自己的 launcher（spark-class）会把这组 --add-opens 加给它拉起的 JVM，
# 但 standalone 的 Worker 拉起 Driver/Executor 时是**自己拼 java 命令行的**，
# 不会带这些参数 —— 结果就是 driver 一建 SparkContext 就 IllegalAccessError。
# JAVA_TOOL_OPTIONS 会被所有子 JVM 继承，这里用它把这组参数传下去。
if [ -z "${JAVA_TOOL_OPTIONS:-}" ]; then
  JAVA_TOOL_OPTIONS="$(tr '\n' ' ' < scripts/jvm-options.txt)"
  export JAVA_TOOL_OPTIONS
  echo ">>> 已按 scripts/jvm-options.txt 设置 JAVA_TOOL_OPTIONS（JDK 17 必需）"
fi

# master 绑定的是 Utils.localHostName() 解析出来的地址，不是 127.0.0.1。
# 所以 worker 连 master、提交应用时都必须用主机名，用 127.0.0.1 会连不上。
HOST="$(hostname)"

master_pid() { [ -f "$RUN_DIR/master.pid" ] && cat "$RUN_DIR/master.pid" || echo ""; }
worker_pid() { [ -f "$RUN_DIR/worker.pid" ] && cat "$RUN_DIR/worker.pid" || echo ""; }

alive() { [ -n "$1" ] && kill -0 "$1" 2>/dev/null; }

# 启动一个脱离当前终端的后台进程，打印它的 pid。
# macOS 没有 setsid，用 python3 的 os.setsid 起一个新会话 —— 这样脚本退出后
# master/worker 仍然存活，不会被父进程的清理顺带走。
spawn_detached() {
  local logfile="$1"; shift
  if command -v setsid >/dev/null 2>&1; then
    setsid nohup "$@" > "$logfile" 2>&1 &
  elif command -v python3 >/dev/null 2>&1; then
    python3 - "$logfile" "$@" <<'PY' &
import os, sys
logfile, cmd = sys.argv[1], sys.argv[2:]
os.setsid()
out = os.open(logfile, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o644)
os.dup2(out, 1)
os.dup2(out, 2)
devnull = os.open(os.devnull, os.O_RDONLY)
os.dup2(devnull, 0)
os.execvp(cmd[0], cmd)
PY
  else
    nohup "$@" > "$logfile" 2>&1 &
  fi
  echo $!
}

cmd_start() {
  if alive "$(master_pid)"; then
    echo ">>> master 已在运行（pid $(master_pid)），先 stop 再 start" >&2
    exit 1
  fi

  mkdir -p "$LOG_DIR"
  # 清空上一轮的日志 —— 否则下面的「等就绪」会匹配到旧内容直接返回
  : > "$LOG_DIR/master.log"
  : > "$LOG_DIR/worker.log"

  echo ">>> 启动 master: spark://$HOST:$MASTER_PORT"
  spawn_detached "$LOG_DIR/master.log" "$SPARK_CLASS" org.apache.spark.deploy.master.Master \
    --host "$HOST" --port "$MASTER_PORT" --webui-port "$MASTER_WEBUI" \
    > "$RUN_DIR/master.pid"

  # 等 master 起完（它的 RPC 端口要监听起来）
  for _ in $(seq 1 30); do
    grep -q "I have been elected leader" "$LOG_DIR/master.log" 2>/dev/null && break
    sleep 1
  done
  if ! grep -q "I have been elected leader" "$LOG_DIR/master.log" 2>/dev/null; then
    echo "错误: master 没能在 30 秒内就绪，看 $LOG_DIR/master.log" >&2
    exit 1
  fi

  echo ">>> 启动 worker: $CORES core / $MEMORY（worker UI 端口 $WORKER_WEBUI）"
  spawn_detached "$LOG_DIR/worker.log" "$SPARK_CLASS" org.apache.spark.deploy.worker.Worker \
    --cores "$CORES" --memory "$MEMORY" --webui-port "$WORKER_WEBUI" \
    "spark://$HOST:$MASTER_PORT" \
    > "$RUN_DIR/worker.pid"

  # 等 worker 注册成功 —— 注册之前提交 cluster 应用会失败
  for _ in $(seq 1 30); do
    grep -q "Successfully registered with master" "$LOG_DIR/worker.log" 2>/dev/null && break
    sleep 1
  done
  if ! grep -q "Successfully registered with master" "$LOG_DIR/worker.log" 2>/dev/null; then
    echo "错误: worker 没能在 30 秒内注册上，看 $LOG_DIR/worker.log" >&2
    exit 1
  fi

  echo ">>> 就绪"
  echo "    master UI : http://$HOST:$MASTER_WEBUI"
  echo "    worker UI : http://$HOST:$WORKER_WEBUI"
  echo "    master RPC: spark://$HOST:$MASTER_PORT"
  echo "    日志      : $LOG_DIR/"
  echo
  echo "现在可以提交 cluster 模式的应用："
  echo "  $SPARK_DIST/bin/spark-submit --master spark://$HOST:$MASTER_PORT \\"
  echo "    --deploy-mode cluster --driver-memory 512m --executor-memory 512m \\"
  echo "    --class demos.d5.SubmitLifecycle target/scala-2.12/spark-demos_2.12-0.1.0.jar"
  echo
  echo "（driver 跑在 worker 进程里，会先占掉 1 core + driver-memory，"
  echo "  所以 worker 别给太小，否则 executor 起不来）"
}

cmd_status() {
  local mp wp
  mp="$(master_pid)"; wp="$(worker_pid)"
  if alive "$mp"; then echo "master: 运行中 (pid $mp)"; else echo "master: 未运行"; fi
  if alive "$wp"; then echo "worker: 运行中 (pid $wp)"; else echo "worker: 未运行"; fi
  if [ -f "$LOG_DIR/master.log" ]; then
    echo "--- master 最近几行 ---"
    grep -E "Registering worker|Registered app|Launching driver|Start scheduling" \
      "$LOG_DIR/master.log" | tail -5 || true
  fi
}

cmd_stop() {
  local pid
  for pid in "$(worker_pid)" "$(master_pid)"; do
    if alive "$pid"; then
      echo ">>> 停止 pid $pid"
      kill "$pid" 2>/dev/null || true
    fi
  done
  sleep 2
  for pid in "$(worker_pid)" "$(master_pid)"; do
    alive "$pid" && kill -9 "$pid" 2>/dev/null || true
  done
  rm -f "$RUN_DIR/master.pid" "$RUN_DIR/worker.pid"
  echo ">>> 已停止（日志保留在 $LOG_DIR/）"
}

case "$ACTION" in
  start) cmd_start ;;
  stop) cmd_stop ;;
  status) cmd_status ;;
  *)
    echo "用法: ./scripts/start-standalone.sh {start|stop|status} [--cores 4] [--memory 4g]" >&2
    exit 1
    ;;
esac
