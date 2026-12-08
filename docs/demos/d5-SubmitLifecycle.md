# d5 · SubmitLifecycle

作业生命周期：Driver 跑在哪个进程里。同一个 jar，换提交方式，Driver 就换了进程。

源码：[`demos/d5/SubmitLifecycle.scala`](../../src/main/scala/demos/d5/SubmitLifecycle.scala)

这个 demo 不走 `sbt run`，而是**打包后用 `spark-submit` 提交**——因为它要回答的问题是
「我的 Driver 到底跑在哪个进程里」，用 IDE 跑就永远只有一个答案。

```bash
# 打包
sbt package

# client 模式：提交用的 JVM 就是 Driver
$SPARK_DIST/bin/spark-submit --master 'local[2]' \
  --class demos.d5.SubmitLifecycle target/scala-2.12/spark-demos_2.12-0.1.0.jar
```

### 输出（client 模式）

```
[d5]     0 ms  ① 用户 main 开始（此刻 SparkContext 还不存在）
[d5] --- 进程身份 ---
[d5] PID              = 53687
[d5] sun.java.command = org.apache.spark.deploy.SparkSubmit
                         --master local[2] --class demos.d5.SubmitLifecycle ...jar
[d5] SPARK_SUBMIT 属性 = true
[d5] 类加载器链        = MutableURLClassLoader -> AppClassLoader -> PlatformClassLoader
[d5] spark.master           = local[2]
[d5] spark.submit.deployMode = client
[d5]     6 ms  ② new SparkContext 之前
[d5]   761 ms  ③ new SparkContext 之后（DAGScheduler / TaskScheduler 已就绪）
[d5]   855 ms  ⑤ parallelize 完成（只是建血缘，不触发执行）
[d5]  1158 ms    Task 0.1 结束，耗时 81 ms
[d5]  1162 ms  ⑥ Action 完成，sum = 10070.0
[d5]  1258 ms  ⑦ sc.stop() 完成，Driver 退出
```

### 输出（standalone cluster 模式）

先起集群，再以 cluster 模式提交。集群用 `start-standalone.sh` 起——它会等 master 就绪、
worker 注册成功才返回，省掉「提交太快报 `requires more resource`」的来回：

```bash
export SPARK_DIST=/path/to/spark-3.5.10-bin-hadoop3
./scripts/start-standalone.sh start          # 默认 4 core / 4g
./scripts/start-standalone.sh status         # 看 master/worker 状态

$SPARK_DIST/bin/spark-submit --master "spark://$HOST:7077" --deploy-mode cluster \
  --driver-memory 512m --executor-memory 512m \
  --class demos.d5.SubmitLifecycle target/scala-2.12/spark-demos_2.12-0.1.0.jar

./scripts/start-standalone.sh stop
```

`SPARK_DIST` 指的是一份 **Spark 发行版**（不是源码树），
下载与校验步骤见 [本地环境搭建](../01-本地环境搭建.md#8-spark-发行版从哪来)。

提交进程打印完 `Driver successfully submitted` 就退出了；Driver 的输出在
`$SPARK_DIST/work/driver-*/stdout` 里：

```
[d5] PID              = 73587
[d5] sun.java.command = org.apache.spark.deploy.worker.DriverWrapper
                         spark://Worker@...:49655 /.../work/driver-xxx/app.jar demos.d5.SubmitLifecycle
[d5] SPARK_SUBMIT 属性 = null
[d5] spark.submit.deployMode = cluster
[d5]  6253 ms    Task 0.0 结束，耗时 227 ms
[d5]  6256 ms  ⑥ Action 完成，sum = 10070.0
```

### 解读

**同一个 jar，只换提交方式，Driver 就换了进程。**

| 观察项 | client | standalone cluster |
|---|---|---|
| 跑用户 main 的 JVM 主类 | `org.apache.spark.deploy.SparkSubmit` | `org.apache.spark.deploy.worker.DriverWrapper` |
| `SPARK_SUBMIT` 系统属性 | `true` | `null` |
| Driver PID | = 提交进程 | 独立进程 |
| 提交进程生命周期 | 跑完 main 才退出 | 提交完立刻退出 |

**cluster 模式慢 5 秒，不是代码慢**——是要现起一个 Executor JVM。

**Worker 资源要按「Driver + Executor」一起算**：standalone cluster 模式下 Driver
就跑在 Worker 进程里，启动时先扣掉 1 core + 1g 内存。Worker 只给 2c/1g 时，
Executor 永远起不来，Master 会打
`requires more resource than any of Workers could have`。

**跑发行版时 `SPARK_HOME` 要指回发行版目录**，否则脚本会去找源码树的
`assembly/target/scala-2.12/jars` 然后直接报错退出。

**JDK 17 下，Worker 拉起的 Driver/Executor 拿不到 `--add-opens`**：Spark 自己的
launcher（`spark-class`）会把这组参数加给它拉起的 JVM，但 standalone 的 Worker
拉起 Driver/Executor 时是**自己拼 java 命令行**的，不带这些参数——
结果 driver 一建 SparkContext 就
`IllegalAccessError: cannot access class sun.nio.ch.DirectBuffer`。
`start-standalone.sh` 用 `JAVA_TOOL_OPTIONS` 把 `scripts/jvm-options.txt` 传下去，
四个 JVM（master / worker / driver / executor）就都带上了。
