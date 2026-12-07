# Demo 说明

每个 demo 的**完整输出**与**结论解读**。源码在 `src/main/scala/demos/`。

| Demo | 验证什么 |
|---|---|
| [`d1.HelloSpark`](../src/main/scala/demos/d1/HelloSpark.scala) | 环境、并行度、血缘 |
| [`d2.StageSplitDemo`](../src/main/scala/demos/d2/StageSplitDemo.scala) | Stage 如何被切分 |
| [`d3.DebugTarget`](../src/main/scala/demos/d3/DebugTarget.scala) | 断点落点、Task 在哪个线程跑 |
| [`d0.ClassSource`](../src/main/scala/demos/d0/ClassSource.scala) | 诊断：关键 class 实际从哪加载 |

---

## d0 · ClassSource

```bash
./scripts/run.sh demos.d0.ClassSource
```

### 输出

```
[where] RDD           -> file:/.../spark-core_2.12-3.5.10.jar
[where] SparkContext  -> file:/.../spark-core_2.12-3.5.10.jar
[where] TaskContext   -> file:/.../spark-core_2.12-3.5.10.jar
[where] --- java.class.path (前 5 项) ---
[where]   /.../bg-jobs/sbt_xxx/job-1/target/xxx/spark-demos_2.12-0.1.0.jar
[where]   /.../bg-jobs/sbt_xxx/target/xxx/scala-library.jar
[where]   /.../bg-jobs/sbt_xxx/target/xxx/spark-core_2.12-3.5.10.jar
```

### 用途

**断点命中不了、或改源码没效果时，先跑这个看 class 到底从哪来。**

用 `run-local.sh` 跑时会变成：

```
[where] RDD -> file:/tmp/xxx/spark-core-LOCAL.jar     ← 本地源码生效
```

原理见 [断点调试指南第 7 节](02-断点调试指南.md#7-让改过的-spark-源码生效)。

---

## d1 · HelloSpark

```bash
./scripts/run.sh demos.d1.HelloSpark
```

### 输出

```
[d1] executor id        = driver   // local 模式: Driver 自己, 非独立进程
[d1] defaultParallelism = 2   // 并发度: local[2] -> 2
[d1] 分区数(任务量)      = 4      // 4 个 Task, 挤在 2 个 core 上分两波跑
[d1] 血缘（Action 之前就能看到）:
(4) MapPartitionsRDD[2] at filter at HelloSpark.scala:40 []
 |  MapPartitionsRDD[1] at map at HelloSpark.scala:40 []
 |  ParallelCollectionRDD[0] at parallelize at HelloSpark.scala:23 []
[d1] sum = 3366.0
[d1] done. Spark UI: http://localhost:4040
```

### 解读

**① `executor id = driver`：local 模式下没有独立的 Executor 进程**

Executor 是**逻辑角色**（资源承载单元），不是进程。local 模式下它被建在 Driver 进程内部
（`new Executor(..., isLocal = true)`），所以 `ps` 里看不到 executor 进程，
但 UI 的 Executors 页会有一个 `id=driver` 的条目。

**② `defaultParallelism` 与「实际分区数」是两回事**

- `defaultParallelism` = 2，来自 `local[2]` 的 total cores → **并发度**
- 实际分区数 = 4，因为 `sc.parallelize(1 to 100, 4)` 显式指定了 4 → **任务量**

4 个 Task 挤在 2 个 core 上，分两波跑完。

**③ 为什么这行不用 `SparkListener` 拿**

`onExecutorAdded` 事件在 `SparkContext` 构造**期间**就 post 了，而 listener 是构造**之后**
才注册的——异步 dispatcher 早把事件处理完了，所以永远收不到。

可靠的办法是问 UI 要：`GET /api/v1/applications/<appId>/executors`。
或直接读配置——Spark 在构造时把 `spark.executor.id` 设成了 `"driver"`
（见 `SparkContext.scala:444`），这是 public API，比 listener 可靠。

**② 窄依赖 1:1 继承父分区数**

血缘里三个 RDD 的 `(4)` 完全一样 —— `map`/`filter` 生成的 `MapPartitionsRDD`
直接复用父 RDD 的 `partitions`，并行度不受算子影响。

**③ 血缘在 Action 之前就能看到**

`toDebugString` 是 public 方法，且**不触发计算**（惰性）。

**④ 血缘图的三种符号**

| 符号 | 含义 |
|---|---|
| `(4)` | 该 RDD 的分区数 |
| `\|` | 窄依赖 —— 父分区数据只流向一个子分区 |
| `+` | 宽依赖（Shuffle）—— 父分区数据要重新分发 |
| `[]` | 持久化信息（没 cache 时为空） |

---

---

## d2 · StageSplitDemo

```bash
./scripts/run.sh demos.d2.StageSplitDemo
```

### 输出

```
[d2] A 分区数 = 4   // 窄依赖 1:1 继承父分区数
[d2] >> Stage  0 提交 | sum at StageSplitDemo.scala:46 | taskNum= 4 | parents=
[d2] << Stage  0 完成 | sum at StageSplitDemo.scala:46 |  171 ms
[d2] A 结果   = 5096.0
[d2] B 分区数 = 4
[d2] >> Stage  1 提交 | map at StageSplitDemo.scala:49 | taskNum= 4 | parents=
[d2] << Stage  1 完成 | map at StageSplitDemo.scala:49 |   52 ms
[d2] >> Stage  2 提交 | sum at StageSplitDemo.scala:56 | taskNum= 4 | parents=1
[d2] << Stage  2 完成 | sum at StageSplitDemo.scala:56 |   33 ms
[d2] B 结果 = 100.0
[d2] >> Stage  3 提交 | map at StageSplitDemo.scala:49 | taskNum= 4 | parents=
[d2] << Stage  3 完成 | map at StageSplitDemo.scala:49 |   39 ms
[d2] >> Stage  4 提交 | sum at StageSplitDemo.scala:62 | taskNum= 4 | parents=3
[d2] << Stage  4 完成 | sum at StageSplitDemo.scala:62 |   16 ms
[d2] C 结果 = 100.0
[d2] 父 RDD 分区数         = 4
[d2] sc.defaultParallelism = 2    // = total cores = 2
[d2] reduceByKey 之后      = 4    // <- 上游分区数，不是 defaultParallelism
[d2] repartition(7) 之后    = 7   // 显式指定，就是 7
```

### 三种算子链的 Stage 结构

| 场景 | 算子链 | Stage | taskNum | parents |
|---|---|---|---|---|
| A | `map / filter / sum` | Stage 0 | 4 | 空 |
| B | `map / reduceByKey` | Stage 1 (map) | 4 | 空 |
| | | Stage 2 (sum) | 4 | **1** |
| C | `map / groupByKey / mapValues` | Stage 3 (map) | 4 | 空 |
| | | Stage 4 (sum) | 4 | **3** |

### 解读

**① Stage 的边界就是 Shuffle 边界**

A 没有 ShuffleDependency → 只有 1 个 ResultStage。
B/C 出现了 `ShuffleMapStage`，它一定排在 `ResultStage` 之前。

**② `parents` 直接给出父 Stage id**

`parents=1` / `parents=3` 就是「ShuffleMapStage 是 ResultStage 的父 Stage」的直接证据。

**③ 窄依赖不额外切 Stage**

C 场景里 `mapValues` 挂在 `groupByKey` 之上，是窄依赖（`|`），
所以它**没有单独切 Stage**，被合并进了 Stage 4。

**④ Shuffle 之后的分区数不一定是 `defaultParallelism`**

实测 `defaultParallelism = 2`（total cores），但 `reduceByKey` 出来是 **4**。
规则（`Partitioner.scala` 的 `defaultPartitioner`）：

- 显式设了 `spark.default.parallelism` → 用它
- 否则 → 取**上游 RDD 分区数的最大值**

**⑤ 没触发 Action 就看不到 Stage**

B/C 场景一开始只调 `toDebugString` 和 `getNumPartitions`，两者都**不触发计算**，
所以一个 Stage 都没有。加上 `values.sum()` 之后才真正提交 Job。

### 怎么观察 Stage

用的是 `SparkListener`（public API），不是翻日志字符串：

```scala
sc.addSparkListener(new SparkListener {
  override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = { ... }
  override def onStageCompleted(e: SparkListenerStageCompleted): Unit = { ... }
})
```

能直接拿到 `stageId`、`name`、`numTasks`、`parentIds`。
注意 `sc.setLogLevel("INFO")` 改不动被 `log4j2.properties` 显式配置的 logger。

---

---

## d3 · DebugTarget

```bash
./scripts/debug.sh demos.d3.DebugTarget
```

### 输出

```
[d3] ==== Driver 侧：准备构造 RDD ====
[d3] ==== 下面这行是闭包，断点会停在闭包内 ====
[d3] ==== Driver 侧：触发 Action ====
[d3] partition=0 thread=Executor task launch worker for task 0.0 in stage 0.0 (TID 0)
[d3] partition=1 thread=Executor task launch worker for task 1.0 in stage 0.0 (TID 1)
[d3] partition=2 thread=Executor task launch worker for task 2.0 in stage 0.0 (TID 2)
[d3] partition=3 thread=Executor task launch worker for task 3.0 in stage 0.0 (TID 3)
[d3] sum = 310.0
```

### 解读

**Task 跑在 Executor 的 worker 线程上，不在 Driver 主线程上。**

线程名形如 `Executor task launch worker for task 0.0 in stage 0.0 (TID 0)`。
搞清楚这件事，才知道断点该往哪下 —— Driver 侧的代码和 Executor 侧的代码
在 `local` 模式下虽然是同一个 JVM，但**线程不同**。

### 建议的断点位置

| 断点位置 | 能看到什么 |
|---|---|
| 本文件闭包内 | 分区号 `idx`、执行线程名、该分区的实际数据 |
| 本文件的 Action 处 | Driver 侧的 Task 调度现场 |
| Spark 源码 `rdd/RDD.scala` 的 `map` | 怎么造出 `MapPartitionsRDD` |
| Spark 源码 `executor/Executor.scala` 的 `class TaskRunner` | Task 的真正入口 |
| Spark 源码 `scheduler/DAGScheduler.scala` 的 `handleJobSubmitted` | Stage 划分入口 |
| Spark 源码 `scheduler/DAGScheduler.scala` 的 `getOrCreateParentStages` | 递归切 Stage 的地方 |

前置条件与 attach 步骤见 [断点调试指南](02-断点调试指南.md)。

---

---

## d4 · UiTour

```bash
./scripts/run.sh demos.d4.UiTour --keep-alive
```

### 输出

```
[d4] ① 触发第一个 Action
[d4]    UI -> Jobs 页: 会多出第一条 Job 记录
[d4]    看: Description 认得出是哪个 Action; Duration 是这次 Action 的耗时
[d4]    sum1 = 100010000
[d4] ② 触发一次 Shuffle
[d4]    UI -> Stages 页: 多出一个 Stage, 点进去看 DAG 图
[d4]    看: 上游 Stage 标着 Shuffle Write, 下游标着 Shuffle Read;
[d4]        两者的字节数必须相等 —— 这是 Shuffle 数据流的起点与终点
[d4]     Stage  1  shuffle写=  70459 B  shuffle读=      0 B
[d4]     Stage  2  shuffle写=      0 B  shuffle读=  70459 B
[d4]    sum2 = 50005000
[d4] ③ 缓存一个 RDD
[d4]    UI -> Storage 页: 多出一个 BlockManager, 列出被缓存的分区
[d4]    看: Cached Partitions 那一列; 内存不够时会往磁盘溢写
[d4]    sum3 = 50015000   (已缓存)
[d4]    再算一次会命中缓存: 50015000
[d4] ④ 看 Executor 的资源消耗
[d4]    UI -> Executors 页: 1 个 executor, id=driver, totalCores=2
[d4]    看: GC Time 涨得多说明内存压力大; Shuffle Read/Write 统计整个 JVM 的总量
[d4]    并发上限 = 2, 本次分区数 = 4
[d4] ⑤ 看配置的实际生效值
[d4]    UI -> Environment 页: 所有配置项 + Spark Properties + 系统属性
[d4]    看: 排查参数问题时, 这里比翻文档准 —— 它显示的是真正生效的值
[d4]    例: spark.executor.id = driver
[d4]    例: spark.default.parallelism = <未设置>
[d4] 导览结束。UI 上还能看: 每个 Task 的耗时分布、失败重试记录、
[d4] Driver/Executor 的 stderr 日志、环境变量、Spark Properties 全量。
```

### 解读

**① Jobs 页：一个 Action 一条 Job**

UI 上会看到 4 条 Job。其中带 Shuffle 的那条 `stageIds` 有两个、Task 数翻倍——
「有 Shuffle 就多切一个 Stage」在这里是看得见的。

**② Stages 页：Shuffle 写与读的字节数必须相等**

```
Stage  1  shuffle写=  70459 B  shuffle读=      0 B
Stage  2  shuffle写=      0 B  shuffle读=  70459 B
```

这两个数字 UI 上也有，只是拆到了每个 Task 行里。写和读相等，说明 Shuffle 数据流的
起点与终点对得上；对不上就说明中间出了问题。

demo 的 listener 输出**不用 `stageInfo.name`** —— 它带源码行号，代码一挪文档就过时了。

**③ Storage 页：缓存了什么**

```
MapPartitionsRDD  分区数=4  已缓存=4  storageLevel=Memory Deserialized 1x Replicated  memUsed=40064B  diskUsed=0B
```

**④ Executors 页**

1 个 executor，`id=driver`，`totalCores=2`，`maxTasks=2`。

**⑤ Environment 页：参数的实际生效值**

排查参数问题时这里比翻文档准——它显示的是真正生效的值。
注意 `spark.default.parallelism` 显示「未设置」：没显式配时 Spark 用的是 totalCores 的默认值。

## 附：怎么看 Spark UI

demo 默认跑完就退出，UI 也就没了。两层原因：

1. `sc.stop()` 一执行，UI 立刻关闭
2. 光「不调 `sc.stop()`」也留不住 —— Spark 的 Jetty 线程池是 **daemon 线程**，
   `main` 返回后 JVM 直接结束，shutdown hook 随即把 UI 关掉

（实测过：去掉 `sc.stop()` 后 sbt 照样立刻退出，进程不残留。）

所以要**显式阻塞主线程**。加 `--keep-alive` 即可：

```bash
./scripts/run.sh demos.d1.HelloSpark --keep-alive
open http://localhost:4040
```

它会在 `sc.stop()` 之前调 `DemoKit.keepAliveIfRequested(args)`：
起一个本地 HTTP 服务并把主线程挂在 `CountDownLatch` 上，直到收到关闭请求。

### 两个端点

| 端点 | 返回 | 用途 |
|---|---|---|
| `GET /health` | `200 ok` | 探活。脚本/CI 可以据此判断 demo 是否就绪 |
| `GET /shutdown` | `200 shutting down` | 关闭。解除主线程阻塞，demo 走完 `sc.stop()` 正常收尾退出 |

```bash
$ curl -s http://localhost:4041/health
ok
$ curl -s http://localhost:4041/shutdown
shutting down
```

端口默认 **4041**（4040 被 Spark UI 占了），可指定：

```bash
./scripts/run.sh demos.d1.HelloSpark --keep-alive=4042
```

### 两个实现细节

**① HTTP 线程池必须是 daemon 线程**

用 `Executors.newSingleThreadExecutor()` 默认建的是**非 daemon** 线程，
它会一直撑着 JVM —— 结果是 `/shutdown` 调了、UI 也关了，但进程不退出。
所以显式设了 `setDaemon(true)`，并在收尾时 `executor.shutdownNow()`。

**② 用 JDK 自带的 `com.sun.net.httpserver`**

零额外依赖。它在 `jdk.httpserver` 模块里，该模块 `exports com.sun.net.httpserver`，
所以 classpath 应用直接能用，**不需要 `--add-modules`**。

### 不想用 HTTP 的话

发行版的 `spark-shell` 也不退出，UI 同样是常驻的，适合随手试算子：

```bash
$SPARK_DIST/bin/spark-shell --master 'local[2]'
```

### 用 REST API 拿数据，比翻 HTML 页面方便

Spark UI 自带 REST API，程序化取内部状态：

```bash
curl -s http://localhost:4040/api/v1/applications
```

```json
[ {
  "id" : "local-1796625999791",
  "name" : "d1-hello",
  "appSparkVersion" : "3.5.10",
  "completed" : false,
  ...
} ]
```

常用端点：

| 端点 | 内容 |
|---|---|
| `/api/v1/applications` | 所有 application |
| `/api/v1/applications/{appId}/jobs` | job 列表 |
| `/api/v1/applications/{appId}/stages` | stage 列表（能看到 numTasks、parents） |
| `/api/v1/applications/{appId}/stages/{stageId}` | stage 的 DAG 图 |
| `/api/v1/applications/{appId}/environment` | 完整的 Spark 配置（所有参数及其默认值） |

`environment` 那个端点特别有用 —— 能看到所有配置项的**实际生效值**，
排查参数问题时比翻文档快得多。

### 或者用发行版的 spark-shell

发行版的 REPL 不退出，UI 也是常驻的，适合随手试算子：

```bash
$SPARK_DIST/bin/spark-shell --master 'local[2]'
```

---
