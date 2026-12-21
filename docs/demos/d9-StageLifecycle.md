# d9 · StageLifecycle

Stage 和 Task 造出来之后怎么活：三层嵌套、attempt 机制、失败时到底重跑什么。
源码：[`demos/d9/StageLifecycle.scala`](../../src/main/scala/demos/d9/StageLifecycle.scala)

## 怎么跑

```bash
./scripts/run.sh demos.d9.StageLifecycle
```

## 输出

```text
[d9] (血缘里的 RDD 分区数 = 4)
[d9] >> Job 0 提交 | stageIds=0,1
[d9] >> Stage 0 提交 | attempt=0 | tasks=4 | parents= | 调用栈=3 帧(首帧 org.apache.spark.rdd.RDD.map)
[d9]    >> Task 起 | stage=0 stageAttempt=0 | partition=0 taskAttempt=0
[d9]    >> Task 起 | stage=0 stageAttempt=0 | partition=1 taskAttempt=0
[d9]    >> Task 起 | stage=0 stageAttempt=0 | partition=2 taskAttempt=0
[d9]    >> Task 起 | stage=0 stageAttempt=0 | partition=3 taskAttempt=0
[d9]    << Task 止 | stage=0 stageAttempt=0 | partition=0 taskAttempt=0 | reason=Success | 49ms
[d9]    << Task 止 | stage=0 stageAttempt=0 | partition=1 taskAttempt=0 | reason=Success | 49ms
[d9]    << Task 止 | stage=0 stageAttempt=0 | partition=3 taskAttempt=0 | reason=Success | 10ms
[d9]    << Task 止 | stage=0 stageAttempt=0 | partition=2 taskAttempt=0 | reason=Success | 11ms
[d9] << Stage 0 完成 | attempt=0 | tasks=4
[d9] >> Stage 1 提交 | attempt=0 | tasks=4 | parents=0 | 调用栈=3 帧(首帧 org.apache.spark.rdd.RDD.count)
[d9]    >> Task 起 | stage=1 stageAttempt=0 | partition=0 taskAttempt=0
[d9]    >> Task 起 | stage=1 stageAttempt=0 | partition=1 taskAttempt=0
[d9]    >> Task 起 | stage=1 stageAttempt=0 | partition=2 taskAttempt=0
[d9]    >> Task 起 | stage=1 stageAttempt=0 | partition=3 taskAttempt=0
[d9]    << Task 止 | stage=1 stageAttempt=0 | partition=1 taskAttempt=0 | reason=Success | 28ms
[d9]    << Task 止 | stage=1 stageAttempt=0 | partition=0 taskAttempt=0 | reason=Success | 29ms
[d9]    << Task 止 | stage=1 stageAttempt=0 | partition=3 taskAttempt=0 | reason=Success | 3ms
[d9]    << Task 止 | stage=1 stageAttempt=0 | partition=2 taskAttempt=0 | reason=Success | 10ms
[d9] << Stage 1 完成 | attempt=0 | tasks=4
[d9] count = 3
[d9] >> Job 1 提交 | stageIds=2
[d9] >> Stage 2 提交 | attempt=0 | tasks=4 | parents= | 调用栈=3 帧(首帧 org.apache.spark.rdd.DoubleRDDFunctions.sum)
[d9]    >> Task 起 | stage=2 stageAttempt=0 | partition=0 taskAttempt=0
[d9]    >> Task 起 | stage=2 stageAttempt=0 | partition=1 taskAttempt=0
[d9]    >> Task 起 | stage=2 stageAttempt=0 | partition=2 taskAttempt=0
[d9]    >> Task 起 | stage=2 stageAttempt=0 | partition=3 taskAttempt=0
[d9]    << Task 止 | stage=2 stageAttempt=0 | partition=1 taskAttempt=0 | reason=Success | 5ms
[d9]    << Task 止 | stage=2 stageAttempt=0 | partition=0 taskAttempt=0 | reason=Success | 5ms
[d9]    << Task 止 | stage=2 stageAttempt=0 | partition=3 taskAttempt=0 | reason=Success | 2ms
[d9]    << Task 止 | stage=2 stageAttempt=0 | partition=2 taskAttempt=0 | reason=ExceptionFailure | 10ms
[d9]    >> Task 起 | stage=2 stageAttempt=0 | partition=2 taskAttempt=1
[d9]    << Task 止 | stage=2 stageAttempt=0 | partition=2 taskAttempt=1 | reason=Success | 1ms
[d9] << Stage 2 完成 | attempt=0 | tasks=4
[d9] 观察点：失败的 task 在**同一个 Stage attempt 内**重跑 ——
[d9]         taskAttempt 从 0 变成 1，Stage 的 attempt 始终是 0。
[d9] >> Job 2 提交 | stageIds=3
[d9] >> Stage 3 提交 | attempt=0 | tasks=1 | parents= | 调用栈=3 帧(首帧 org.apache.spark.rdd.RDD.first)
[d9]    >> Task 起 | stage=3 stageAttempt=0 | partition=0 taskAttempt=0
[d9]    << Task 止 | stage=3 stageAttempt=0 | partition=0 taskAttempt=0 | reason=Success | 3ms
[d9] << Stage 3 完成 | attempt=0 | tasks=1
[d9] first() = 1
[d9] 观察点：RDD 有 4 个分区，Stage 的 tasks=1 ——
[d9]         Task 数是「这个 Stage 要算几个分区」，不是「RDD 有几个分区」。
[d9] >> Job 0 提交 | stageIds=0
[d9] >> Stage 0 提交 | attempt=0 | tasks=4 | parents= | 调用栈=3 帧(首帧 org.apache.spark.rdd.DoubleRDDFunctions.sum)
[d9]    >> Task 起 | stage=0 stageAttempt=0 | partition=0 taskAttempt=0
[d9]    >> Task 起 | stage=0 stageAttempt=0 | partition=1 taskAttempt=0
[d9]    >> Task 起 | stage=0 stageAttempt=0 | partition=2 taskAttempt=0
[d9]    >> Task 起 | stage=0 stageAttempt=0 | partition=3 taskAttempt=0
[d9]    << Task 止 | stage=0 stageAttempt=0 | partition=1 taskAttempt=0 | reason=Success | 3ms
[d9]    << Task 止 | stage=0 stageAttempt=0 | partition=0 taskAttempt=0 | reason=Success | 4ms
[d9]    << Task 止 | stage=0 stageAttempt=0 | partition=3 taskAttempt=0 | reason=Success | 2ms
[d9]    << Task 止 | stage=0 stageAttempt=0 | partition=2 taskAttempt=0 | reason=ExceptionFailure | 3ms
[d9] << Stage 0 完成 | attempt=0 | tasks=4
[d9] 观察点：异常直接抛给 Driver，Stage 没重试 ——
[d9]         Job aborted due to stage failure: Task 2 in stage 0.0 failed 1 times,
```

最后一段是**另一个 SparkContext** 的运行（`local[2]`，没有第二个数字），
所以 Job id 从 0 重新开始。

## 解读

### 三层嵌套

一次 Action 的完整时间线是三层的：

```text
Job 提交 → Stage 提交 → Task 起 → Task 止 → Stage 完成
```

Stage 一提交就带着四个关键字段（`StageInfo` 上都有）：

| 字段 | 含义 | 场景 A 里看到的 |
|---|---|---|
| `attemptNumber` | 这是这个 Stage 的第几次尝试 | 0 |
| `numTasks` | 这个 Stage 要算几个分区 | 4 |
| `parentIds` | 父 Stage 的 id（= 血缘里的 shuffle 边界） | Stage 1 是 `0`，Stage 0 是空 |
| `details` | `callSite.longForm`，UI 上那条调用栈 | 3 帧 |

`details` 的首帧把第 04 篇 3.4 节那条结论**直接印出来了**：

- Stage 0 是 `ShuffleMapStage`，首帧是 `RDD.map` —— 它的 callSite 记的是**造那个 RDD 的那一行**；
- Stage 1 是 `ResultStage`，首帧是 `RDD.count` —— 它的 callSite 记的是**调 Action 的那一行**。

同一个 Job 里两种 Stage 显示不同的名字，原因就在这里。

### Task 数不是 RDD 的分区数

场景 C 用 `first()`：RDD 有 4 个分区，但 Stage 的 `numTasks = 1`。

因为 `ResultStage` 的 `numTasks` 来自它自己的 `partitions` 字段（`ResultStage.scala:38`），
而 `first()` 走 `take(1)`，只提交第 0 个分区。

所以准确的说法是：**Task 数 = 这个 Stage 要算的分区数**。
大部分时候它等于 RDD 的分区数，`first` / `lookup` / `take` 这类动作是例外。

### 两种 attempt，别搞混

输出里同时有 `stageAttempt` 和 `taskAttempt` 两个计数器，它们不是一回事：

| | 谁在加 | 什么时候加 | 后果 |
|---|---|---|---|
| `taskAttempt` | `TaskInfo` | 同一个 task 重跑 | 只重跑这一个分区 |
| `stageAttempt` | `StageInfo` | 整个 Stage 重来 | 全部 task 重跑 |

场景 B 里分区 2 的 task 第一次抛异常、第二次成功：
`taskAttempt` 从 0 变成 1，而 `stageAttempt` 始终是 0 —— **普通 task 失败只重跑那个 task**。

`stageAttempt` 什么时候才 +1？下游拉不到上游数据时（`FetchFailed`）。
那时上游 map 端的输出可能已经不完整，只能整个 Stage 重来。
这条路径本 demo 没复现，结论来自源码（`DAGScheduler.handleTaskFailure`）。

### 失败一次就挂：local 模式的重试上限是 1

场景 D 是对照组，把 master 换成 `local[2]`（没有第二个数字）。结果 task 失败一次，
Stage 直接挂掉，异常原样抛给 Driver，中间没有重试。

原因在 `SparkContext`（`SparkContext.scala:3109`、`:3139`）：

```scala
val MAX_LOCAL_TASK_FAILURES = 1
...
case LOCAL_N_REGEX(threads) =>
  val scheduler = new TaskSchedulerImpl(sc, MAX_LOCAL_TASK_FAILURES, isLocal = true)
```

而 `local[N, M]` 的 `M` 才是重试次数（`SparkContext.scala:3150`）：

```scala
case LOCAL_N_FAILURES_REGEX(threads, maxFailures) =>
  val scheduler = new TaskSchedulerImpl(sc, maxFailures.toInt, isLocal = true)
```

也就是说，**local 模式下 `spark.task.maxFailures`（默认 4）是不生效的**——
`local[N]` 用硬编码的 1，`local[N, M]` 用 M。集群模式（`spark://…`）才走配置项。

写 local 模式的容错测试时，不写第二个数字就等于「不许重试」。

## 关联

- `scheduler/Stage.scala` —— Stage 基类与字段
- `scheduler/ResultStage.scala` / `scheduler/ShuffleMapStage.scala` —— 两个子类
- `scheduler/DAGScheduler.scala:1482` —— `submitMissingTasks`，Task 就是在这儿造出来的
- `scheduler/TaskSetManager.scala:979` —— task 级的重试计数
- `SparkContext.scala:3109` —— `MAX_LOCAL_TASK_FAILURES = 1`

