# d11 · SchedulerTrace

DAGScheduler 的调度链路：谁在跑、谁在等、状态怎么流转。
源码：[`demos/d11/SchedulerTrace.scala`](../../src/main/scala/demos/d11/SchedulerTrace.scala)

## 怎么跑

```bash
./scripts/run.sh demos.d11.SchedulerTrace
```

算子链是 `parallelize(1 to 64, 16).map(x => (x % 4, x)).reduceByKey(_ + _, 4).count()`，
所以有两个 Stage：Stage 0 是 `ShuffleMapStage`，Stage 1 是 `ResultStage`。
有 shuffle 才有「父 Stage 还没完成、子 Stage 先等着」这个状态可看。

## 三条证据线

| 线 | 回答的问题 | 怎么拿的 | 可靠性 |
|---|---|---|---|
| 实时抓栈 | 此刻是哪个线程、卡在哪一类事情上 | 主线程紧循环读 `Thread.getAllStackTraces()` | 采样会漏掉短窗口 |
| 决策日志 | 调度器按什么顺序做了哪些决定 | log4j2 appender 拦下 DAGScheduler 的 INFO 日志，连线程名一起记 | 确定 |
| 事件时间线 | Job / Stage / Task 事件按什么顺序到达 | SparkListener | 确定 |

**顺序要靠决策日志和事件时间线，不能靠抓栈。**
抓栈是采样的：一次调用只占几十微秒，落点在哪一帧也不确定，
同一次运行里捕获到的阶段数都可能不一样。日志和事件是调度器自己写出来的，
顺序就是它做决策的顺序。

## 输出

```text
[d11] 用户线程 01 清闭包 → SparkContext.clean → ClosureCleaner$.clean
[d11] 用户线程 02 试序列化 → SparkContext.clean → ClosureCleaner$.ensureSerializable
[d11] 用户线程 03 提交 Job → DAGScheduler.submitJob
[d11] 用户线程 04 阻塞等结果 → ThreadUtils$.awaitReady → DAGScheduler.runJob
[d11] 调度器线程 01 受理 Job，造 Stage → DAGScheduler.createResultStage
[d11] 调度器线程 02 查父 Stage，定先后顺序 → DAGScheduler.getMissingParentStages
[d11] 调度器线程 03 把 Task 交给任务调度器 → DAGScheduler.submitMissingTasks
[d11] 调度器线程 04 收 Task 结果 → DAGScheduler.updateAccumulators
[d11] 调度器线程 05 父 Stage 收尾，唤醒子 Stage → DAGScheduler.processShuffleMapStageCompletion
[d11] 调度器线程 06 Job 结束，清理状态 → DAGScheduler.cleanupStateForJobAndIndependentStages
[d11] 采样 2548 次，命中阶段：用户线程 4 个、调度器线程 6 个
[d11] DAGScheduler 的决策日志（按发生顺序；线程列是打这条日志的线程）
  01  scheduler  Registering RDD 1 (map at SchedulerTrace.scala:244) as input to shuffle 0
  02  scheduler  Got job 0 (count at SchedulerTrace.scala:249) with 4 output partitions
  03  scheduler  Final stage: ResultStage 1 (count at SchedulerTrace.scala:249)
  04  scheduler  Parents of final stage: List(ShuffleMapStage 0)
  05  scheduler  Missing parents: List(ShuffleMapStage 0)
  06  scheduler  Submitting ShuffleMapStage 0 (MapPartitionsRDD[1] at map at SchedulerTrace.scala:244), which has no missing pa …
  07  scheduler  Submitting 16 missing tasks from ShuffleMapStage 0 (MapPartitionsRDD[1] at map at SchedulerTrace.scala:244) (f …
  08  scheduler  ShuffleMapStage 0 (map at SchedulerTrace.scala:244) finished in 0.337 s
  09  scheduler  looking for newly runnable stages
  10  scheduler  running: Set()
  11  scheduler  waiting: Set(ResultStage 1)
  12  scheduler  failed: Set()
  13  scheduler  Submitting ResultStage 1 (ShuffledRDD[2] at reduceByKey at SchedulerTrace.scala:245), which has no missing par …
  14  scheduler  Submitting 4 missing tasks from ResultStage 1 (ShuffledRDD[2] at reduceByKey at SchedulerTrace.scala:245) (fir …
  15  scheduler  ResultStage 1 (count at SchedulerTrace.scala:249) finished in 0.064 s
  16  scheduler  Job 0 is finished. Cancelling potential speculative or zombie tasks for this job
  17  user       Job 0 finished: count at SchedulerTrace.scala:249, took 0.490856 s
[d11] 事件时间线（SparkListener 回调线程，与调度器线程不是同一个）
  + 167 ms  JobStart         job=0  stageIds=0,1
  + 176 ms  StageSubmitted   stage=0  attempt=0  numTasks=16  parents=
  + 439 ms  TaskEnd x16  stage=0  reason=Success
  + 514 ms  StageCompleted   stage=0  attempt=0
  + 518 ms  StageSubmitted   stage=1  attempt=0  numTasks=4  parents=0
  + 569 ms  TaskEnd x4   stage=1  reason=Success
  + 582 ms  StageCompleted   stage=1  attempt=0
  + 584 ms  JobEnd           job=0  JobSucceeded
```

（行号指向 demo 源码；耗时每次跑都会变。）

序号统一用两位 ASCII 数字——`①` 到 `⑫` 这类带圈数字在等宽字体里宽度不一致，
`⑩` 之后尤其明显，贴进文档排版会散。

## 解读

### 线程：谁在跑、谁在等

用户线程四步走完就阻塞在 `awaitReady`：

```text
[d11] 用户线程 04 阻塞等结果 → ThreadUtils$.awaitReady → DAGScheduler.runJob
```

`DAGScheduler.runJob`（`DAGScheduler.scala:977`）提交完就等：

```scala
val waiter = submitJob(rdd, func, partitions, callSite, resultHandler, properties)
ThreadUtils.awaitReady(waiter.completionFuture, Duration.Inf)
```

`completionFuture` 是 `JobWaiter` 里的一个 `Promise`（`JobWaiter.scala:40`、`:45`）。
**用户线程从此不再碰任何调度状态**，只是等这个 Promise 被兑现。

### 线程归属：决策日志的线程列

决策日志的线程列是这份输出里最硬的一条证据：

- 第 1 到 16 条全是 `scheduler`，也就是 `dag-scheduler-event-loop`；
- 第 17 条是 `user`，因为 `Job 0 finished` 是 `DAGScheduler.runJob` 打的，
  它跑在用户线程上。

也就是说：**除了一句收尾的话，所有会改变调度状态的动作都出自同一根线程。**
日志是调度器自己写的，谁打的这条日志，就是谁做的这个决策。

### 状态机：父 Stage 没完成，子 Stage 就等着

```text
  05  scheduler  Missing parents: List(ShuffleMapStage 0)
  06  scheduler  Submitting ShuffleMapStage 0 ..., which has no missing parents
  ...
  11  scheduler  waiting: Set(ResultStage 1)
  ...
  13  scheduler  Submitting ResultStage 1 ..., which has no missing parents
```

- 第 5 行：结果 Stage 的父 Stage 是 `ShuffleMapStage 0`，还没跑；
- 第 6 行：所以先提交父 Stage；
- 第 11 行：结果 Stage 待在 `waitingStages` 里；
- 第 13 行：父 Stage 收工后，`submitWaitingChildStages` 把它捞出来提交。

事件时间线是同一件事的另一个视角：

```text
  + 167 ms  JobStart         job=0  stageIds=0,1
  ...
  + 514 ms  StageCompleted   stage=0  attempt=0
  + 518 ms  StageSubmitted   stage=1  attempt=0  numTasks=4  parents=0
```

`JobStart` 的 `stageIds=0,1` 说明两个 Stage 在 Job 提交时就一起造好了；
而 `StageSubmitted stage=1` 出现在 `StageCompleted stage=0` 之后，
说明子 Stage 是父 Stage 跑完才被提交的。

### 失败在哪一级重试

本 demo 只跑成功路径。失败的三层（task 异常 / Executor 挂掉 / `FetchFailed`）
各自的重试粒度见 `d9.StageLifecycle` 与 `d10.StageRetry`。

## 关联

- `scheduler/DAGScheduler.scala:3026` —— `DAGSchedulerEventProcessLoop`，线程名在这儿定的
- `scheduler/DAGScheduler.scala:3042` —— `doOnReceive`，事件到处理函数的分派表
- `scheduler/DAGScheduler.scala:1392` —— `submitStage`，waiting / running / failed 三个出口
- `scheduler/DAGScheduler.scala:1482` —— `submitMissingTasks`，Stage 变成 TaskSet 的地方
- `scheduler/DAGScheduler.scala:977` —— `runJob`，用户线程阻塞在那儿
- `scheduler/JobWaiter.scala:40` / `:62` —— Promise 的创建与兑现
