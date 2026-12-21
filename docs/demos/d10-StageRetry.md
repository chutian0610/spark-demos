# d10 · StageRetry

Stage 级重试：上游数据没了，整个 Stage 重来 —— Stage 的 attempt 因此 +1。
源码：[`demos/d10/StageRetry.scala`](../../src/main/scala/demos/d10/StageRetry.scala)

## 怎么跑

这个 demo 需要一个**真的集群**：driver 连到 standalone master，executor 跑在集群里。
同一个 JVM 里同时只能有一个 SparkContext，所以 driver 用 client 模式，
executor 仍然是集群里的独立进程 —— 这正是 FetchFailed 需要的前提。

```bash
# 打包 + 起一个本地 standalone 集群
sbt package
SPARK_DIST=$HOME/Study/spark-3.5.10-bin-hadoop3 ./scripts/start-standalone.sh start

# 提交
JAR=target/scala-2.12/spark-demos_2.12-0.1.0.jar
$SPARK_DIST/bin/spark-submit --master "spark://$(hostname):7077" \
  --deploy-mode client --jars $JAR \
  --class demos.d10.StageRetry \
  --driver-memory 512m --executor-memory 512m \
  $JAR "spark://$(hostname):7077"

./scripts/start-standalone.sh stop
```

> **`--jars` 不能省。** standalone 模式下 executor 的 classpath 只有 Spark 发行版的 jars，
> 应用 jar 不会自动进去。少了它，executor 反序列化闭包时会炸：
>
> ```text
> java.lang.ClassCastException: cannot assign instance of java.lang.invoke.SerializedLambda
> to field org.apache.spark.rdd.MapPartitionsRDD.f of type scala.Function3
> ```
>
> 报错看着像序列化机制的问题，实际是「executor 上找不到声明 lambda 的那个类」。
> `--jars` 把应用 jar 送到集群，executor 才能加载它。

## 输出

```text
[d10] master = spark://U-P2F7JRFG-1744.local:7077
[d10] >> Stage 0 提交 | attempt=0 | tasks=8 | parents=
[d10]    << Task 止 | stage=0 stageAttempt=0 | partition=0 | executor=2 | reason=Success
[d10]    << Task 止 | stage=0 stageAttempt=0 | partition=2 | executor=0 | reason=Success
[d10]    << Task 止 | stage=0 stageAttempt=0 | partition=4 | executor=2 | reason=Success
[d10]    << Task 止 | stage=0 stageAttempt=0 | partition=1 | executor=3 | reason=Success
[d10] >>> 杀掉 executor 2（它上面写好的 shuffle 输出会一起消失）
[d10]    << Task 止 | stage=0 stageAttempt=0 | partition=5 | executor=0 | reason=Success
[d10]    << Task 止 | stage=0 stageAttempt=0 | partition=6 | executor=2 | reason=Success
[d10]    << Task 止 | stage=0 stageAttempt=0 | partition=3 | executor=1 | reason=Success
[d10]    << Task 止 | stage=0 stageAttempt=0 | partition=7 | executor=3 | reason=Success
[d10] << Stage 0 完成 | attempt=0 | tasks=8
[d10] >> Stage 1 提交 | attempt=0 | tasks=8 | parents=0
[d10]    << Task 止 | stage=1 stageAttempt=0 | partition=2 | executor=0 | reason=Success
[d10]    << Task 止 | stage=1 stageAttempt=0 | partition=3 | executor=0 | reason=Success
[d10]    << Task 止 | stage=1 stageAttempt=0 | partition=4 | executor=0 | reason=Success
[d10]    << Task 止 | stage=1 stageAttempt=0 | partition=1 | executor=3 | reason=FetchFailed
[d10] << Stage 1 完成 | attempt=0 | tasks=8
[d10]    << Task 止 | stage=1 stageAttempt=0 | partition=0 | executor=1 | reason=FetchFailed
[d10]    << Task 止 | stage=1 stageAttempt=0 | partition=5 | executor=0 | reason=Success
[d10]    << Task 止 | stage=1 stageAttempt=0 | partition=7 | executor=1 | reason=Success
[d10]    << Task 止 | stage=1 stageAttempt=0 | partition=6 | executor=3 | reason=Success
[d10] >> Stage 0 提交 | attempt=1 | tasks=3 | parents=
[d10]    << Task 止 | stage=0 stageAttempt=1 | partition=0 | executor=3 | reason=Success
[d10]    << Task 止 | stage=0 stageAttempt=1 | partition=4 | executor=0 | reason=Success
[d10]    << Task 止 | stage=0 stageAttempt=1 | partition=6 | executor=1 | reason=Success
[d10] << Stage 0 完成 | attempt=1 | tasks=3
[d10] >> Stage 1 提交 | attempt=1 | tasks=2 | parents=0
[d10]    << Task 止 | stage=1 stageAttempt=1 | partition=1 | executor=3 | reason=Success
[d10]    << Task 止 | stage=1 stageAttempt=1 | partition=0 | executor=0 | reason=Success
[d10] << Stage 1 完成 | attempt=1 | tasks=2
[d10] count = 2
```

## 解读

### 怎么造出 FetchFailed

1. 作业是 `parallelize(16, 8) → map → reduceByKey`，map 端写 8 份 shuffle 输出；
2. 第一个 map task 跑完（输出已经写盘），记下它所在的 executor（这次是 executor 2）；
3. 把 executor 2 杀掉 —— 它上面写好的输出随之消失；
4. reduce task 去 fetch 时拿不到 → `FetchFailed`；
5. 调度器把上游 Stage 重新提交一次。

杀 executor 的动作放在**独立线程**里做：`killExecutor` 是阻塞调用，
而 listener 回调跑在 DAGScheduler 的事件循环线程上，在那里阻塞会把调度器卡死。

### Stage 的 attempt 从 0 变成 1

```
>> Stage 0 提交 | attempt=0 | tasks=8
>> Stage 0 提交 | attempt=1 | tasks=3
```

这就是「Stage 级重试」：Stage 对象被重新提交了一次，
`makeNewStageAttempt`（`Stage.scala:100`）把 `attemptNumber` 加一。

对比 [d9](d9-StageLifecycle.md) 的 task 级重试：
那里是 `taskAttempt` 加一、`stageAttempt` 不变；这里是 `stageAttempt` 加一。

### 重跑的 task 数变少了

第一次 8 个 task，重试只有 3 个。这 3 个正好是被杀的 executor 2 处理过的分区
（partition 0、4、6）—— 它的 shuffle 输出没了，得重算；
其余 5 个分区的输出还在别的 executor 上，直接复用。

机制在 `submitMissingTasks`（`DAGScheduler.scala:1516`）：

```scala
val partitionsToCompute: Seq[Int] = stage.findMissingPartitions()
```

- `ShuffleMapStage.findMissingPartitions()` 问 `MapOutputTracker`
  要「还差哪些分区的输出」——被杀的 executor 上的那几份已经注销了；
- `ResultStage.findMissingPartitions()` 看 `JobWaiter` 里哪些 task 已经成功。

所以重试时 `StageInfo.numTasks` 会变少 —— `makeNewStageAttempt` 传的是
`partitionsToCompute.size`（`DAGScheduler.scala:1569`），
不是 Stage 的总分区数。

### 下游 Stage 也跟着重来

`Stage 1` 也出现了 `attempt=1`，而且只补了 2 个 task
（原来 8 个里已经成功 6 个）。因为失败的 reduce task 属于这个 Stage，
调度器把它也放进了 `failedStages`（`DAGScheduler.scala:2060-2062`）。

## 关联

- `scheduler/Stage.scala:100` —— `makeNewStageAttempt`，attempt 加一的地方
- `scheduler/DAGScheduler.scala:1516` —— `partitionsToCompute`，重试时只算缺的那几个
- `scheduler/DAGScheduler.scala:2060-2062` —— `failedStages += failedStage` / `+= mapStage`
- `scheduler/ShuffleBlockFetcherIterator.scala:1239` —— 抛 `FetchFailedException` 的地方
- `SparkContext.scala:1949` —— `killExecutor`
