# d2 · StageSplitDemo

Stage 如何被切分。用 `SparkListener` 看清「Stage 的边界就是 Shuffle 边界」这条规则。

源码：[`demos/d2/StageSplitDemo.scala`](../../src/main/scala/demos/d2/StageSplitDemo.scala)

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
