# d6 · StageCreation

Stage 是怎么造出来的。d2 证明了「Stage 的边界就是 Shuffle 边界」，
这个 demo 补上产生过程：切割线从哪来、父子 Stage 谁先建、Stage 会不会被复用。

源码：[`demos/d6/StageCreation.scala`](../../src/main/scala/demos/d6/StageCreation.scala)

## 怎么跑

```bash
./scripts/run.sh demos.d6.StageCreation
```

## 输出

```text
=== A: 只有窄依赖 ===
[d6] >> Stage  0 提交 | op=sum      | taskNum= 4 | parents=
[d6] << Stage  0 完成 | op=sum
[d6] A 结果 = 5096.0
[d6] A 期间提交过的 Stage id = 0
=== B: 一个 Shuffle 边界 ===
[d6] B 分区数 = 4
[d6] >> Stage  1 提交 | op=map      | taskNum= 4 | parents=
[d6] << Stage  1 完成 | op=map
[d6] >> Stage  2 提交 | op=count    | taskNum= 4 | parents=1
[d6] << Stage  2 完成 | op=count
[d6] B 结果 = 5
[d6] B 期间提交过的 Stage id = 0,1,2
=== C: 同一个 shuffle 再跑一次 ===
[d6] >> Stage  4 提交 | op=count    | taskNum= 4 | parents=3
[d6] << Stage  4 完成 | op=count
[d6] C 结果 = 5
[d6] C 期间提交过的 Stage id = 0,1,2,4
[d6] C 期间真正跑过 task 的 Stage id = 4
[d6] 两处对上了: Stage 3 既没出现在提交列表里，也没跑过任何 task ——
[d6] 它是第二个 Job 新建的 ShuffleMapStage，建出来就没用上：
[d6] map 输出还在，reduce task 直接去拉现成的块，map 端不用重算
=== D: 两个 Shuffle 边界 ===
[d6] >> Stage  5 提交 | op=map      | taskNum= 4 | parents=
[d6] << Stage  5 完成 | op=map
[d6] >> Stage  6 提交 | op=map      | taskNum= 4 | parents=5
[d6] << Stage  6 完成 | op=map
[d6] >> Stage  7 提交 | op=count    | taskNum= 4 | parents=6
[d6] << Stage  7 完成 | op=count
[d6] D 结果 = 5
[d6] D 期间提交过的 Stage id = 0,1,2,4,5,6,7
```

## 解读

### ① 切割线不是约定，是遍历的必然结果

`DAGScheduler.getShuffleDependenciesAndResourceProfiles`（`:705`）遍历最终 RDD 的血缘时，
对每条依赖分两种处理：

- 窄依赖 → 父 RDD 进队列，继续往下走（属于同一个 Stage）；
- `ShuffleDependency` → 记进集合，**不再往里走**（这就是 Stage 边界）。

所以「Stage 按 Shuffle 边界切」是这段代码的直接后果，而不是一条独立的规则。

### ② 父 Stage 先造，id 更小

`createResultStage`（`:636`）先调 `getOrCreateParentStages`，再 `nextStageId.getAndIncrement()`
给自己分配 id。B 场景里 `ShuffleMapStage` 是 1、`ResultStage` 是 2 —— 父在前子在后。

### ③ 同一个 shuffle 再跑一次：Stage 会重建，但 map 不重算

这是本 demo 最容易让人想当然的地方。C 场景里父 Stage 是 **3** 而不是 1，
而且 **3 从未出现在提交列表里**。机制分两步：

1. **Stage 对象确实重建了**：Job 结束时 `cleanupStateForJobAndIndependentStages`（`:848`）
   会把用完的 Stage 从 `shuffleIdToMapStage` 里删掉，所以下一个 Job
   `getOrCreateShuffleMapStage` 找不到，只能新建一个；
2. **但 map 端没重算**：map 输出还留在 `MapOutputTracker` 里（按 `shuffleId` 存），
   新 Stage 的 `isAvailable` 是 `numAvailableOutputs == numPartitions`，直接为真，
   于是它连 missing parent 都不算。

`C 期间真正跑过 task 的 Stage id = 4` 是 task 级的直接证据：
**Stage 3 一个 task 都没跑**，map 端确实没重算。

### ④ 为什么 map 端不用重算

`C 期间真正跑过 task 的 Stage id = 4` 说明 map 端没重跑。往下一层追三个问题：

**① 输出存哪儿？按 `shuffleId` 存，跟 Stage 没关系。**

`MapOutputTrackerMaster.shuffleStatuses`（`MapOutputTracker.scala:706`）
的 key 是 `shuffleId`，不是 Stage id。每个 map 分区一个 `MapStatus`，
它的 `location: BlockManagerId`（`scheduler/MapStatus.scala:42`）
记着输出落在哪个 BlockManager 上。

所以删 `shuffleIdToMapStage` 的条目对输出没有任何影响——Stage 和输出是两张表。

**② 输出什么时候被清？等 RDD 被 GC。**

`ContextCleaner.registerShuffleForCleanup`（`ContextCleaner.scala:161`）把
`CleanShuffle(shuffleId)` 挂在 `ShuffleDependency` 上，等它被垃圾回收。
GC 后 `doCleanupShuffle`（`:234`）才调 `unregisterShuffle`，
最终 `shuffleStatuses.remove(shuffleId)`（`MapOutputTracker.scala:911`）。

demo 里 `b` 这个 RDD 一直被变量引用着，没进 GC 队列，输出从头到尾都在。

**③ reduce task 怎么拿到输出？**

`ShuffleBlockFetcherIterator` 持有 `mapOutputTracker`
（`storage/ShuffleBlockFetcherIterator.scala:90`），按 map 分区号查 `MapStatus` 拿
`BlockManagerId`：本地块直接读，远程块走网络拉。
reduce task 只认 `shuffleId + 分区号`，根本不需要知道 Stage 是什么。

**边界情况**：输出还在但 Executor 挂了 —— `removeOutputsOnExecutor`
（`MapOutputTracker.scala:936`）把失效的 `mapStatuses` 置 null，
`numAvailableMapOutputs` 减少 → `isAvailable` 变 false → 那个分区得重算。
判据是**「输出还在而且还活着」**，跟 Stage 对象在不在无关。

结论：**复用的是 shuffle 输出，不是 Stage 对象。**
Stage 对象跟着 `jobSet` 的引用计数走——最后一个用它的 Job 退出时才被清理
（`DAGScheduler.scala:884-887`）；shuffle 输出按 `shuffleId` 共享。

顺带纠正一个容易想当然的地方：`getOrCreateShuffleMapStage` 的「复用」分支
证据是 id：B 场景里 `ShuffleMapStage` 是 1、`ResultStage` 是 2，挨着；
真创建两次的话父 Stage 的 id 不会和 ResultStage 相邻。

这个「复用」有两种情况，别混：

- **同一次 Job 内必然复用**：`createResultStage` 造完父 Stage 之后，
  `submitStage` → `getMissingParentStages` 会再调一次，
  这次命中 `shuffleIdToMapStage`，返回同一个对象。
- **跨 Job 看它还在不在**：串行跑的时候，上一个 Job 已经把 Stage 从
  `shuffleIdToMapStage` 里摘掉了，所以下一个 Job 只能新建（C 场景的 Stage 3）。
  但两个 Job **并发**提交时，`stage.jobIds` 里还有别人，
  清理逻辑看的是 `jobSet.isEmpty`（`DAGScheduler.scala:884-887`），
  不会摘——这时候两个 Job 拿到的就是同一个 `ShuffleMapStage` 实例。

### ⑤ op 字段能看出 callSite 的差别

`stageInfo.name` 形如 `count at StageCreation.scala:88`，带行号，代码挪一行就变了，
所以这里只取方法名部分。

| Stage | op | 记的是 |
|---|---|---|
| `ShuffleMapStage` | `map` | **造 RDD 的那个算子**（`rdd.creationSite`） |
| `ResultStage` | `count` | **调 Action 的那一行** |

`Stage.scala:53-55` 的类注释写明了这条差别。UI 上不同 Stage 显示的名字不一样，就是这个原因。

### ⑥ 两个 Shuffle 边界 → 三个 Stage，parents 是一条链

D 场景的 `5 → 6 → 7`：造下游那个 ShuffleMapStage 时，
要遍历它自己那份血缘，血缘上游撞到的第一个边界就是上一个 shuffle，
于是它把上一个 ShuffleMapStage 记成了自己的父。

## 怎么观察 Stage

用的是 `SparkListener`（public API），不是翻日志字符串。
`stageId` / `numTasks` / `parentIds` 都是结构化字段。

