# d8 · StageCutRules

Stage 是按什么切的。d6 讲 Stage 怎么造出来，d8 讲凭什么这么切，
并且专门证伪一个很容易想当然的说法：**分区数变了就发生 shuffle**。

源码：[`demos/d8/StageCutRules.scala`](../../src/main/scala/demos/d8/StageCutRules.scala)

## 怎么跑

```bash
./scripts/run.sh demos.d8.StageCutRules
```

## 输出

```text
[d8] A coalesce(2)              输出分区数= 2 | 血缘 ShuffleDependency=0 | 实测 Stage 数=1 | StageInfo(0,2,count,List())
[d8] B repartition(2)           输出分区数= 2 | 血缘 ShuffleDependency=1 | 实测 Stage 数=2 | StageInfo(1,4,repartition,List()) + StageInfo(2,2,count,List(1))
[d8] C groupByKey(4)            输出分区数= 4 | 血缘 ShuffleDependency=1 | 实测 Stage 数=2 | StageInfo(3,4,map,List()) + StageInfo(4,4,count,List(3))
[d8] D map+filter               输出分区数= 4 | 血缘 ShuffleDependency=0 | 实测 Stage 数=1 | StageInfo(5,4,count,List())
[d8] E reduceByKey x2           输出分区数= 4 | 血缘 ShuffleDependency=2 | 实测 Stage 数=3 | StageInfo(6,4,map,List()) + StageInfo(7,4,map,List(6)) + StageInfo(8,4,count,List(7))
[d8] F groupBy.mapValues        输出分区数= 4 | 血缘 ShuffleDependency=1 | 实测 Stage 数=2 | StageInfo(9,4,groupBy,List()) + StageInfo(10,4,count,List(9))
[d8] G reduceByKey.mapValues    输出分区数= 4 | 血缘 ShuffleDependency=1 | 实测 Stage 数=2 | StageInfo(11,4,map,List()) + StageInfo(12,4,count,List(11))
```

三列并排看，规则自己就显出来了：**「血缘 ShuffleDependency」+ 1 = 「实测 Stage 数」**，
七行全中。

## 判定规则

```
Stage 数 = 血缘里 ShuffleDependency 的个数 + 1
```

为什么是这个式子：调度器不推导、不猜测，只做一件事——遍历血缘，
**每遇到一个 `ShuffleDependency` 就切一刀**。
一个 Job 末尾永远是 `ResultStage`，每个 shuffle 边界对应一个 `ShuffleMapStage`。

所以手推 Stage 划分的正确顺序是：**先找 shuffle 边界，再数它们**，而不是盯着分区数看。

## 分区数不是判据

A 和 B 的输出分区数完全一样（都是 2），一个有 shuffle 一个没有；
C 和 D 的输出分区数也一样（都是 4），一个有 shuffle 一个没有。

| 链 | 分区数 | shuffle | Stage 数 | 为什么 |
|---|---|---|---|---|
| A `coalesce(2)` | 4 → 2 | 无 | 1 | `CoalescedRDD.getDependencies` 返回 `NarrowDependency`，新分区认领多个父分区 |
| B `repartition(2)` | 4 → 2 | 有 | 2 | `repartition` 就是 `coalesce(n, shuffle = true)`，里面包了 `ShuffledRDD` |
| C `groupByKey(4)` | 4 → 4 | 有 | 2 | `ShuffledRDD` 造出 `ShuffleDependency` |
| D `map+filter` | 4 → 4 | 无 | 1 | `OneToOneDependency` |

`coalesce` 的源码注释写得很直白：

> This results in a narrow dependency, e.g. if you go from 1000 partitions to 100
> partitions, there will not be a shuffle, instead each of the 100 new partitions
> will claim 10 of the current partitions.

## 怎么自己判断一个算子会不会 shuffle

不用背算子清单，按这两条走：

**一、查血缘**（最准）。`rdd.dependencies` 里有没有 `ShuffleDependency`。
demo 里的 `countShuffleDeps` 就是干这个的。

**二、看语义**（够快）。shuffle 的本质是**重分布数据**——下游分区不再只依赖一个上游分区。
所以判据是：**这个算子要不要按键把数据重新聚到一起？**

| 会 shuffle | 不会 shuffle |
|---|---|
| `reduceByKey` `groupByKey` `aggregateByKey` `combineByKey` | `map` `filter` `flatMap` `mapPartitions` |
| `join`（普通 join）`distinct` `sortBy` | `mapValues` `flatMapValues`（只改 value） |
| `repartition` `coalesce(n, shuffle = true)` | `coalesce(n)`（默认 `shuffle = false`） |

两条规律补充：

- **只改 value 的算子不引入新边界**（G 场景）。`reduceByKey` 已经 shuffle 过，
  后面再接 `mapValues` 还是 2 个 Stage。
- **RDD 层的 `groupBy` 一定 shuffle**（F 场景）。`GroupedRDD` 内部就是 `ShuffledRDD`。
  DataFrame 里 `groupBy` 接 `mapGroups` 有时能靠 map 端预聚合躲开 shuffle，
  那是 SQL 物理计划层的优化，RDD API 这层躲不掉。

## 手推 Stage 划分的流程

1. 写出这条链的算子序列
2. 在序列里标出**每一个造 `ShuffledRDD` 的算子**（就是上面那张表的左列）
3. `Stage 数 = 标记数 + 1`
4. 每个 Stage 的 `Task 数` = 该 Stage 最后一个 RDD 的分区数
5. `parentIds`：每个 `ShuffleMapStage` 的父是它上游那个 `ShuffleMapStage`
   （E 场景的 `List(6)`、`List(7)` 就是这么来的）

## 探针自己踩过的坑

数 shuffle 依赖时，**遇到 `ShuffleDependency` 之后还要继续往它的 `prev` 里走**——
一个 shuffle 边界之前可能还藏着别的 shuffle 边界。

第一版写成遇到 `ShuffleDependency` 就停，E 场景被数成 1（实际 2），
规则当场对不上。改成 `1 + countShuffleDeps(sd.rdd)` 才对。

这正是把「推出来的数」和「实测的数」并排打印的好处：规则一错，立刻暴露。
