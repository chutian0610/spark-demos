# d1 · HelloSpark

环境、并行度、血缘。最小可运行程序：认清 Executor 是逻辑角色不是进程，以及「并发度」和「任务量」的区别。

源码：[`demos/d1/HelloSpark.scala`](../../src/main/scala/demos/d1/HelloSpark.scala)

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
 |  ParallelCollectionRDD[0] at parallelize at HelloSpark.scala:25 []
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

**④ 窄依赖 1:1 继承父分区数**

血缘里三个 RDD 的 `(4)` 完全一样 —— `map`/`filter` 生成的 `MapPartitionsRDD`
直接复用父 RDD 的 `partitions`，并行度不受算子影响。

**⑤ 血缘在 Action 之前就能看到**

`toDebugString` 是 public 方法，且**不触发计算**（惰性）。

**⑥ 血缘图的三种符号**

| 符号 | 含义 |
|---|---|
| `(4)` | 该 RDD 的分区数 |
| `\|` | 窄依赖 —— 父分区数据只流向一个子分区 |
| `+` | 宽依赖（Shuffle）—— 父分区数据要重新分发 |
| `[]` | 持久化信息（没 cache 时为空） |
