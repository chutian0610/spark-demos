# d4 · UiTour

Spark UI 导览。把 UI 的五个页面和源码里的概念对上号。

源码：[`demos/d4/UiTour.scala`](../../src/main/scala/demos/d4/UiTour.scala)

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
