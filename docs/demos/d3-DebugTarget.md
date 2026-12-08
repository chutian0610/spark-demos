# d3 · DebugTarget

断点落点、Task 在哪个线程跑。Task 跑在 Executor 的 worker 线程上，不在 Driver 主线程上。

源码：[`demos/d3/DebugTarget.scala`](../../src/main/scala/demos/d3/DebugTarget.scala)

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

前置条件与 attach 步骤见 [断点调试指南](../02-断点调试指南.md)。
