# Demo 说明

每个 demo 的**完整输出**与**结论解读**。源码在 `src/main/scala/demos/`。

| Demo | 验证什么 |
|---|---|
| [`d0.ClassSource`](d0-ClassSource.md) | 诊断：关键 class 实际从哪加载 |
| [`d1.HelloSpark`](d1-HelloSpark.md) | 环境、并行度、血缘 |
| [`d2.StageSplitDemo`](d2-StageSplitDemo.md) | Stage 如何被切分 |
| [`d3.DebugTarget`](d3-DebugTarget.md) | 断点落点、Task 在哪个线程跑 |
| [`d4.UiTour`](d4-UiTour.md) | Spark UI 导览：五个页面对应哪些源码概念 |
| [`d5.SubmitLifecycle`](d5-SubmitLifecycle.md) | 作业生命周期：Driver 跑在哪个进程里 |
| [`d6.StageCreation`](d6-StageCreation.md) | Stage 是怎么造出来的：切割线、父子顺序、复用 |
| [`d7.ClosureCleaner`](d7-ClosureCleaner.md) | 闭包捕获什么、序列化在哪一级校验 |
| [`d8.StageCutRules`](d8-StageCutRules.md) | Stage 切分的判定规则与反例 |
| [`d9.StageLifecycle`](d9-StageLifecycle.md) | Stage 与 Task 的生命周期、attempt、失败重试 |
| [`d10.StageRetry`](d10-StageRetry.md) | Stage 级重试：FetchFailed 之后整个 Stage 重来 |
| [`d11.SchedulerTrace`](d11-SchedulerTrace.md) | DAGScheduler 的调度链路：决策日志、事件时间线、两个线程的实时栈 |

d7 还有一份 REPL 对照探针
（[`d7.ReplProbe`](../../src/main/scala/demos/d7/ReplProbe.scala)）：
它不是 sbt demo，而是用 `spark-shell -i` 解释执行的 REPL 脚本
（顶层语句语法，`build.sbt` 把它排除在编译之外）。
怎么跑、输出是什么，见 [d7-ClosureCleaner](d7-ClosureCleaner.md) 的「对照」一节。

除 d5 外都用一条命令跑：

```bash
./scripts/run.sh demos.d1.HelloSpark     # 默认跑 d1
./scripts/debug.sh demos.d3.DebugTarget  # 带 jdwp 端口，供 IDEA attach
```

d5 要用 `spark-submit` 提交（它要回答的问题用 IDE 跑永远只有一个答案），见
[d5-SubmitLifecycle](d5-SubmitLifecycle.md)。cluster 模式还需要一个本地集群，
用 `./scripts/start-standalone.sh start` 起（它会等 master 就绪、worker 注册成功才返回）。

## 附：Spark UI 怎么看

demo 跑完 UI 就没了，想留住它就得加 `--keep-alive`；UI 的五个页面各能回答什么问题、
怎么用 REST API 把数据取出来，见 [Spark UI 与 REST API](../05-Spark-UI-与-REST-API.md)。
