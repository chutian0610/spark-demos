# spark-demos

可运行、可打断点的 **Apache Spark 实验场**。

每个 demo 都是一个独立的小程序。目的是在读 Spark 源码之前，先把现象亲手跑出来 ——
「Stage 的边界就是 Shuffle 边界」这句话，读源码时看到的是类型判定，跑一遍看到的是
Stage 编号和 `parents` 字段。

## 特性

- **三个 demo**：最小可运行 / Stage 切分观察 / 断点靶子
- **输出干净**：log4j2 压到 WARN，只留结论；需要观察 Stage 时改用 `SparkListener` 精确捕获
- **零环境摩擦**：JDK 17 所需的 `--add-opens` 已内置，不用自己配
- **开箱可调试**：一条命令起 JDWP 端口，IDE 直接 attach，断点能命中 Spark 源码行

## 前置条件

| 组件 | 版本 | 说明 |
|---|---|---|
| JDK | 17 | Spark 3.5 支持 8/11/17，本项目在 17 上验证 |
| sbt | 1.9+ | `project/build.properties` 会自动切到指定版本 |
| Scala | 2.12.18 | 由 `build.sbt` 指定，**不需要单独安装** |

```bash
# macOS
brew install sbt
# 或
sdk install sbt
```

## 快速开始

```bash
git clone https://github.com/<你的用户名>/spark-demos.git
cd spark-demos

./scripts/run.sh                              # 默认跑 demos.d1.HelloSpark
./scripts/run.sh demos.d2.StageSplitDemo     # 跑别的 demo

open http://localhost:4040                    # Spark UI
```

`./scripts/run.sh` 内部就是 `sbt "runMain <class>"`，等价写法：

```bash
sbt "runMain demos.d1.HelloSpark"
```

## Demo 清单

| Demo | 验证什么 | 关键结论 |
|---|---|---|
| [`demos.d1.HelloSpark`](src/main/scala/demos/d1/HelloSpark.scala) | 环境、并行度、血缘 | `defaultParallelism`（= total cores）与「实际分区数」是两回事；窄依赖 1:1 继承父分区数 |
| [`demos.d2.StageSplitDemo`](src/main/scala/demos/d2/StageSplitDemo.scala) | Stage 如何被切分 | 无 Shuffle → 1 个 Stage；有 Shuffle → 2 个 Stage；`parents` 直接给出父 Stage id；`mapValues` 这类窄依赖不额外切 Stage |
| [`demos.d3.DebugTarget`](src/main/scala/demos/d3/DebugTarget.scala) | 断点靶子 | Task 跑在 **Executor 的 worker 线程**上，不在 Driver 主线程 |

### d2 的实际输出

```
[d2] >> Stage  0 提交 | sum at StageSplitDemo.scala:46 | taskNum= 4 | parents=
[d2] A 结果   = 5096.0
[d2] >> Stage  1 提交 | map at StageSplitDemo.scala:49 | taskNum= 4 | parents=
[d2] << Stage  1 完成 | map at StageSplitDemo.scala:49 |   52 ms
[d2] >> Stage  2 提交 | sum at StageSplitDemo.scala:56 | taskNum= 4 | parents=1
[d2] B 结果 = 100.0
[d2] >> Stage  3 提交 | map at StageSplitDemo.scala:49 | taskNum= 4 | parents=
[d2] >> Stage  4 提交 | sum at StageSplitDemo.scala:62 | taskNum= 4 | parents=3
[d2] C 结果 = 100.0
```

`parents=1` / `parents=3` 就是「ShuffleMapStage 是 ResultStage 的父 Stage」的直接证据。

## 调试

```bash
./scripts/debug.sh demos.d3.DebugTarget
```

JVM 会在 5005 端口等待调试器。在 IDEA 里新建 `Remote JVM Debug`（host=localhost, port=5005），
attach 之后就能在 Spark 源码上下断点。

**前提**：把与本项目依赖版本一致的 Spark 源码也作为一个模块导入 IDE。
完整步骤见 [断点调试指南](docs/02-断点调试指南.md)。

## 文档

- [本地环境搭建](docs/01-本地环境搭建.md) —— 装什么、怎么跑、报错怎么查
- [断点调试指南](docs/02-断点调试指南.md) —— 怎么对 Spark 源码下断点并命中

## License

[Apache License 2.0](LICENSE)
