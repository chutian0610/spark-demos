# spark-demos

Spark 源码学习的**可运行实验场**。每个 demo 都是一个可独立运行、可打断点的最小程序，
用来在读源码之前先建立现象直觉。

- 源码仓库：`~/Study/spark`（Spark 3.5.10 / Scala 2.12.18）
- 学习计划：`~/Study/notes/00-学习计划.md`
- 笔记：`~/Study/notes`

## 快速开始

```bash
source ~/Study/env.sh
cd ~/Study/spark-demos

sbt compile                        # 首次需下载依赖
./scripts/run.sh demos.d1.HelloSpark
open http://localhost:4040         # Spark UI
```

调试模式（IDEA attach 到 5005）：

```bash
./scripts/debug.sh demos.d3.DebugTarget
```

## Demo 清单

| Demo | 目的 | 对应学习阶段 |
|---|---|---|
| `d1/HelloSpark` | 最小可运行；确认环境、并行度、Spark UI | W0-D2 环境搭建 |
| `d2/StageSplitDemo` | Stage 切分观察：验证「Stage 边界 = Shuffle 边界」 | W1 |
| `d3/DebugTarget` | 断点靶子：让 IDEA 断点有明确落点 | W1-D3 |

## 文档

- [本地环境搭建](docs/01-本地环境搭建.md) —— 装什么、怎么跑、报错怎么查
- [断点调试指南](docs/02-断点调试指南.md) —— 怎么对 Spark 源码下断点并命中

## 约定

- demo 代码用中文注释（不受 Spark 的 scalastyle 约束）
- 每个 demo 头部写清「目的」和「对应哪一周的学习内容」
- 演示结果与预期不符时，先怀疑自己的预期，再怀疑 Spark
