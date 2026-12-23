# spark-demos

[![CI](https://github.com/chutian0610/spark-demos/actions/workflows/ci.yml/badge.svg)](https://github.com/chutian0610/spark-demos/actions/workflows/ci.yml)

可运行、可打断点的 **Apache Spark 实验场**。

在读 Spark 源码之前，先把现象亲手跑出来 —— 「Stage 的边界就是 Shuffle 边界」这句话，
读源码时看到的是一行类型判定，跑一遍看到的是 Stage 编号和 `parents` 字段。

## 特性

- **九个可运行程序**：最小可运行 / Stage 切分观察 / Stage 产生过程 / Stage 切分判定 / 闭包清理 / 断点靶子 / Spark UI 导览 / 作业生命周期 / class 来源诊断
- **输出干净**：log4j2 压到 WARN 只留结论；需要观察 Stage 时改用 `SparkListener` 精确捕获
- **零环境摩擦**：JDK 17 所需的 `--add-opens` 已内置，不用自己配
- **开箱可调试**：一条命令起 JDWP 端口，IDE 直接 attach，断点能命中 Spark 源码行

## 前置条件

| 组件 | 版本 | 必需 | 说明 |
|---|---|---|---|
| JDK | 17 | ✅ | Spark 3.5 支持 8/11/17，本项目在 17 上验证 |
| sbt | 1.9+ | ✅ | `project/build.properties` 会自动切到指定版本 |
| Scala | 2.12.18 | ✅ | 由 `build.sbt` 指定，**不需要单独安装** |
| Spark 源码 | 3.5.10 | 仅调试时 | 断点需要它，见 [断点调试指南](docs/02-断点调试指南.md) |
| Spark 发行版 | 3.5.10 | 仅 d5 cluster 模式 | standalone 的 master/worker 从它的 `jars` 里起，见 [Spark 发行版从哪来](#spark-发行版从哪来) |

> 跑 demo **不需要** Spark 源码，只有要在 Spark 内部下断点时才需要。
> 版本必须与 `build.sbt` 里的 `spark-core` 依赖严格一致（**3.5.10**），
> 否则字节码与源码行号对不上，断点会落在错误位置。
>
> 环境安装步骤见 [本地环境搭建](docs/01-本地环境搭建.md)。

## Spark 源码从哪来

要往 Spark 内部下断点，手里得有**同一份**源码。两种拿法，按需要选：

**方式 A：完整源码（推荐，能改代码看效果）**

```bash
git clone --depth 1 --branch v3.5.10 https://github.com/apache/spark.git
cd spark
sbt core/package        # 打出本地 jar，run-local.sh 才有东西可用
```

打完之后用 `run-local.sh` 跑，classpath 里换成本地编译产物：

```bash
./scripts/run-local.sh /path/to/spark demos.d3.DebugTarget
```

**方式 B：只要一份行号对得上的源码（轻量，5 分钟）**

```bash
curl -LO https://repo1.maven.org/maven2/org/apache/spark/spark-core_2.12/3.5.10/spark-core_2.12-3.5.10-sources.jar
```

然后在 IDEA 里对 `spark-core` 这个依赖点 `Download Sources`。
要调 `sql`、`streaming` 等其它模块时，每个 artifact 各有自己的 sources jar。

**版本必须是 3.5.10**，与 `build.sbt` 里的依赖严格一致——
断点能不能命中，取决于 class 里的行号表和 IDE 索引到的源码行号是否对得上，差一个 patch 版本都可能落到隔壁行。

> 两种方式可以并存：先挂 sources jar 快速验证断点能挂上，再决定要不要上完整源码。
> 详细的 IDE 接入步骤见 [断点调试指南](docs/02-断点调试指南.md)。

## Spark 发行版从哪来

只有 d5 的 cluster 模式需要它 —— standalone 的 master/worker 和 `spark-submit`
都从发行版的 `jars` 目录里取，源码树替代不了（它没打包好的 jars）。

```bash
cd /path/to
curl -LO https://archive.apache.org/dist/spark/spark-3.5.10/spark-3.5.10-bin-hadoop3.tgz
curl -LO https://archive.apache.org/dist/spark/spark-3.5.10/spark-3.5.10-bin-hadoop3.tgz.sha512
shasum -a 512 -c spark-3.5.10-bin-hadoop3.tgz.sha512
tar xzf spark-3.5.10-bin-hadoop3.tgz      # 解压出 spark-3.5.10-bin-hadoop3/
```

约 380 MB。`archive.apache.org` 放所有历史版本、链接永久有效；
[dlcdn.apache.org/spark](https://dlcdn.apache.org/spark/) 是镜像站，只有当前版本但更快。

然后告诉脚本发行版在哪：

```bash
export SPARK_DIST=/path/to/spark-3.5.10-bin-hadoop3
./scripts/start-standalone.sh start
```

**一个坑**：`SPARK_HOME` 指的是发行版的**安装目录**，发行版的 `bin/` 脚本靠它找 `jars/`。
如果你把它指到 Spark 源码树，脚本会去找 `<源码树>/assembly/target/scala-2.12/jars`，
找不到就直接报错退出。所以规矩是：**读源码用源码树，跑发行版用发行版目录**。

> 完整的下载、校验、变量说明见 [本地环境搭建](docs/01-本地环境搭建.md#8-spark-发行版从哪来)。

## 快速开始

```bash
git clone https://github.com/chutian0610/spark-demos.git
cd spark-demos

./scripts/run.sh                              # 默认跑 demos.d1.HelloSpark
./scripts/run.sh demos.d2.StageSplitDemo     # 跑别的 demo
```

想看 Spark UI 就加 `--keep-alive`（跑完不退出，UI 常驻）：

```bash
./scripts/run.sh demos.d1.HelloSpark --keep-alive
open http://localhost:4040
```

想系统看一遍 UI 的各个页面，用导览 demo（每跑一步就告诉你去看哪页）：

```bash
./scripts/run.sh demos.d4.UiTour --keep-alive
```

此时 demo 会额外起一个本地 HTTP 服务（默认 4041 端口）：

```bash
curl http://localhost:4041/health      # 健康检查 -> 200 ok
curl http://localhost:4041/shutdown    # 关闭 -> demo 正常收尾退出
```

端口可改：`--keep-alive=4042`。

`./scripts/run.sh` 内部就是 `sbt "runMain <class>"`，等价写法：

```bash
sbt "runMain demos.d1.HelloSpark"
```

## 项目结构

```
spark-demos/
├── build.sbt                       # Spark 3.5.10 / Scala 2.12.18，JDK17 参数，jetty 依赖
├── scripts/
│   ├── run.sh                      # 跑一个 demo
│   ├── debug.sh                    # 带 JDWP 调试端口跑
│   ├── run-local.sh                # 用本地编译的 Spark 源码跑
│   └── jvm-options.txt             # JVM 参数的唯一来源
├── src/main/scala/demos/
│   ├── DemoKit.scala               # --keep-alive 的实现（探活 + 优雅关闭）
│   ├── d0/ClassSource.scala        # 诊断：class 从哪加载
│   ├── d1/HelloSpark.scala         # 最小可运行
│   ├── d2/StageSplitDemo.scala     # Stage 切分观察
│   ├── d3/DebugTarget.scala        # 断点靶子
│   ├── d4/UiTour.scala             # Spark UI 导览
│   ├── d5/SubmitLifecycle.scala    # 作业生命周期：Driver 在哪个进程
│   ├── d6/StageCreation.scala      # Stage 是怎么造出来的
│   ├── d7/ClosureCleaner.scala     # 闭包捕获什么、序列化在哪一级校验
│   ├── d7/ReplProbe.scala          # d7 的 REPL 对照（spark-shell -i 跑，不参与编译）
│   ├── d8/StageCutRules.scala      # Stage 切分的判定规则与反例
│   ├── d9/StageLifecycle.scala     # Stage 与 Task 的生命周期、attempt、失败重试
│   ├── d10/StageRetry.scala       # Stage 级重试：FetchFailed 之后整个 Stage 重来
│   └── d11/SchedulerTrace.scala   # DAGScheduler 的调度链路：决策日志 + 事件时间线
├── src/main/resources/
│   └── log4j2.properties           # 日志级别
└── docs/                           # 见下方文档索引
    ├── 01-本地环境搭建.md
    ├── 02-断点调试指南.md
    ├── 03-添加新-demo.md
    ├── 04-常见问题.md
    ├── 05-Spark-UI-与-REST-API.md
    └── demos/                      # 每个 demo 一篇，见 docs/demos/README.md
```

## Demo 一览

| Demo | 验证什么 |
|---|---|
| [`d0.ClassSource`](src/main/scala/demos/d0/ClassSource.scala) | *（诊断工具）* 关键 class 实际从哪加载 |
| [`d1.HelloSpark`](src/main/scala/demos/d1/HelloSpark.scala) | 环境、并行度、血缘 |
| [`d2.StageSplitDemo`](src/main/scala/demos/d2/StageSplitDemo.scala) | Stage 如何被切分 |
| [`d3.DebugTarget`](src/main/scala/demos/d3/DebugTarget.scala) | 断点落点、Task 在哪个线程跑 |
| [`d4.UiTour`](src/main/scala/demos/d4/UiTour.scala) | Spark UI 导览：每个页面能回答什么问题 |
| [`d5.SubmitLifecycle`](src/main/scala/demos/d5/SubmitLifecycle.scala) | 作业生命周期：Driver 跑在哪个进程里 |
| [`d6.StageCreation`](src/main/scala/demos/d6/StageCreation.scala) | Stage 怎么造出来的：切割线、父子顺序、复用 |
| [`d7.ClosureCleaner`](src/main/scala/demos/d7/ClosureCleaner.scala) | 闭包捕获什么：引用字段等于捕获整个对象、序列化在哪一级校验 |
| [`d8.StageCutRules`](src/main/scala/demos/d8/StageCutRules.scala) | Stage 切分的判定规则：分区数变了不等于有 shuffle |
| [`d9.StageLifecycle`](src/main/scala/demos/d9/StageLifecycle.scala) | Stage 与 Task 怎么活：三层嵌套、两种 attempt、失败时重跑什么 |
| [`d10.StageRetry`](src/main/scala/demos/d10/StageRetry.scala) | Stage 级重试：杀掉一个 executor，触发 FetchFailed |
| [`d11.SchedulerTrace`](src/main/scala/demos/d11/SchedulerTrace.scala) | DAGScheduler 的调度链路：决策日志、事件时间线、两个线程的实时栈 |

每个 demo 的完整输出与结论解读见 **[Demo 说明](docs/demos/README.md)**。

`d7.ReplProbe` 是唯一的例外：它不是 sbt demo，而是 REPL 脚本 ——
用 `spark-shell -i src/main/scala/demos/d7/ReplProbe.scala` 跑，
跑法与输出见 [d7 文档](docs/demos/d7-ClosureCleaner.md#对照为什么在-spark-shell-里能跑)。

### 每个 demo 对应博客的哪一篇

博客系列《[Spark 学习](https://github.victorchu.info/series/spark-%E5%AD%A6%E4%B9%A0/)》里，
这几篇的结论都由本仓库的 demo 实测得出。新增 demo 时顺手在这里登记一下，
免得文章和仓库各说各话。

| Demo | 对应文章 | 在文章里出现的位置 |
|---|---|---|
| `d0.ClassSource` | [源码调试环境](https://github.victorchu.info/posts/2026/12/47afd189/) | 「`d0` 这个诊断工具值得单独说」——断点挂不上时先跑它 |
| `d1.HelloSpark` | [Spark 简介](https://github.victorchu.info/posts/2025/08/7274c97b/) | 「动手验证」——Executor 是逻辑角色、并发度 vs 任务量 |
| `d2.StageSplitDemo` | [源码调试环境](https://github.victorchu.info/posts/2026/12/47afd189/) | 把环境变成可复用的实验场 |
| `d3.DebugTarget` | [源码调试环境](https://github.victorchu.info/posts/2026/12/47afd189/) | 4.5「用 d3 真下一次断点」——线程名不是 `main` |
| `d4.UiTour` | [源码调试环境](https://github.victorchu.info/posts/2026/12/47afd189/) | 3.5「用 Spark UI 读一次真实运行」 |
| `d5.SubmitLifecycle` | [作业生命周期](https://github.victorchu.info/posts/2026/12/71be9370/) | 整篇的实验基础——client 与 cluster 的 Driver 进程对照 |
| `d6.StageCreation` | [Job 是怎么来的](https://github.victorchu.info/posts/2026/12/c4bb4c7d/) | 第三章「Stage 是怎么来的」——切割线、父子顺序、复用与不重算 |
| `d7.ClosureCleaner` | [Job 是怎么来的](https://github.victorchu.info/posts/2026/12/c4bb4c7d/) | 1.3「`clean(func)`」——闭包捕获的是值不是作用域、序列化在哪一级暴露 |
| `d8.StageCutRules` | [Stage 是怎么切出来的](https://github.victorchu.info/posts/2026/12/49a596c4/) | Stage 切分的判定规则——「分区数变了就 shuffle」为什么是错的 |
| `d9.StageLifecycle` | [Stage 与 Task 怎么活](https://github.victorchu.info/posts/2026/12/b50f7cab/) | 三层时间线、两种 attempt、失败时重跑什么——local 模式的重试上限是 1 |
| `d10.StageRetry` | [Stage 与 Task 怎么活](https://github.victorchu.info/posts/2026/12/b50f7cab/) | 4.2「Stage 级重试」——FetchFailed 之后 Stage 的 attempt +1 |
| `d11.SchedulerTrace` | [DAGScheduler 怎么调度](https://github.victorchu.info/posts/2026/12/63080123/) | 整篇的实验基础——DAGScheduler 的决策日志与事件时间线 |

## 四种跑法，怎么选

| 场景 | 用什么 | 命令 |
|---|---|---|
| 日常跑一个 demo | sbt | `./scripts/run.sh demos.d1.HelloSpark` |
| 留住 Spark UI 看 | sbt + `--keep-alive` | `./scripts/run.sh demos.d1.HelloSpark --keep-alive` |
| 在 IDE 里改代码 + 下断点 | IDEA 运行配置 | 见 [断点调试指南](docs/02-断点调试指南.md) |
| 改 Spark 源码看效果 | `run-local.sh` | `./scripts/run-local.sh /path/to/spark demos.d1.HelloSpark` |
| d5 的 cluster 模式 | standalone 集群 + `spark-submit` | 先 `export SPARK_DIST=...`，再 `./scripts/start-standalone.sh start`，见 [d5 文档](docs/demos/d5-SubmitLifecycle.md) |

> **IDEA 里跑 demo 需要额外的 JVM 参数**（`--add-opens`），
> Run Configuration 不读 `build.sbt` 的 `javaOptions` —— 详见
> [断点调试指南](docs/02-断点调试指南.md)。

## 调试

```bash
./scripts/debug.sh demos.d3.DebugTarget
```

JVM 会在 5005 端口等待调试器，在 IDE 里 attach 即可在 Spark 源码上下断点。
前提是 IDE 能索引到 Spark 源码 —— [断点调试指南](docs/02-断点调试指南.md) 里有两种接入方式。

## 脚本

| 脚本 | 作用 |
|---|---|
| `scripts/run.sh` | 跑一个 demo，可透传额外参数（如 `--keep-alive`） |
| `scripts/debug.sh` | 同上，但带 JDWP 调试端口（`JDWP_PORT` 可改，默认 5005） |
| `scripts/run-local.sh` | 用本地编译的 Spark 源码跑 demo |
| `scripts/start-standalone.sh` | 起/停本地 standalone 集群（master + worker），给 d5 的 cluster 模式用 |
| `scripts/jvm-options.txt` | JVM 参数的唯一来源（`build.sbt` 与脚本共用） |

## 文档

- [本地环境搭建](docs/01-本地环境搭建.md) —— 装什么、怎么跑、报错怎么查
- [断点调试指南](docs/02-断点调试指南.md) —— 怎么对 Spark 源码下断点并命中
- [添加新 demo](docs/03-添加新-demo.md) —— 加一个 demo 要动哪几处、遵守什么约定
- [Demo 说明](docs/demos/README.md) —— 每个 demo 的完整输出与结论解读
- [常见问题](docs/04-常见问题.md) —— 报错症状 → 根因 → 解决，按症状查
- [Spark UI 与 REST API](docs/05-Spark-UI-与-REST-API.md) —— 让 UI 留在屏幕上、五个页面各回答什么、数据怎么取

## 持续集成

`.github/workflows/ci.yml` 在每次 push 与 PR 时跑：编译 + 依次运行四个 demo，
任何改动导致 demo 行为变化都会被发现。

## License

[Apache License 2.0](LICENSE)
