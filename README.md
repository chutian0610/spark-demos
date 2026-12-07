# spark-demos

[![CI](https://github.com/chutian0610/spark-demos/actions/workflows/ci.yml/badge.svg)](https://github.com/chutian0610/spark-demos/actions/workflows/ci.yml)

可运行、可打断点的 **Apache Spark 实验场**。

在读 Spark 源码之前，先把现象亲手跑出来 —— 「Stage 的边界就是 Shuffle 边界」这句话，
读源码时看到的是一行类型判定，跑一遍看到的是 Stage 编号和 `parents` 字段。

## 特性

- **五个可运行程序**：最小可运行 / Stage 切分观察 / 断点靶子 / Spark UI 导览 / class 来源诊断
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

> 跑 demo **不需要** Spark 源码，只有要在 Spark 内部下断点时才需要。
> 版本必须与 `build.sbt` 里的 `spark-core` 依赖严格一致（**3.5.10**），
> 否则字节码与源码行号对不上，断点会落在错误位置。
>
> 环境安装步骤见 [本地环境搭建](docs/01-本地环境搭建.md)。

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
│   └── d3/DebugTarget.scala        # 断点靶子
├── src/main/resources/
│   └── log4j2.properties           # 日志级别
└── docs/                           # 见下方文档索引
```

## Demo 一览

| Demo | 验证什么 |
|---|---|
| [`d1.HelloSpark`](src/main/scala/demos/d1/HelloSpark.scala) | 环境、并行度、血缘 |
| [`d2.StageSplitDemo`](src/main/scala/demos/d2/StageSplitDemo.scala) | Stage 如何被切分 |
| [`d3.DebugTarget`](src/main/scala/demos/d3/DebugTarget.scala) | 断点落点、Task 在哪个线程跑 |
| [`d4.UiTour`](src/main/scala/demos/d4/UiTour.scala) | Spark UI 导览：每个页面能回答什么问题 |
| [`d0.ClassSource`](src/main/scala/demos/d0/ClassSource.scala) | *（诊断工具）* 关键 class 实际从哪加载 |

每个 demo 的完整输出与结论解读见 **[Demo 说明](docs/03-Demo说明.md)**。

## 四种跑法，怎么选

| 场景 | 用什么 | 命令 |
|---|---|---|
| 日常跑一个 demo | sbt | `./scripts/run.sh demos.d1.HelloSpark` |
| 留住 Spark UI 看 | sbt + `--keep-alive` | `./scripts/run.sh demos.d1.HelloSpark --keep-alive` |
| 在 IDE 里改代码 + 下断点 | IDEA 运行配置 | 见 [断点调试指南](docs/02-断点调试指南.md) |
| 改 Spark 源码看效果 | `run-local.sh` | `./scripts/run-local.sh /path/to/spark demos.d1.HelloSpark` |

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
| `scripts/jvm-options.txt` | JVM 参数的唯一来源（`build.sbt` 与脚本共用） |

## 文档

- [本地环境搭建](docs/01-本地环境搭建.md) —— 装什么、怎么跑、报错怎么查
- [断点调试指南](docs/02-断点调试指南.md) —— 怎么对 Spark 源码下断点并命中
- [Demo 说明](docs/03-Demo说明.md) —— 每个 demo 的完整输出与结论解读
- [常见问题](docs/04-常见问题.md) —— 报错症状 → 根因 → 解决，按症状查

## 持续集成

`.github/workflows/ci.yml` 在每次 push 与 PR 时跑：编译 + 依次运行四个 demo，
任何改动导致 demo 行为变化都会被发现。

## License

[Apache License 2.0](LICENSE)
