# 添加新 demo

> 这个仓库真正的价值不在于「有几个 demo」，而在于**加一个新 demo 的成本足够低**。
> 这篇把约定写清楚：加一个 demo 要动哪几个地方、遵守哪些规矩、怎么让它出现在文档和 CI 里。

## 1. 目录与命名

一个 demo 占三处位置，编号从 `d0` 开始递增：

| 位置 | 路径 | 说明 |
|---|---|---|
| 源码 | `src/main/scala/demos/dN/ClassName.scala` | 类名大驼峰，与文件名一致 |
| 文档 | `docs/demos/dN-ClassName.md` | 独立一篇，别都塞进一个文件 |
| CI | `.github/workflows/ci.yml` | 加一行 `sbt -batch "runMain demos.dN.ClassName"` |

输出前缀统一用 `[dN] `，这样多个 demo 的输出混在一起也能分辨：

```text
[d2] A 分区数 = 4   // 窄依赖 1:1 继承父分区数
[d2] >> Stage  0 提交 | sum at StageSplitDemo.scala:46 | taskNum= 4 | parents=
```

`d0` 是诊断工具（`ClassSource`），不算教学 demo，但同样遵守上面的约定。

一个例外是 **REPL 探针脚本**（比如 `d7/ReplProbe.scala`）：它用 REPL 顶层语句语法，
不是合法的 Scala 2 编译单元，只能由 `spark-shell -i` 解释执行。
这类文件照样放在对应 demo 的源码目录里（代码聚在一起），但在 `build.sbt` 里
排除在编译之外 —— 否则 `sbt compile` 直接报错。

## 2. 骨架

```scala
package demos.d6

import org.apache.spark.{SparkConf, SparkContext}

/**
 * d6 —— 一句话说清它验证什么
 *
 * 目的：……
 *
 * 运行:
 *   ./scripts/run.sh demos.d6.YourDemo
 */
object YourDemo {

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("d6-your-demo")
    val sc = new SparkContext(conf)

    // …… 验证逻辑 ……

    // 收尾：先阻塞（如果加了 --keep-alive），再 stop
    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
    println("[d6] done. Spark UI: http://localhost:4040")
  }
}
```

两点约定：

- **注释用中文写清楚「为什么」，不要复述代码在做什么**。demo 是给三个月后的自己看的，
  重点是「这条结论是怎么来的」；
- **不要加 ASF 许可证头**。那是 `apache/spark` 源码树的要求，本仓库是独立项目。

## 3. 生命周期：每个 demo 都要支持 `--keep-alive`

Spark UI 跟着 `SparkContext` 一起关，而 `sc.stop()` 一执行 UI 就没了。所以每个 demo
在 `sc.stop()` **之前**都要调一次：

```scala
demos.DemoKit.keepAliveIfRequested(args)
```

它会检查 `args` 里有没有 `--keep-alive`（可选 `--keep-alive=4042` 指定端口），
有就起一个本地 HTTP 服务并把主线程挂住，直到收到 `/shutdown`。
没带这个参数就直接返回，什么都不做 —— 所以 CI 里不用管它。

协议的细节（端点、daemon 线程那个坑）见 [Spark UI 与 REST API](05-Spark-UI-与-REST-API.md)。

## 4. 观察类 demo 的三条约定

不是每个 demo 都要遵守，但凡是「用输出证明一个结论」的 demo，这三条能省掉很多麻烦。

**① 用 `SparkListener`，不要翻日志字符串**

```scala
sc.addSparkListener(new SparkListener {
  override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
    println(f"[d2] << Stage ${e.stageInfo.stageId} 完成 | " +
      s"taskNum= ${e.stageInfo.numTasks} | parents= ${e.stageInfo.parentIds.mkString(",")}")
  }
})
```

`SparkListener` 是 public API，拿到的 `stageId` / `numTasks` / `parentIds` 都是结构化字段。
翻日志字符串则要提防日志格式变化、级别被压、以及同一条日志在别的场景下重复出现。

**② 不要打印 `stageInfo.name`**

`stageInfo.name` 形如 `sum at StageSplitDemo.scala:46` —— **带源码行号**。
代码挪一行、格式化一下，这个字符串就变了，文档里的示例输出随即过期。

要用就用不含行号的信息：`stageId`、`numTasks`、`parentIds`。

**③ 打印结论，不要打印原始对象**

```scala
// 不好：读者得自己数有几个分区
println(s"[d1] 分区数 = ${rdd.partitions.length}")

// 好：直接给结论
println(s"[d1] 分区数(任务量) = ${rdd.getNumPartitions}   // 4 个 Task, 挤在 2 个 core 上分两波跑")
```

`d4.UiTour` 里每一步都带一句「现在去看哪个页、看什么」——
输出是给人看的指引，不是数据 dumps。

## 5. 文档怎么写

每个 demo 一篇，结构固定三段：

```markdown
# dN · ClassName

一句话说清它验证什么。源码：[`demos/dN/ClassName.scala`](../../src/main/scala/demos/dN/ClassName.scala)

## 怎么跑
## 输出          ← 照抄真实运行结果
## 解读          ← 给出「为什么」，不是复述输出
```

两条要求：

- **输出必须是真跑出来的**，不是手写的。改完代码记得重跑一遍再贴；
- **解读要给机制**。「Stage 的边界就是 Shuffle 边界」要补上「因为
  `DAGScheduler` 只在 `ShuffleDependency` 处切」，否则读者只是记住了结论。

## 6. 登记：四处都要改

加完代码别忘了这四处，漏一处就会有人找不到：

1. **新建** `docs/demos/dN-ClassName.md`；
2. `docs/demos/README.md` 的表格加一行；
3. `README.md` 的「Demo 一览」和「每个 demo 对应博客的哪一篇」两张表；
4. `.github/workflows/ci.yml` 的 `Run demos` 步骤加一行。

第 3 张表尤其重要 —— 它是 demo 和博客之间的索引。博客文章里写了结论，
就得在这里指回对应的 demo；反之新增 demo 时，也顺手想想它对应哪篇（或哪篇新）文章。

## 7. CI 里的注意事项

```yaml
      - name: Run demos
        # 注意: 不能带 --keep-alive —— 那样进程不会退出，CI 会挂住
        run: |
          sbt -batch "runMain demos.d0.ClassSource"
          sbt -batch "runMain demos.d1.HelloSpark"
```

两点：

- **不能带 `--keep-alive`**，否则主线程被挂住，CI 永远等不到退出；
- **不需要单独 build**。`sbt "runMain ..."` 会自己编译。
  但要注意**每行 `runMain` 都是独立的一次 sbt 启动**——每次都要重新加载工程、解析依赖。
  demo 变多之后，可以把多个命令塞进同一次调用：

  ```yaml
        run: |
          sbt -batch "runMain demos.d0.ClassSource" "runMain demos.d1.HelloSpark"
  ```

## 8. 自检清单

- [ ] `./scripts/run.sh demos.dN.YourDemo` 能跑通，输出前缀是 `[dN] `
- [ ] 加了 `--keep-alive` 时 UI 留在屏幕上，`curl /shutdown` 能正常收尾
- [ ] 输出里没有 `stageInfo.name` 这类带源码行号的字符串
- [ ] `docs/demos/dN-YourDemo.md` 写好了，「输出」是真实运行结果
- [ ] `docs/demos/README.md`、`README.md` 两张表、CI 配置都登记了
- [ ] `sbt compile` 通过
