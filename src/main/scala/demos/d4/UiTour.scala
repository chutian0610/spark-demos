package demos.d4

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted}

/**
 * d4 —— Spark UI 导览
 *
 * 目的：把 Spark UI 的每个页面和一次真实运行对应起来 ——
 * 每个页面到底能回答什么问题，页面上那些数字是从哪来的。
 *
 * 运行:
 *   ./scripts/run.sh demos.d4.UiTour --keep-alive
 *   然后打开 http://localhost:4040
 *
 * 每一步之后都有提示告诉你: 现在去看哪个页、看哪个字段。
 */
object UiTour {

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("d4-ui-tour").setMaster("local[2]")
    val sc = new SparkContext(conf)

    // 把 Stage 的 shuffle 字节数打出来 —— UI 上 Stages 页显示的就是同一个数字
    sc.addSparkListener(new SparkListener {
      override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
        val m = e.stageInfo.taskMetrics
        if (m.shuffleWriteMetrics.bytesWritten > 0 || m.shuffleReadMetrics.totalBytesRead > 0) {
          // 不用 stageInfo.name —— 它带源码行号, 代码一挪就过时了
          println(f"[d4]     Stage ${e.stageInfo.stageId}%2d  " +
            f"shuffle写=${m.shuffleWriteMetrics.bytesWritten}%7d B  " +
            f"shuffle读=${m.shuffleReadMetrics.totalBytesRead}%7d B")
        }
      }
    })

    val rdd = sc.parallelize(1 to 10000, 4)

    // ── ① Jobs 页 ────────────────────────────────────────────────
    println()
    println("[d4] ① 触发第一个 Action")
    println("[d4]    UI -> Jobs 页: 会多出第一条 Job 记录")
    println("[d4]    看: Description 认得出是哪个 Action; Duration 是这次 Action 的耗时")
    val sum1 = rdd.map(_.toLong * 2).sum()
    println(s"[d4]    sum1 = ${sum1.toLong}")

    // ── ② Stages 页 ───────────────────────────────────────────────
    println()
    println("[d4] ② 触发一次 Shuffle")
    println("[d4]    UI -> Stages 页: 多出一个 Stage, 点进去看 DAG 图")
    println("[d4]    看: 上游 Stage 标着 Shuffle Write, 下游标着 Shuffle Read;")
    println("[d4]        两者的字节数必须相等 —— 这是 Shuffle 数据流的起点与终点")
    val grouped = rdd.map(x => (x % 10, x)).groupByKey().mapValues(_.sum)
    val sum2 = grouped.values.map(_.toLong).sum()
    println(s"[d4]    sum2 = ${sum2.toLong}")

    // ── ③ Storage 页 ──────────────────────────────────────────────
    println()
    println("[d4] ③ 缓存一个 RDD")
    println("[d4]    UI -> Storage 页: 多出一个 BlockManager, 列出被缓存的分区")
    println("[d4]    看: Cached Partitions 那一列; 内存不够时会往磁盘溢写")
    val cached = rdd.map(_ + 1).cache()
    val sum3 = cached.map(_.toLong).sum()   // Action 才会真正把分区塞进缓存
    println(s"[d4]    sum3 = ${sum3.toLong}   (已缓存)")
    println(s"[d4]    再算一次会命中缓存: ${cached.sum().toLong}")

    // ── ④ Executors 页 ────────────────────────────────────────────
    println()
    println("[d4] ④ 看 Executor 的资源消耗")
    println("[d4]    UI -> Executors 页: 1 个 executor, id=driver, totalCores=2")
    println("[d4]    看: GC Time 涨得多说明内存压力大; Shuffle Read/Write 统计整个 JVM 的总量")
    println(s"[d4]    并发上限 = ${sc.defaultParallelism}, 本次分区数 = ${cached.getNumPartitions}")

    // ── ⑤ Environment 页 ─────────────────────────────────────────
    println()
    println("[d4] ⑤ 看配置的实际生效值")
    println("[d4]    UI -> Environment 页: 所有配置项 + Spark Properties + 系统属性")
    println("[d4]    看: 排查参数问题时, 这里比翻文档准 —— 它显示的是真正生效的值")
    println(s"[d4]    例: spark.executor.id = ${sc.getConf.get("spark.executor.id")}")
    println(s"[d4]    例: spark.default.parallelism = ${sc.getConf.get("spark.default.parallelism", "<未设置>")}")

    println()
    println("[d4] 导览结束。UI 上还能看: 每个 Task 的耗时分布、失败重试记录、")
    println("[d4] Driver/Executor 的 stderr 日志、环境变量、Spark Properties 全量。")

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
  }
}
