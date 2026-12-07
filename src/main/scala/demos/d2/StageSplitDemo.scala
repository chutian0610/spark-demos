package demos.d2

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted, SparkListenerStageSubmitted}

/**
 * d2 —— Stage 切分观察
 *
 * 目的：亲手验证「Stage 的边界就是 Shuffle 边界」。
 * 用 4 个分区 + 三种算子链，把结论坐实。
 *
 * 运行:
 *   ./scripts/run.sh demos.d2.StageSplitDemo
 */
object StageSplitDemo {

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("d2-stage-split").setMaster("local[2]")
    val sc = new SparkContext(conf)

    // 观察 Stage 的正确方式：挂 SparkListener 直接捕获事件，
    // 而不是翻日志字符串（setLogLevel 会被 log4j2.properties 的显式配置盖住）。
    // SparkListener 是 public API: onStageSubmitted / onStageCompleted
    // 能直接拿到 stageId、name、numTasks、parentIds，比翻日志字符串精确。
    sc.addSparkListener(new SparkListener {
      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = {
        val i = e.stageInfo
        println(f"[d2] >> Stage ${i.stageId}%2d 提交 | ${i.name}%-46s | " +
          f"taskNum=${i.numTasks}%2d | parents=${i.parentIds.mkString(",")}")
      }
      override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
        val i = e.stageInfo
        val ms = i.completionTime.getOrElse(0L) - i.submissionTime.getOrElse(0L)
        println(f"[d2] << Stage ${i.stageId}%2d 完成 | ${i.name}%-46s | ${ms}%4d ms")
      }
    })

    val rdd = sc.parallelize(1 to 100, 4)

    // ── A：无 Shuffle ────────────────────────────────────────────────
    // map / filter 都是窄依赖，reduce 在 partition 内先聚合
    val a = rdd.map(_ + 1).filter(_ > 10)
    println("=== A: 无 Shuffle ===")
    println(a.toDebugString)
    println(s"[d2] A 分区数 = ${a.getNumPartitions}   // 窄依赖 1:1 继承父分区数")
    println(s"[d2] A 结果   = ${a.sum()}")

    // ── B：有 Shuffle（reduceByKey）──────────────────────────────────
    val pairs = rdd.map(x => (x % 5, 1))
    val b = pairs.reduceByKey(_ + _)
    println("=== B: 有 Shuffle（reduceByKey）===")
    println(b.toDebugString)
    println(s"[d2] B 分区数 = ${b.getNumPartitions}")
    // 注意：上面只调 toDebugString / getNumPartitions，都不触发计算，所以看不到 Stage。
    // 必须有 Action（这里是 values.sum）才会真正提交 Job。
    println(s"[d2] B 结果 = ${b.values.sum()}")

    // ── C：有 Shuffle（groupByKey）───────────────────────────────────
    val c = pairs.groupByKey().mapValues(_.sum)
    println("=== C: 有 Shuffle（groupByKey + mapValues）===")
    println(c.toDebugString)
    println(s"[d2] C 结果 = ${c.values.sum()}")

    // ── D：Shuffle 之后的分区数从哪来 ─────────────────────────────────
    // 注意：不是 defaultParallelism！规则见 Partitioner.scala:75-79
    //   显式设了 spark.default.parallelism  -> 用它
    //   否则                              -> 取上游 RDD 分区数的最大值
    println("=== D: Shuffle 之后的分区数从哪来 ===")
    println(s"[d2] 父 RDD 分区数         = ${pairs.getNumPartitions}")
    println(s"[d2] sc.defaultParallelism = ${sc.defaultParallelism}    // = total cores = 2")
    println(s"[d2] reduceByKey 之后      = ${b.getNumPartitions}    // <- 上游分区数，不是 defaultParallelism")
    val repartitioned = rdd.repartition(7)
    println(s"[d2] repartition(7) 之后    = ${repartitioned.getNumPartitions}   // 显式指定，就是 7")
    println("[d2] （若设置了 spark.default.parallelism=3，reduceByKey 会变成 3 个分区）")

    println("""[d2] 结论：
      |  1. 窄依赖（map/filter）：子分区数 = 父分区数，1:1 继承
      |  2. 宽依赖（reduceByKey/groupByKey）：子分区数由 Partitioner.defaultPartitioner 决定
      |     —— 设了 spark.default.parallelism 就用它，否则取上游分区数的最大值
      |  3. toDebugString 里 '|' 是窄依赖，'+' 是宽依赖 —— 宽依赖就是 Stage 边界
      |  4. 对比 C：mapValues 在 groupByKey 之上，用的是 '|'（窄），不额外切 Stage
      |""".stripMargin)

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
  }
}
