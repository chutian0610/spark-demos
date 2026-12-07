package demos.d2

import org.apache.spark.{SparkConf, SparkContext}

/**
 * d2 —— Stage 切分观察
 *
 * 目的：亲手验证「Stage 的边界就是 Shuffle 边界」。
 * 这是整个源码学习的主线问题，W1 已经在 local[2] 下验证过一次，
 * 这里换成分区数 4、加上 Shuffle 变体，把结论坐实。
 *
 * 运行：
 *   sbt "runMain demos.d2.StageSplitDemo"
 */
object StageSplitDemo {

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("d2-stage-split").setMaster("local[2]")
    val sc = new SparkContext(conf)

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

    // ── C：有 Shuffle（groupByKey）───────────────────────────────────
    val c = pairs.groupByKey().mapValues(_.sum)
    println("=== C: 有 Shuffle（groupByKey + mapValues）===")
    println(c.toDebugString)

    // ── D：Shuffle 会重分区 ──────────────────────────────────────────
    println("=== D: Shuffle 改变分区数 ===")
    println(s"[d2] 父 RDD 分区数     = ${pairs.getNumPartitions}")
    println(s"[d2] reduceByKey 之后  = ${b.getNumPartitions}   // 默认 = 默认并行度")
    val repartitioned = rdd.repartition(7)
    println(s"[d2] repartition(7) 之后 = ${repartitioned.getNumPartitions}")

    println("""[d2] 结论：
      |  1. 窄依赖（map/filter）：子分区数 = 父分区数，1:1
      |  2. 宽依赖（reduceByKey/groupByKey）：子分区数 = 默认并行度，与父无关
      |  3. toDebugString 里 '|' 是窄依赖，'+' 是宽依赖 —— 宽依赖就是 Stage 边界
      |""".stripMargin)

    sc.stop()
  }
}
