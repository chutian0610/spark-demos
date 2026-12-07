package demos.d1

import org.apache.spark.{SparkConf, SparkContext}

/**
 * d1 —— 最小可运行程序
 *
 * 目的：确认本地环境 OK；建立「跑起来」的肌肉记忆。
 *
 * 运行:
 *   ./scripts/run.sh demos.d1.HelloSpark
 *   然后打开 http://localhost:4040 看 Spark UI
 */
object HelloSpark {

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf()
      .setAppName("d1-hello")
      .setMaster("local[2]")
    val sc = new SparkContext(conf)

    // parallelize(数据, 分区数) —— 第二个参数决定并行度
    val nums = sc.parallelize(1 to 100, 4)

    println(s"[d1] appId            = ${sc.applicationId}")
    println(s"[d1] defaultParallelism = ${sc.defaultParallelism}   // local[2] -> 2")
    println(s"[d1] 分区数            = ${nums.getNumPartitions}      // parallelize 显式给了 4")

    // Transformation 是惰性的，这里只是建了血缘
    val mapped = nums.map(_ * 2).filter(_ % 3 == 0)
    println(s"[d1] 血缘（Action 之前就能看到）:\n${mapped.toDebugString}")

    // Action 触发真正执行
    val result = mapped.sum()
    println(s"[d1] sum = $result")

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
    println("[d1] done. Spark UI: http://localhost:4040")
  }
}
