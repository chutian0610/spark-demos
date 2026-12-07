package demos.d3

import org.apache.spark.{SparkConf, SparkContext}

/**
 * d3 —— 断点靶子
 *
 * 目的：让 IDEA 的断点有明确落点，并能看清 Task 的执行现场。
 *
 * 建议的断点位置（由浅入深）：
 *   1. 本文件闭包内               —— 看到单个 partition 的数据、线程名
 *   2. 本文件 Action 处           —— Driver 侧，看到 Task 调度信息
 *   3. Spark 源码 core/src/main/scala/org/apache/spark/rdd/RDD.scala
 *      的 map 方法 —— 看 Spark 怎么造出 MapPartitionsRDD
 *   4. Spark 源码 core/src/main/scala/org/apache/spark/executor/Executor.scala
 *      里的 class TaskRunner —— Task 的真正入口
 *
 * 运行（带调试端口）:
 *   ./scripts/debug.sh demos.d3.DebugTarget
 *   然后在 IDEA 里 Remote JVM Debug -> localhost:5005
 */
object DebugTarget {

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("d3-debug-target").setMaster("local[2]")
    val sc = new SparkContext(conf)

    println("[d3] ==== Driver 侧：准备构造 RDD ====")
    val rdd = sc.parallelize(1 to 20, 4)

    println("[d3] ==== 下面这行是闭包，断点会停在闭包内 ====")
    val mapped = rdd.mapPartitionsWithIndex { (idx, iter) =>
      // ← 【断点 1】在这里下断点
      //   观察点：
      //     idx                 —— 分区号，0..3
      //     Thread.currentThread().getName() —— local 模式下形如
      //                          "Executor task launch worker-1"
      //     iter                —— 这个分区里的实际数据
      println(s"[d3] partition=$idx thread=${Thread.currentThread().getName}")
      iter.map(x => x * 2)
    }

    println("[d3] ==== Driver 侧：触发 Action ====")
    // ← 【断点 2】在这里下断点，然后 Step Into 就能进到 Spark 源码里
    val sum = mapped.filter(_ > 20).sum()
    println(s"[d3] sum = $sum")

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
  }
}
