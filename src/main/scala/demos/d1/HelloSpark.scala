package demos.d1

import org.apache.spark.{SparkConf, SparkContext}

/**
 * d1 —— 最小可运行程序
 *
 * 目的：确认本地环境 OK；并认清两个角色分别跑在哪：
 *   - Executor —— local 模式下它不是独立进程，而是 Driver 进程内的工作线程
 *   - 并发度（totalCores）vs 任务量（分区数）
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

    // parallelize(数据, 分区数) —— 第二个参数决定的是任务量，不是并发度
    val nums = sc.parallelize(1 to 100, 4)

    // Executor 是谁：local 模式下 Spark 把 executorId 设成了字符串 "driver" ——
    // 因为 Executor 就建在 Driver 进程里（isLocal = true），不是独立 JVM。
    // 所以 ps 里看不到 executor 进程，但 UI 的 Executors 页有一个 id=driver 的条目。
    //
    // 注意: 这里不能用 addSparkListener 监听 onExecutorAdded —— 那个事件在
    // SparkContext 构造期间就 post 了，而 listener 是构造之后才注册的，
    // 异步 dispatcher 早把事件处理完了，所以永远收不到。想观察 executor，去问 UI。
    val executorId = sc.getConf.get("spark.executor.id")
    println(s"[d1] executor id        = $executorId   // local 模式: Driver 自己, 非独立进程")
    println(s"[d1] defaultParallelism = ${sc.defaultParallelism}   // 并发度: local[2] -> 2")
    println(s"[d1] 分区数(任务量)      = ${nums.getNumPartitions}      // 4 个 Task, 挤在 2 个 core 上分两波跑")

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
