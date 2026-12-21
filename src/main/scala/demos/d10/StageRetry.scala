package demos.d10

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}

import org.apache.spark.{ExceptionFailure, FetchFailed, SparkConf, SparkContext, SparkException, Success}
import org.apache.spark.scheduler.{
  SparkListener, SparkListenerStageCompleted, SparkListenerStageSubmitted,
  SparkListenerTaskEnd}

/**
 * d10 —— Stage 级重试：上游数据没了，整个 Stage 重来
 *
 * d9 观察到的是 task 级重试（同一个 Stage attempt 内重跑那一个分区）。
 * 这一条走另一条路：**下游拉不到上游数据**（FetchFailed）时，
 * 上游那个 Stage 必须整体重来 —— Stage 的 attempt 因此 +1。
 *
 * 怎么造出 FetchFailed：
 *   1. 作业是 parallelize → map → reduceByKey，map 端会写 shuffle 输出；
 *   2. 第一个 map task 跑完（输出已经写盘），记下它所在的 executor；
 *   3. 把那个 executor 杀掉 —— 它上面已经写好的 shuffle 输出随之消失；
 *   4. reduce task 去 fetch 时拿不到，抛 FetchFailed；
 *   5. 调度器把上游 Stage 重新提交一次 —— 它的 attempt 从 0 变成 1。
 *
 * 需要一个真的集群：driver 连到 standalone master，executor 跑在集群里。
 * 同一个 JVM 里同时只能有一个 SparkContext，所以 driver 用 client 模式，
 * executor 仍然是集群里的独立进程 —— 这正是 FetchFailed 需要的前提。
 *
 * 运行:
 *   SPARK_DIST=$HOME/Study/spark-3.5.10-bin-hadoop3 ./scripts/start-standalone.sh start
 *   ./scripts/run.sh demos.d10.StageRetry spark://$(hostname):7077
 */
object StageRetry {

  def main(args: Array[String]): Unit = {
    val master = if (args.nonEmpty) args(0) else "spark://localhost:7077"

    val conf = new SparkConf()
      .setAppName("d10-stage-retry")
      .setMaster(master)
      // 两个 executor、各一个 core —— 保证 map task 会分散到两个进程上，
      // 杀一个不会把整个 Stage 的输出都带走。
      .set("spark.executor.instances", "2")
      .set("spark.executor.cores", "1")
      .set("spark.executor.memory", "512m")
      .set("spark.ui.consoleProgress.enable", "false")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    /** 第一个跑完的 map task 落在哪个 executor 上 —— 那就是目标。 */
    val victim = new AtomicReference[String](null)
    val killed = new AtomicBoolean(false)

    sc.addSparkListener(new SparkListener {
      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = {
        val i = e.stageInfo
        println("[d10] >> Stage " + i.stageId + " 提交 | attempt=" + i.attemptNumber +
          " | tasks=" + i.numTasks + " | parents=" + i.parentIds.mkString(","))
      }

      override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
        val t = e.taskInfo
        val reason = e.reason match {
          case Success => "Success"
          case _: FetchFailed => "FetchFailed"
          case _: ExceptionFailure => "ExceptionFailure"
          case other => other.toString.takeWhile(_ != '(')
        }
        println("[d10]    << Task 止 | stage=" + e.stageId + " stageAttempt=" + e.stageAttemptId +
          " | partition=" + t.partitionId + " | executor=" + t.executorId + " | reason=" + reason)
        // 第一个成功的 map task：它的 shuffle 输出已经写好了，
        // executor 一死，这份输出就变成「有 id 没数据」的悬空引用。
        if (victim.get() == null && e.stageId == 0 && e.reason == Success) {
          victim.set(t.executorId)
        }
      }

      override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
        val i = e.stageInfo
        println("[d10] << Stage " + i.stageId + " 完成 | attempt=" + i.attemptNumber +
          " | tasks=" + i.numTasks)
      }
    })

    // 杀 executor 的动作不能在 listener 回调里做：killExecutor 是阻塞调用，
    // 而回调跑在 DAGScheduler 的事件循环线程上，阻塞它会把调度器卡死。
    val killer = new Thread(() => {
      while (victim.get() == null) {
        Thread.sleep(20)
      }
      val id = victim.get()
      // 立刻杀，不能等：map stage 只剩几个 task，等久了这个窗口就关了。
      // 被杀的那个 executor 上已经写好的 shuffle 输出会一起消失，
      // 而 map stage 里它还在跑的那个 task 会被重试到别的 executor 上。
      println("[d10] >>> 杀掉 executor " + id + "（它上面写好的 shuffle 输出会一起消失）")
      killed.set(sc.killExecutor(id))
    })
    killer.setDaemon(true)
    killer.start()

    println("[d10] master = " + master)

    // 8 个分区、每个 executor 1 core → map 端有 4 轮 task 要跑。
    // 第一轮跑完就杀 executor，窗口够宽：
    // 被杀的那个 executor 上「已写好的输出」和「还在跑的 task」同时受影响。
    val rdd = sc.parallelize(1 to 16, 8).map(x => (x % 2, x)).reduceByKey(_ + _)
    try {
      val n = rdd.count()
      println("[d10] count = " + n)
    } catch {
      case e: SparkException =>
        println("[d10] 作业异常终止：" + e.getMessage.take(160))
    }

    killer.join(2000)

    println()
    println("""[d10] 结论：
      |  1. 上游 Stage 被提交了两次，attempt 从 0 变成 1 ——
      |     这就是「Stage 级重试」：Stage 对象被重新提交了一次，
      |     makeNewStageAttempt 把 attemptNumber 加一
      |  2. 触发条件是 FetchFailed：reduce task 去 fetch map 端写的 shuffle 输出，
      |     而那个 executor 已经死了，输出没了
      |  3. 重跑的不是整个 Stage：findMissingPartitions 只把「输出没了」的那几个分区
      |     挑出来重跑（被杀的 executor 上有几份输出，就重跑几个），其余分区直接复用。
      |     同理，重试时 ResultStage 也只补「还没成功的那几个 task」
      |  4. 跟 d9 的 task 级重试对比：task 级重试 attempt 不变、只重跑一个分区；
      |     Stage 级重试 attempt +1、Stage 被重新提交一次
      |""".stripMargin)

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
  }
}
