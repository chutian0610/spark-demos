package demos.d9

import scala.collection.mutable

import org.apache.spark.{SparkConf, SparkContext, SparkException, TaskContext}
import org.apache.spark.scheduler.{
  SparkListener, SparkListenerJobStart, SparkListenerStageCompleted,
  SparkListenerStageSubmitted, SparkListenerTaskEnd, SparkListenerTaskStart}

/**
 * d9 —— Stage 与 Task 的对象模型：三层生命周期、attempt 与失败重试
 *
 * d6 讲 Stage 怎么被造出来，d8 讲凭什么这么切，d9 讲造出来之后它们怎么活：
 *   1. Job → Stage → Task 三层是怎么嵌套的，一个 Stage 自己带哪些字段；
 *   2. Stage 的 attempt 机制 —— 一次失败会不会换一次 Stage attempt；
 *   3. Task 失败时到底重跑什么（重跑这个 task，还是重跑整个 Stage）；
 *   4. Stage 的 Task 数是不是等于 RDD 的分区数（不是）。
 *
 * 全部用 SparkListener 抓结构化事件，不翻日志。
 *
 * 运行:
 *   ./scripts/run.sh demos.d9.StageLifecycle
 */
object StageLifecycle {

  /**
   * 挂一个 listener，把 Job / Stage / Task 的事件按时间顺序打出来。
   * 每个 SparkContext 都要单独挂 —— listener 是绑在 context 上的。
   */
  private def watch(sc: SparkContext): Unit = {
    // task 起止时间自己记：SparkListenerTaskEnd 里没有耗时字段
    val launchAt = mutable.Map.empty[(Int, Int, Int), Long]

    sc.addSparkListener(new SparkListener {
      override def onJobStart(e: SparkListenerJobStart): Unit = {
        println(f"[d9] >> Job ${e.jobId} 提交 | stageIds=${e.stageIds.mkString(",")}")
      }

      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = {
        val i = e.stageInfo
        // details 就是 callSite.longForm —— UI 上那条调用栈。取首帧的方法名（不含行号），
        // 行号会随代码挪动而变，打印出来文档就过期了。
        val topFrame = i.details.linesIterator.toList.headOption
          .map(_.takeWhile(_ != '(')).getOrElse("?")
        println(f"[d9] >> Stage ${i.stageId} 提交 | attempt=${i.attemptNumber} | " +
          f"tasks=${i.numTasks} | parents=${i.parentIds.mkString(",")} | " +
          f"调用栈=${i.details.linesIterator.size} 帧(首帧 $topFrame)")
      }

      override def onTaskStart(e: SparkListenerTaskStart): Unit = {
        val t = e.taskInfo
        launchAt((e.stageId, t.partitionId, t.attemptNumber)) = System.currentTimeMillis()
        println(f"[d9]    >> Task 起 | stage=${e.stageId} stageAttempt=${e.stageAttemptId} | " +
          f"partition=${t.partitionId} taskAttempt=${t.attemptNumber}")
      }

      override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
        val t = e.taskInfo
        val start = launchAt.getOrElse((e.stageId, t.partitionId, t.attemptNumber), 0L)
        val cost = if (start == 0L) 0L else System.currentTimeMillis() - start
        // reason 对普通异常是 ExceptionFailure(...)，很长，只取类型名
        val reason = e.reason.toString.takeWhile(_ != '(')
        println(f"[d9]    << Task 止 | stage=${e.stageId} stageAttempt=${e.stageAttemptId} | " +
          f"partition=${t.partitionId} taskAttempt=${t.attemptNumber} | " +
          f"reason=$reason | ${cost}ms")
      }

      override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
        val i = e.stageInfo
        println(f"[d9] << Stage ${i.stageId} 完成 | attempt=${i.attemptNumber} | tasks=${i.numTasks}")
      }
    })
  }

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf()
      .setAppName("d9-stage-lifecycle")
      // local[N, M]：N 个线程 + 最多 M 次失败重试。
      // 不写第二个数字的话是 local[N] —— 那里面的重试上限是硬编码的 1，
      // task 失败一次整个 Stage 就挂了（见场景 D 的对照）。
      .setMaster("local[2, 4]")
      // 关掉控制台进度条，否则它会往 stdout 里刷进度，跟本 demo 的输出混在一起
      .set("spark.ui.consoleProgress.enable", "false")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")
    watch(sc)

    println("=== A: Job → Stage → Task 三层嵌套 ===")
    // 一个 shuffle 边界 ⇒ 两个 Stage：上游是 ShuffleMapStage，下游是 ResultStage。
    val base = sc.parallelize(1 to 8, 4)
    val reduced = base.map(x => (x % 3, x)).reduceByKey(_ + _)
    println(s"[d9] (血缘里的 RDD 分区数 = ${reduced.getNumPartitions})")
    println(s"[d9] count = ${reduced.count()}")

    println()
    println("=== B: Task 失败时到底重跑什么 ===")
    // 分区 2 的 task 第一次必失败、第二次成功。
    // 用 TaskContext.attemptNumber() 区分「第几次尝试」——
    // 注意它是 **task 的** attempt，不是 Stage 的 attempt。
    val flaky = base.map { x =>
      val tc = TaskContext.get()
      if (tc.partitionId() == 2 && tc.attemptNumber() == 0) {
        throw new RuntimeException("d9 故意失败一次")
      }
      x
    }
    flaky.sum()
    println("[d9] 观察点：失败的 task 在**同一个 Stage attempt 内**重跑 ——")
    println("[d9]         taskAttempt 从 0 变成 1，Stage 的 attempt 始终是 0。")

    println()
    println("=== C: Stage 的 Task 数不等于 RDD 的分区数 ===")
    // first() 只算第一个分区：ResultStage 的 partitions 只有 [0]。
    // RDD 还是 4 个分区，但这个 Stage 只会造 1 个 Task。
    val firstValue = base.first()
    println(s"[d9] first() = $firstValue")
    println("[d9] 观察点：RDD 有 4 个分区，Stage 的 tasks=1 —— ")
    println("[d9]         Task 数是「这个 Stage 要算几个分区」，不是「RDD 有几个分区」。")

    println()
    println("=== D: 对照 —— local[2] 下失败一次就挂 ===")
    // 换一个 SparkContext：master 写成 local[2]，没有第二个数字。
    // SparkContext 里 local[N] 用的重试上限是 MAX_LOCAL_TASK_FAILURES = 1（硬编码），
    // 不是 spark.task.maxFailures（默认 4）。所以 task 失败一次，Stage 直接挂。
    sc.stop()
    val sc2 = new SparkContext(new SparkConf()
      .setAppName("d9-stage-lifecycle-localN")
      .setMaster("local[2]")
      .set("spark.ui.consoleProgress.enable", "false"))
    sc2.setLogLevel("WARN")
    watch(sc2)
    val sc2Base = sc2.parallelize(1 to 4, 4)
    val sc2Flaky = sc2Base.map { x =>
      val tc = TaskContext.get()
      if (tc.partitionId() == 2 && tc.attemptNumber() == 0) {
        throw new RuntimeException("d9 故意失败一次")
      }
      x
    }
    try {
      sc2Flaky.sum()
    } catch {
      case e: SparkException =>
        println(s"[d9] 观察点：异常直接抛给 Driver，Stage 没重试 ——")
        // 只取 "most recent failure" 之前的一段：那句里带着关键信息
        // 「Task 2 in stage 0.0 failed 1 times」
        val head = e.getMessage.split("most recent failure").head.trim
        println(s"[d9]         $head")
    }
    sc2.stop()

    println()
    println("""[d9] 结论：
      |  1. 三层嵌套：Job 提交 → Stage 提交 → Task 起止 → Stage 完成
      |     Stage 一提交就带 attempt / tasks / parents / 调用栈 四个关键字段
      |  2. Task 数 = 该 Stage 要算的分区数。first() 只算一个分区 ⇒ tasks=1，
      |     即使 RDD 有 4 个分区
      |  3. parents 记的是 Stage 之间的依赖（父 Stage 的 id），
      |     也就是血缘里的 Shuffle 边界
      |  4. Task 失败只在**同一个 Stage attempt 内**重跑那个 task：
      |     taskAttempt 0 → 1，Stage 的 attempt 始终是 0
      |  5. Stage 的 attempt 什么时候才 +1？—— 下游拉不到上游数据（FetchFailed）时，
      |     整个 Stage 重来。这条路径本 demo 没复现，结论来自源码
      |     （DAGScheduler.handleTaskFailure）
      |  6. 重试上限由 master 串决定：local[N, M] 的 M 是重试次数；
      |     local[N] 没有 M，走的是硬编码的 MAX_LOCAL_TASK_FAILURES = 1
      |     （SparkContext.scala:3109）—— 失败一次就挂，不重试。
      |     集群模式下才是配置项 spark.task.maxFailures（默认 4）
      |""".stripMargin)

    demos.DemoKit.keepAliveIfRequested(args)
    sc2.stop()
  }
}
