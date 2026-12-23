package demos.d11

import scala.collection.JavaConverters._
import scala.collection.mutable

import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.{LogEvent, LoggerContext}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.logging.log4j.core.layout.PatternLayout

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.scheduler.{
  SparkListener, SparkListenerJobEnd, SparkListenerJobStart,
  SparkListenerStageCompleted, SparkListenerStageSubmitted, SparkListenerTaskEnd}

/**
 * d11 —— DAGScheduler 是怎么调度的：谁在跑、谁在等、状态怎么流转
 *
 * d9/d10 讲的是 Stage 与 Task 这两个对象怎么活。
 * 这一条把视角挪到 Driver 的调度器：**一行 Action 之后，Driver 内部跑过哪些方法、
 * 调度状态怎么一步步流转**。
 *
 * 要看清三件事：
 *   1. 用户线程在哪儿等 —— 它 submitJob 之后就阻塞了，直到有人唤醒它
 *   2. 调度器线程在跑什么 —— DAGScheduler 只有一个事件循环线程，
 *      所有状态变更都在它上面发生
 *   3. Stage 怎么从「等待」走到「运行」再走到「完成」—— 靠依赖关系驱动
 *
 * 三条证据线：
 *   A. 实时抓栈：把 Action 扔到独立线程上跑，主线程反复读
 *      Thread.getAllStackTraces()，看两个线程各自卡在哪个方法里
 *   B. DAGScheduler 自己的决策日志：挂一个 log4j2 appender 把 INFO 日志按顺序截下来。
 *      这条线是**确定性的** —— 日志是调度器自己写的，顺序就是它做决策的顺序。
 *   C. 事件时间线：挂一个 SparkListener，看 Job / Stage / Task 事件按什么顺序到达
 *
 * 运行:
 *   ./scripts/run.sh demos.d11.SchedulerTrace
 */
object SchedulerTrace {

  /** 调度器事件循环线程的名字（EventLoop 的构造参数）。 */
  private val SchedulerThreadName = "dag-scheduler-event-loop"

  /** 用户 Action 线程的名字。 */
  private val UserThreadName = "user-action-thread"

  /**
   * 只保留 spark 自己的帧 —— JDK 内部的帧对读调用链没帮助。
   *
   * 还要滤掉 lambda 相关的帧（`$anonfun$` / `Lambda$xxx`）：
   * 它们是编译器生成的管道，读调用链时是噪声；而且 `Lambda$908/0x0000...`
   * 里的地址每次运行都变，贴进文档就废了。
   */
  private def sparkFrames(frames: Array[StackTraceElement]): Seq[String] =
    frames.filter(f => f.getClassName.startsWith("org.apache.spark"))
      .filterNot(f => f.getClassName.contains("Lambda$") || f.getMethodName.contains("$anonfun$"))
      .map(f => s"${f.getClassName.split('.').last}.${f.getMethodName}")
      .foldLeft(Seq.empty[String]) { (acc, name) =>
        // 同一个方法连续出现两次（重载）只留一次
        if (acc.lastOption.contains(name)) acc else acc :+ name
      }

  /**
   * 阶段表：`判定关键字` → (`阶段名`, 这条链上值得展示的帧)。
   *
   * 判定按**栈顶往下**找第一个命中的帧 —— 越靠上的帧越具体，
   * 所以规则要从具体写到宽泛。
   *
   * 这里刻意用**粗粒度**的阶段名：抓栈是采样的，短窗口可能整个错过，
   * 而且同一次调用里落到哪一帧也不确定。细到方法级的顺序要去看源码和决策日志，
   * 抓栈只负责回答「此刻是哪个线程、卡在哪一类事情上」。
   */
  private val schedulerPhases: Seq[(String, String, Seq[String])] = Seq(
    ("createResultStage", "受理 Job，造 Stage", Seq("createResultStage")),
    ("getOrCreateParentStages", "受理 Job，造 Stage", Seq("getOrCreateParentStages")),
    ("updateJobIdStageIdMaps", "受理 Job，造 Stage", Seq("updateJobIdStageIdMaps")),
    ("getMissingParentStages", "查父 Stage，定先后顺序", Seq("getMissingParentStages")),
    ("submitMissingTasks", "把 Task 交给任务调度器",
      Seq("submitMissingTasks", "TaskSchedulerImpl.submitTasks")),
    ("processShuffleMapStageCompletion", "父 Stage 收尾，唤醒子 Stage",
      Seq("processShuffleMapStageCompletion")),
    ("submitWaitingChildStages", "父 Stage 收尾，唤醒子 Stage",
      Seq("submitWaitingChildStages")),
    ("updateAccumulators", "收 Task 结果", Seq("updateAccumulators")),
    ("postTaskEnd", "收 Task 结果", Seq("postTaskEnd")),
    ("cleanupStateForJobAndIndependentStages", "Job 结束，清理状态",
      Seq("cleanupStateForJobAndIndependentStages")),
  )

  private val userPhases: Seq[(String, String, Seq[String])] = Seq(
    ("ensureSerializable", "试序列化", Seq("SparkContext.clean", "ensureSerializable")),
    ("ClosureCleaner", "清闭包", Seq("SparkContext.clean", "ClosureCleaner$.clean")),
    ("eagerlyComputePartitions", "提交 Job", Seq("DAGScheduler.submitJob")),
    ("awaitReady", "阻塞等结果", Seq("ThreadUtils$.awaitReady", "DAGScheduler.runJob")),
  )

  /**
   * 把一条栈归到一个阶段。
   *
   * @return (阶段名, 链上的关键帧)；没命中任何阶段返回 None。
   */
  private def phaseOf(frames: Seq[String],
                      rules: Seq[(String, String, Seq[String])]): Option[(String, Seq[String])] = {
    val hit = frames.iterator.collectFirst {
      case frame if rules.exists(r => frame.contains(r._1)) =>
        rules.find(r => frame.contains(r._1)).get
    }
    hit.map { case (_, label, keep) =>
      // 每个保留词取栈里第一个命中的帧
      val chain = keep.flatMap(k => frames.find(_.contains(k)).map(Seq(_))).flatten
      (label, chain)
    }
  }

  /** 序号统一用两位 ASCII 数字：`01`、`02`……宽度一致，不受字体影响。 */
  private def seq(n: Int): String = f"$n%02d"

  /** 一条事件时间线上的记录。 */
  private case class Event(kind: String, detail: String, atMillis: Long, thread: String)

  /** 线程名的简写，表格里好排。 */
  private def shortThread(name: String): String = name match {
    case SchedulerThreadName => "scheduler"
    case UserThreadName => "user"
    case other => other
  }

  /**
   * 挂一个 log4j2 appender，把 DAGScheduler 的 INFO 日志按发生顺序截下来。
   *
   * 为什么不用「抓栈」来还原调度器的决策顺序：抓栈是采样的，
   * 几十微秒的窗口会整个错过，而且落到哪一帧也不确定。
   * 日志是调度器自己写的 —— 顺序就是它做决策的顺序，一个字都不用猜。
   *
   * 顺带把线程名一起记下来：除了「Job finished」那条（那是用户线程打的），
   * 其余每一条决策日志都来自 dag-scheduler-event-loop。
   */
  private class DecisionAppender(sink: mutable.Buffer[(String, String)])
      extends AbstractAppender("d11-decisions", null, PatternLayout.createDefaultLayout(),
        false, Property.EMPTY_ARRAY) {
    override def append(event: LogEvent): Unit = {
      val message = event.getMessage
      val text = if (message != null) message.getFormattedMessage else event.toString
      val line = if (text.length > 110) text.substring(0, 110) + " …" else text
      sink.synchronized { sink.append((line.replace('\n', ' '), Thread.currentThread().getName)) }
    }
  }

  /**
   * 挂一个 listener，把 Job / Stage / Task 事件按**到达顺序**记下来。
   *
   * 记线程名是为了证明一件事：这些回调不在调度器线程上跑
   * （LiveListenerBus 给了每个队列一个自己的线程）。
   */
  private def watch(sc: SparkContext, startedAt: Long,
                     sink: mutable.Buffer[Event]): Unit = {
    def record(kind: String, detail: String): Unit = synchronized {
      sink += Event(kind, detail, System.currentTimeMillis() - startedAt,
        Thread.currentThread().getName)
    }

    sc.addSparkListener(new SparkListener {
      override def onJobStart(e: SparkListenerJobStart): Unit =
        record("JobStart", s"job=${e.jobId}  stageIds=${e.stageIds.mkString(",")}")

      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = {
        val i = e.stageInfo
        record("StageSubmitted",
          s"stage=${i.stageId}  attempt=${i.attemptNumber}  numTasks=${i.numTasks}  " +
            s"parents=${i.parentIds.mkString(",")}")
      }

      override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
        val t = e.taskInfo
        record("TaskEnd",
          s"stage=${e.stageId}  partition=${t.partitionId}  " +
            s"reason=${e.reason.toString.takeWhile(_ != '(')}")
      }

      override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
        val i = e.stageInfo
        record("StageCompleted", s"stage=${i.stageId}  attempt=${i.attemptNumber}")
      }

      override def onJobEnd(e: SparkListenerJobEnd): Unit =
        record("JobEnd", s"job=${e.jobId}  ${e.jobResult}")
    })
  }

  /**
   * 打印事件时间线：连续的同类型 TaskEnd 折叠成一行，
   * 否则十几个 task 会把时间线刷成十几行，看不出结构。
   */
  private def printTimeline(events: Seq[Event]): Unit = {
    println()
    println("[d11] 事件时间线（SparkListener 回调线程，与调度器线程不是同一个）")

    var i = 0
    while (i < events.size) {
      val head = events(i)
      val sameKind = events.drop(i).takeWhile(_.kind == head.kind)
      if (head.kind == "TaskEnd") {
        val stages = sameKind.map(_.detail).map(d => d.substring("stage=".length)
          .takeWhile(_ != ' ')).distinct.mkString(",")
        val reasons = sameKind.map(_.detail)
          .map(d => d.substring(d.indexOf("reason=") + "reason=".length)).distinct.mkString(",")
        println(f"  +${head.atMillis}%4d ms  TaskEnd x${sameKind.size}%-3d stage=$stages  reason=$reasons")
      } else {
        println(f"  +${head.atMillis}%4d ms  ${head.kind}%-16s ${head.detail}")
      }
      i += sameKind.size
    }
  }

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf()
      .setAppName("d11-scheduler-trace")
      .setMaster("local[2]")
      .set("spark.ui.consoleProgress.enable", "false")
    val sc = new SparkContext(conf)
    sc.setLogLevel("WARN")

    val startedAt = System.currentTimeMillis()
    val events = mutable.Buffer.empty[Event]
    val decisions = mutable.Buffer.empty[(String, String)]
    watch(sc, startedAt, events)

    // 决策日志：只抓 DAGScheduler 这一个 logger，别的类不掺和。
    // setLogLevel 已经跑过了，这里再把 DAGScheduler 单独打开到 INFO。
    val ctx = LogManager.getContext(false).asInstanceOf[LoggerContext]
    val dagLogger = ctx.getLogger("org.apache.spark.scheduler.DAGScheduler")
    val appender = new DecisionAppender(decisions)
    appender.start()
    dagLogger.addAppender(appender)
    dagLogger.setLevel(Level.INFO)
    // 不往 root logger 冒泡：这些 INFO 日志已经在下面的清单里完整出现了，
    // 再原样打到控制台只会把输出弄脏。
    dagLogger.setAdditive(false)

    // 两条 Stage 的算子链：map 造出 ShuffleMapStage，reduceByKey 造出 ResultStage。
    // 有 shuffle 才有「父 Stage 还没完成、子 Stage 先等着」这个状态可看。
    val rdd = sc.parallelize(1 to 64, 16)
      .map(x => (x % 4, x))
      .reduceByKey(_ + _, 4)

    // Action 跑在独立线程上，主线程才能在它阻塞的时候去抓栈
    val actionThread = new Thread(() => {
      rdd.count()
    }, UserThreadName)
    actionThread.setDaemon(true)

    /** 每个线程记下已经出现过的阶段，按出现顺序编号。 */
    val userPhasesSeen = mutable.LinkedHashMap.empty[String, Int]
    val schedPhasesSeen = mutable.LinkedHashMap.empty[String, Int]
    var samples = 0

    actionThread.start()

    // 主线程反复抓栈
    while (actionThread.isAlive) {
      val all = Thread.getAllStackTraces()

      // ① 用户线程：它卡在哪儿
      val userStack = all.get(actionThread)
      if (userStack != null) {
        phaseOf(sparkFrames(userStack), userPhases).foreach { case (label, chain) =>
          if (!userPhasesSeen.contains(label)) {
            val n = userPhasesSeen.size + 1
            userPhasesSeen(label) = n
            println(s"[d11] 用户线程 ${seq(n)} $label → ${chain.mkString(" → ")}")
          }
        }
      }

      // ② 调度器线程：它此刻在跑什么
      all.keySet().asScala.find(_.getName == SchedulerThreadName).foreach { th =>
        val schedStack = all.get(th)
        if (schedStack != null) {
          phaseOf(sparkFrames(schedStack), schedulerPhases).foreach { case (label, chain) =>
            if (!schedPhasesSeen.contains(label)) {
              val n = schedPhasesSeen.size + 1
              schedPhasesSeen(label) = n
              println(s"[d11] 调度器线程 ${seq(n)} $label → ${chain.mkString(" → ")}")
            }
          }
        }
      }
      samples += 1
      // 不 sleep：Action 提交那一段只有一两毫秒，睡 1ms 就经常错过
      Thread.`yield`()
    }

    actionThread.join(5000)
    // listener 事件是异步派发的，等它把最后几条送完
    Thread.sleep(300)

    println()
    println(s"[d11] 采样 $samples 次，命中阶段：用户线程 ${userPhasesSeen.size} 个、" +
      s"调度器线程 ${schedPhasesSeen.size} 个")

    println()
    println("[d11] DAGScheduler 的决策日志（按发生顺序；线程列是打这条日志的线程）")
    decisions.zipWithIndex.foreach { case ((text, thread), idx) =>
      println(f"  ${seq(idx + 1)}  ${shortThread(thread)}%-10s $text")
    }

    printTimeline(events.toSeq)

    println()
    println("""[d11] 结论：
      |  1. 一个 Action 之后，Driver 上是两个线程在跑：
      |     - 用户线程：清闭包 → 试序列化 → 提交 → 阻塞在 awaitReady 等结果
      |     - 调度器线程（dag-scheduler-event-loop）：所有调度决策都在它上面发生
      |  2. 所以 DAGScheduler 不需要锁 —— 不是「忘了加锁」，是设计上只有一个线程能改状态
      |  3. Stage 的先后不是排出来的，是依赖决定的：父 Stage 没完成，
      |     子 Stage 就待在 waitingStages 里等着
      |  4. 唤醒用户的路径：handleTaskCompletion → job.listener.taskSucceeded
      |     → JobWaiter.jobPromise.success(()) → 用户线程被唤醒
      |""".stripMargin)

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
  }
}
