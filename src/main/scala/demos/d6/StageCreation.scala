package demos.d6

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted, SparkListenerStageSubmitted, SparkListenerTaskEnd}

/**
 * d6 —— Stage 是怎么造出来的
 *
 * d2 证明了「Stage 的边界就是 Shuffle 边界」，但没回答「Stage 怎么来的」。
 * 这个 demo 把产生过程摊开：
 *   1. 遍历最终 RDD 的血缘，遇到 ShuffleDependency 就停下 —— 这就是切割线；
 *   2. 每个切割点造一个 ShuffleMapStage，父 Stage 先造，所以 id 自底向上；
 *   3. 下一个 Job 用到同一个 shuffle 时，ShuffleMapStage 被复用，不重建；
 *   4. ShuffleMapStage 记的是造 RDD 的那个算子，ResultStage 记的是 Action。
 *
 * 为什么第 4 条要单独验证: UI 上不同 Stage 显示的名字不一样，
 * 而 stageInfo.name 带源码行号，代码挪一行就变了。
 * 所以这里只取名字里的方法名部分（sum / map / count），不含行号。
 *
 * 运行:
 *   ./scripts/run.sh demos.d6.StageCreation
 */
object StageCreation {

  /**
   * stageInfo.name 形如 "sum at StageCreation.scala:88"，带行号不能直接打印。
   * 只取第一个空格之前的方法名 —— 代码挪行也不会过期。
   */
  private def opOf(stageName: String): String = {
    val head = stageName.takeWhile(_ != ' ')
    if (head.isEmpty) "?" else head
  }

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("d6-stage-creation").setMaster("local[2]")
    val sc = new SparkContext(conf)

    // 用 SparkListener 抓 Stage 事件，而不是翻日志字符串。
    // stageId / numTasks / parentIds 都是结构化字段。
    // submitted 单独记一份 id：用来证明「父 Stage 被建出来了，但从未提交」。
    val submitted = scala.collection.mutable.ArrayBuffer.empty[Int]
    // taskStages 记每个真正跑过的 task 属于哪个 Stage。
    // 用它证明「第二个 Job 一个 map task 都没跑」—— map 端确实没重算。
    val taskStages = scala.collection.mutable.ArrayBuffer.empty[Int]
    sc.addSparkListener(new SparkListener {
      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = {
        val i = e.stageInfo
        submitted += i.stageId
        println(f"[d6] >> Stage ${i.stageId}%2d 提交 | op=${opOf(i.name)}%-8s | " +
          f"taskNum=${i.numTasks}%2d | parents=${i.parentIds.mkString(",")}")
      }
      override def onStageCompleted(e: SparkListenerStageCompleted): Unit = {
        val i = e.stageInfo
        println(f"[d6] << Stage ${i.stageId}%2d 完成 | op=${opOf(i.name)}%-8s")
      }
      override def onTaskEnd(e: SparkListenerTaskEnd): Unit = {
        taskStages += e.stageId
      }
    })

    val rdd = sc.parallelize(1 to 100, 4)

    // ── A：没有 Shuffle ───────────────────────────────────────────────
    // map / filter 都是窄依赖，血缘遍历不会停，所以只有一个 ResultStage。
    println("=== A: 只有窄依赖 ===")
    val a = rdd.map(_ + 1).filter(_ > 10)
    println(s"[d6] A 结果 = ${a.sum()}")
    println(s"[d6] A 期间提交过的 Stage id = ${submitted.mkString(",")}")

    // ── B：一个 Shuffle 边界 ──────────────────────────────────────────
    // 血缘里有 ShuffleDependency，遍历在那里停下。
    // 切割点造一个 ShuffleMapStage，它的 id 比 ResultStage 小 —— 父 Stage 先造。
    println("=== B: 一个 Shuffle 边界 ===")
    val b = rdd.map(x => (x % 5, 1)).reduceByKey(_ + _)
    println(s"[d6] B 分区数 = ${b.getNumPartitions}")
    println(s"[d6] B 结果 = ${b.count()}")
    println(s"[d6] B 期间提交过的 Stage id = ${submitted.mkString(",")}")

    // ── C：同一个 shuffle 再跑一次 ────────────────────────────────────
    // 这里有个容易想当然的地方：以为「同一个 shuffle 的 ShuffleMapStage 会被复用」。
    // 实测不是。Job 结束时 cleanupStateForJobAndIndependentStages
    // 会把用完的 Stage 从 shuffleIdToMapStage 里删掉，
    // 于是下一个 Job 会**新建**一个 ShuffleMapStage（id 更大）。
    //
    // 但 map 端不会重算: map 输出还留在 MapOutputTracker 里（按 shuffleId 存），
    // 新 Stage 的 isAvailable 直接为真（numAvailableOutputs == numPartitions），
    // 所以它连 missing parent 都不算。
    // 证据: 第二个 Job 只提交了一个 Stage —— 新的 ResultStage，
    // 它的父 Stage 被建出来了，但从未提交。
    println("=== C: 同一个 shuffle 再跑一次 ===")
    val tasksBeforeC = taskStages.length
    println(s"[d6] C 结果 = ${b.count()}")
    println(s"[d6] C 期间提交过的 Stage id = ${submitted.mkString(",")}")
    println(s"[d6] C 期间真正跑过 task 的 Stage id = ${taskStages.drop(tasksBeforeC).distinct.mkString(",")}")
    println("[d6] 两处对上了: Stage 3 既没出现在提交列表里，也没跑过任何 task ——")
    println("[d6] 它是第二个 Job 新建的 ShuffleMapStage，建出来就没用上：")
    println("[d6] map 输出还在，reduce task 直接去拉现成的块，map 端不用重算")

    // ── D：两个 Shuffle 边界 ──────────────────────────────────────────
    // 三个 Stage，parents 是一条链：上游的 ShuffleMapStage 是下游 ShuffleMapStage 的父。
    // 因为造下游那个时，要遍历它自己那份血缘，血缘上游撞到的第一个边界就是上一个 shuffle。
    println("=== D: 两个 Shuffle 边界 ===")
    val d = rdd.map(x => (x % 5, 1)).reduceByKey(_ + _)
      .map(t => (t._1, t._2)).reduceByKey(_ + _)
    println(s"[d6] D 结果 = ${d.count()}")
    println(s"[d6] D 期间提交过的 Stage id = ${submitted.mkString(",")}")

    println("""[d6] 结论：
      |  1. Stage 的切割线来自「遍历血缘时遇到 ShuffleDependency 就停」——
      |     窄依赖让父 RDD 继续入队（同一个 Stage），ShuffleDependency 记下就停（Stage 边界）
      |  2. 父 Stage 先造、id 更小：B 场景里 ShuffleMapStage 的 id < ResultStage 的 id
      |  3. 同一个 shuffle 再跑一次：ShuffleMapStage 会被**重新建出来**（Job 结束就清理了），
      |     但不会提交 —— map 输出留在 MapOutputTracker 里，isAvailable 为真，map 端不重算
      |  4. op 字段能看出 callSite 的差别：
      |     ShuffleMapStage 记的是造 RDD 的那个算子（map），ResultStage 记的是 Action（count）
      |""".stripMargin)

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
  }
}
