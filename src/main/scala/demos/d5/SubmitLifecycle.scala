package demos.d5

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted, SparkListenerTaskEnd}

/**
 * d5 —— 作业生命周期探针
 *
 * 目的：把「spark-submit 到 Task 执行」这条链路上几个说不清的事实变成可打印的证据：
 *   1. client 模式下，跑 spark-submit 的那个 JVM 是不是 Driver 本身；
 *   2. 集群模式下，Driver 又是由谁、在哪个进程里拉起来的；
 *   3. 用户 main、SparkContext、DAGScheduler、Task 各自在什么时刻发生。
 *
 * 两种跑法（同一个 jar，只换提交方式）：
 *   client:  $SPARK_DIST/bin/spark-submit --master local[2] --class demos.d5.SubmitLifecycle jar
 *   cluster: $SPARK_DIST/bin/spark-submit --master spark://localhost:7077 --deploy-mode cluster \
 *              --class demos.d5.SubmitLifecycle jar
 */
object SubmitLifecycle {

  private val t0 = System.currentTimeMillis()

  private def mark(stage: String): Unit = {
    println(f"[d5] ${System.currentTimeMillis() - t0}%5d ms  $stage")
  }

  /** 打印当前进程的"身份指纹"：谁拉起的我、我是不是 Driver。 */
  private def printIdentity(): Unit = {
    println("[d5] --- 进程身份 ---")
    println(s"[d5] PID              = ${ProcessHandle.current().pid()}")
    println(s"[d5] 进程名            = ${ProcessHandle.current().info().command().orElse("?")}")
    // sun.java.command 是 JVM 启动时记录的「真正被拉起的主类」——
    // 它能直接回答「这个 JVM 是被 spark-submit 拉起的，还是被 Executor 拉起的」
    println(s"[d5] sun.java.command = ${System.getProperty("sun.java.command")}")
    println(s"[d5] SPARK_SUBMIT 属性 = ${System.getProperty("SPARK_SUBMIT")}")
    println(s"[d5] classpath 首元素  = ${System.getProperty("java.class.path").split(":").head}")
    // 类加载器链：用户类由谁加载
    val chain = Iterator
      .iterate(Option(getClass.getClassLoader))(l => l.flatMap(ll => Option(ll.getParent)))
      .takeWhile(_.isDefined)
      .flatten
      .map(_.getClass.getSimpleName)
      .toList
    println(s"[d5] 类加载器链        = ${chain.mkString(" -> ")}")
  }

  def main(args: Array[String]): Unit = {
    mark("① 用户 main 开始（此刻 SparkContext 还不存在）")
    printIdentity()

    // master / deploy-mode 由 spark-submit 通过系统属性传进来
    val conf = new SparkConf().setAppName("d5-submit-lifecycle")
    println("[d5] --- 来自 spark-submit 的参数 ---")
    println(s"[d5] spark.master           = ${conf.get("spark.master", "<未设置>")}")
    println(s"[d5] spark.submit.deployMode = ${conf.get("spark.submit.deployMode", "<未设置>")}")
    println(s"[d5] spark.driver.host      = ${conf.get("spark.driver.host", "<未设置>")}")
    println(s"[d5] spark.jars             = ${conf.get("spark.jars", "<未设置>")}")

    mark("② new SparkContext 之前")
    val sc = new SparkContext(conf)
    mark("③ new SparkContext 之后（DAGScheduler / TaskScheduler 已就绪）")

    println("[d5] --- Driver 运行时 ---")
    println(s"[d5] applicationId      = ${sc.applicationId}")
    println(s"[d5] executorId         = ${sc.getConf.get("spark.executor.id", "<无>")}")
    println(s"[d5] defaultParallelism = ${sc.defaultParallelism}")
    println(s"[d5] Spark UI          = ${sc.uiWebUrl}")

    // 挂监听器：把 Stage / Task 的真实发生时刻打出来
    sc.addSparkListener(new SparkListener {
      override def onStageCompleted(e: SparkListenerStageCompleted): Unit =
        mark(s"④ Stage ${e.stageInfo.stageId} 完成 " +
          s"(${e.stageInfo.numTasks} tasks, ${e.stageInfo.name.take(40)})")
      override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
        println(f"[d5] ${System.currentTimeMillis() - t0}%5d ms    Task " +
          s"${e.stageId}.${e.taskInfo.index} 结束，耗时 ${e.taskInfo.duration} ms")
    })

    val data = sc.parallelize(1 to 100, 4)
    mark("⑤ parallelize 完成（只是建血缘，不触发执行）")
    val sum = data.map(_ * 2).filter(_ > 10).sum()
    mark(s"⑥ Action 完成，sum = $sum")

    sc.stop()
    mark("⑦ sc.stop() 完成，Driver 退出")
  }
}
