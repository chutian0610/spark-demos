package demos

/**
 * demo 共用的小工具。
 */
object DemoKit {

  /**
   * 传 `--keep-alive` 时停在这里，让 Spark UI 常驻，方便打开浏览器看。
   *
   * 用法:
   *   ./scripts/run.sh demos.d1.HelloSpark --keep-alive
   *   ./scripts/run.sh demos.d2.StageSplitDemo --keep-alive
   *
   * 必须在 `sc.stop()` 之前调用 —— stop 一执行 UI 就关掉了。
   *
   * 注意: 不传这个参数时 JVM 一定会退出。Spark 的 Jetty 线程池是 daemon 线程，
   * 光「不调 sc.stop()」留不住进程 —— main 返回后 JVM 直接结束，shutdown hook
   * 随即把 UI 关掉。所以必须显式阻塞主线程。
   */
  def keepAliveIfRequested(args: Array[String]): Unit = {
    if (args.contains("--keep-alive")) {
      println(">>> Spark UI: http://localhost:4040   (Ctrl-C 退出)")
      Thread.sleep(Long.MaxValue)
    }
  }
}
