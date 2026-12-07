package demos

import java.net.InetSocketAddress
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors

import scala.util.Try

import com.sun.net.httpserver.{HttpExchange, HttpServer}

/**
 * demo 的生命周期控制。
 *
 * 默认 demo 算完就退，Spark UI 也随之关闭。要留住 UI 就传 `--keep-alive`：
 * 此时会起一个本地 HTTP 服务，提供两个端点：
 *
 *   GET /health     -> 200，探活用
 *   GET /shutdown   -> 200，调用后解除主线程阻塞，demo 正常收尾退出
 *
 *   ./scripts/run.sh demos.d1.HelloSpark --keep-alive
 *   ./scripts/run.sh demos.d1.HelloSpark --keep-alive=4042
 *
 * 为什么必须显式阻塞主线程:
 * Spark 的 Jetty 线程池是 daemon 线程，光「不调 sc.stop()」留不住进程 ——
 * main 返回后 JVM 直接结束，shutdown hook 随即把 UI 关掉。
 */
object DemoKit {

  /** 健康检查/关闭服务默认端口。4040 被 Spark UI 占了，所以另开一个。 */
  private val DefaultPort = 4041

  /**
   * 若 args 里带 `--keep-alive`（可选 `=端口`），则起服务并阻塞主线程，
   * 直到收到 /shutdown 请求。不带该参数则立即返回，什么都不做。
   */
  def keepAliveIfRequested(args: Array[String]): Unit = {
    val (enabled, port) = parse(args)
    if (!enabled) {
      return
    }

    val latch = new CountDownLatch(1)
    val server = HttpServer.create(new InetSocketAddress("localhost", port), 0)

    server.createContext("/health", ex => respond(ex, 200, "ok"))
    server.createContext("/shutdown", ex => {
      respond(ex, 200, "shutting down")
      latch.countDown()
    })
    // 必须是 daemon 线程 —— 否则它会一直撑着 JVM 不退出，
    // /shutdown 之后 demo 收不了尾。（HttpServer 自己的 dispatcher 线程
    // 在 server.stop() 时会被停掉，不用管。）
    val executor = Executors.newSingleThreadExecutor { r: Runnable =>
      val t = new Thread(r, "demo-kit-http")
      t.setDaemon(true)
      t
    }
    server.setExecutor(executor)
    server.start()

    println()
    println(">>> Spark UI   : http://localhost:4040")
    println(s">>> 健康检查   : http://localhost:$port/health")
    println(s">>> 停止       : curl http://localhost:$port/shutdown")
    println()

    latch.await()
    server.stop(0)
    executor.shutdownNow()
  }

  /** 解析 `--keep-alive` / `--keep-alive=端口`。 */
  private def parse(args: Array[String]): (Boolean, Int) = {
    args.find(_.startsWith("--keep-alive")) match {
      case None => (false, DefaultPort)
      case Some(flag) =>
        val port = flag.stripPrefix("--keep-alive").stripPrefix("=") match {
          case "" => DefaultPort
          case p => Try(p.toInt).getOrElse(DefaultPort)   // Scala 2.12 没有 toIntOption
        }
        (true, port)
    }
  }

  private def respond(exchange: HttpExchange, code: Int, body: String): Unit = {
    val bytes = body.getBytes("UTF-8")
    exchange.getResponseHeaders.add("Content-Type", "text/plain; charset=utf-8")
    exchange.sendResponseHeaders(code, bytes.length)
    val os = exchange.getResponseBody
    try {
      os.write(bytes)
    } finally {
      os.close()
    }
  }
}
