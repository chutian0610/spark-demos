package demos.d7

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}

/** 故意不做 Serializable —— 用来制造「Task not serializable」。 */
class NotSerializable(val x: Int)

/**
 * 外层对象：闭包一旦引用了它的字段，就等于捕获了整个对象，
 * 对象内部那些从没被读到的字段也会跟着走。
 */
class Holder(val used: Int, val unused: NotSerializable)

/**
 * d7 —— 闭包捕获的是什么
 *
 * 回答三个容易记错的问题：
 *   1. 闭包捕获的是「作用域」还是「值」？——是值。引用了一个对象的字段，
 *      等于捕获了整个对象；
 *   2. 不可序列化的闭包，什么时候暴露？——在 map() 那一行当场抛，
 *      不是等到 Action 提交 Task 的时候；
 *   3. 怎么绕开？——先把需要的值取成局部变量，闭包只捕获这个值。
 *
 * 另外记一笔：ClosureCleaner 能在 spark-shell 里把 REPL 行对象里没用到的字段置空，
 * 编译成应用后这条路径就不生效了 —— 「shell 里能跑、打成 jar 就炸」的根源就在这。
 * 那个对照在 docs/demos/d7-ClosureCleaner.md 里给了跑法。
 *
 * 运行:
 *   ./scripts/run.sh demos.d7.ClosureCleaner
 */
object ClosureCleaner {

  /** 把异常栈里的「类名.方法名」提出来，不带行号 —— 代码挪行也不会过期。 */
  private def framesOf(t: Throwable): Seq[String] =
    t.getStackTrace.take(5).map(f => s"${f.getClassName}.${f.getMethodName}")

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("d7-closure-cleaner").setMaster("local[2]")
    val sc = new SparkContext(conf)

    // 统计提交了几个 Job：用来证明「异常发生在 Action 之前」。
    var jobCount = 0
    sc.addSparkListener(new SparkListener {
      override def onJobStart(e: SparkListenerJobStart): Unit = jobCount += 1
    })

    // ── A：闭包引用了外层对象的字段 ─────────────────────────────────
    // 捕获的是整个 holder，不是 used 这个字段。
    // holder 里那个从没被读过的 unused 照样被一起带走 → 序列化失败。
    println("=== A: 闭包引用了外层对象的字段 ===")
    val holder = new Holder(1, new NotSerializable(2))
    val jobsBeforeA = jobCount
    try {
      val rdd = sc.parallelize(1 to 10).map(i => i + holder.used)
      println("[d7] A 意外：map 没抛异常")
    } catch {
      case e: Throwable =>
        println(s"[d7] A 异常 = ${e.getClass.getName}: ${e.getMessage}")
        framesOf(e).zipWithIndex.foreach { case (f, i) =>
          println(s"[d7] A 栈[$i] = $f")
        }
    }
    println(s"[d7] A 期间新增的 Job 数 = ${jobCount - jobsBeforeA}   // 0 = Action 还没发生")

    // ── B：闭包直接捕获了不可序列化的值 ─────────────────────────────
    // 关键观察: 异常在 map() 调用当场抛出，Job 数为 0 ——
    // 说明序列化校验发生在变换阶段，不是 Action 提交 Task 的时候。
    println("=== B: 闭包直接捕获了不可序列化的值 ===")
    val bad = new NotSerializable(2)
    val jobsBeforeB = jobCount
    try {
      val rdd = sc.parallelize(1 to 10).map(i => i + bad.x)
      println("[d7] B 意外：map 没抛异常")
    } catch {
      case e: Throwable =>
        println(s"[d7] B 异常类型 = ${e.getClass.getName}")
        println(s"[d7] B 异常消息 = ${e.getMessage}")
        framesOf(e).zipWithIndex.foreach { case (f, i) =>
          println(s"[d7] B 栈[$i] = $f")
        }
    }
    println(s"[d7] B 期间新增的 Job 数 = ${jobCount - jobsBeforeB}   // 0 = Action 还没发生")

    // ── C：先把值取成局部变量，闭包只捕获这个值 ─────────────────────
    // 这是实践里的解法：别让闭包引用对象，直接把值拿出来。
    println("=== C: 先把值取成局部变量再捕获 ===")
    val usedOnly = holder.used
    try {
      val rdd = sc.parallelize(1 to 10).map(i => i + usedOnly)
      println(s"[d7] C 结果 = ${rdd.sum()}")
    } catch {
      case e: Throwable =>
        println(s"[d7] C 意外抛异常 = ${e.getClass.getName}: ${e.getMessage}")
    }

    println("""[d7] 结论：
      |  1. 闭包捕获的是值，不是作用域 —— 引用 holder.used 等于捕获整个 holder，
      |     它内部没用到的 unused 照样拖垮序列化（A）
      |  2. 直接捕获不可序列化的值，一样失败（B）
      |  3. 两者都在 map() 当场抛，Job 数 = 0，Action 压根没发生
      |  4. 解法：先把值取成局部变量，闭包只捕获这个值（C）
      |""".stripMargin)

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
  }
}
