// d7 的 REPL 对照脚本 —— 验证「为什么在 spark-shell 里能跑，打成 jar 就炸」。
//
// 跑法（需要 Spark 发行版，在 spark-demos 之外的目录也能跑）：
//   spark-shell --master 'local[1]' -i scripts/d7-repl-probe.scala
//
// 四个场景与 docs/demos/d7-ClosureCleaner.md 里的说明一一对应。

class NS(val x: Int)

// A：shell 里定义了一个不可序列化的对象，闭包压根没用它
//    → REPL 行对象被 ClosureCleaner 克隆清理，未用字段留 null → 成功
val unusedObj = new NS(2)
val usedVal = 1
try {
  val rddA = sc.parallelize(1 to 10).map(i => i + usedVal)
  println(s"[REPL] A 结果 = ${rddA.sum()}")
} catch {
  case e: Throwable => println(s"[REPL] A 失败 = ${e.getClass.getName}: ${e.getMessage}")
}

// B：闭包直接用到了不可序列化的值 → 当场抛
val bad = new NS(2)
try {
  val rddB = sc.parallelize(1 to 10).map(i => i + bad.x)
  println("[REPL] B 意外：没抛异常")
} catch {
  case e: Throwable => println(s"[REPL] B 失败 = ${e.getClass.getName}: ${e.getMessage}")
}

// C：闭包引用了用户对象的一个字段 → 整个对象被带走 → 失败
class Holder(val used: Int, val unused: NS)
val h = new Holder(1, new NS(2))
try {
  val rddC = sc.parallelize(1 to 10).map(i => i + h.used)
  println("[REPL] C 意外：没抛异常")
} catch {
  case e: Throwable => println(s"[REPL] C 失败 = ${e.getClass.getName}: ${e.getMessage}")
}

// D：先把字段取成局部变量 → 闭包只捕获这个值 → 成功
val usedOnly = h.used
try {
  val rddD = sc.parallelize(1 to 10).map(i => i + usedOnly)
  println(s"[REPL] D 结果 = ${rddD.sum()}")
} catch {
  case e: Throwable => println(s"[REPL] D 失败 = ${e.getClass.getName}: ${e.getMessage}")
}

System.exit(0)
