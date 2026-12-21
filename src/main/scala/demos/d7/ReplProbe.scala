// d7 的 REPL 对照探针 —— 验证「为什么在 spark-shell 里能跑，打成 jar 就炸」。
//
// 注意：这是 **REPL 脚本**，不是编译单元。
// 它用的是 REPL 顶层语句语法，合法 Scala 2 编译单元装不下，
// 所以 build.sbt 把它排除在编译之外（见 build.sbt 里的 excludeFilter 注释）。
// 文件放在 src/main/scala/demos/d7/ 下，是为了让 d7 的代码聚在一起，
// 但它不会进 classpath，也不接受 `sbt compile` 的检查。
//
// 跑法（需要 Spark 发行版，在 spark-demos 之外的目录也能跑）：
//   spark-shell --master 'local[1]' -i src/main/scala/demos/d7/ReplProbe.scala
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
