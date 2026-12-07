package demos.d0

import java.io.File

import org.apache.spark.rdd.RDD

/**
 * d0 —— 诊断工具：打印关键类实际是从哪里加载的
 *
 * 用途：确认当前跑的是 Maven 上的 spark-core jar，还是本地编译的 class。
 * 断点命中不了、或改源码没效果时，先跑这个看看 class 来源对不对。
 *
 *   sbt "runMain demos.d0.ClassSource"
 *   sbt -Ddemos.localSpark=/path/to/spark "runMain demos.d0.ClassSource"
 */
object ClassSource {

  def main(args: Array[String]): Unit = {
    val where = (c: Class[_]) => {
      val src = c.getProtectionDomain.getCodeSource
      if (src == null) "unknown" else src.getLocation.toString
    }
    println(s"[where] RDD           -> ${where(classOf[RDD[_]])}")
    println(s"[where] SparkContext  -> ${where(classOf[org.apache.spark.SparkContext])}")
    println(s"[where] TaskContext   -> ${where(classOf[org.apache.spark.TaskContext])}")
    println("[where] --- java.class.path (前 5 项) ---")
    System.getProperty("java.class.path").split(File.pathSeparator).take(5).foreach { e =>
      println(s"[where]   $e")
    }
  }
}
