package demos.d8

import org.apache.spark.{Dependency, ShuffleDependency, SparkConf, SparkContext}
import org.apache.spark.rdd.RDD
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted}

/**
 * d8 —— Stage 是怎么切的：判定规则与反例
 *
 * d6 回答「Stage 怎么造出来的」，d8 回答「凭什么这么切」，
 * 并且专门证伪一个很容易想当然的说法：**分区数变了就发生 shuffle**。
 *
 * 每个场景同时打印三件事，好让规则自己显出来：
 *   1. 这条链最终 RDD 的分区数；
 *   2. 血缘里 ShuffleDependency 的个数（递归数出来的）；
 *   3. 实测提交了几个 Stage、每个 Stage 几个 Task、父是谁。
 *
 * 三个数并排看，「Stage 数 = ShuffleDependency 个数 + 1」就摆在那里。
 *
 * 运行:
 *   ./scripts/run.sh demos.d8.StageCutRules
 */
object StageCutRules {

  /** 一个被提交的 Stage 的结构化信息。 */
  private case class StageInfo(id: Int, tasks: Int, op: String, parents: Seq[Int])

  /**
   * stageInfo.name 形如 "sum at StageCutRules.scala:88"，带行号不能直接打印。
   * 只取第一个空格之前的方法名 —— 代码挪行也不会过期。
   */
  private def opOf(stageName: String): String = {
    val head = stageName.takeWhile(_ != ' ')
    if (head.isEmpty) "?" else head
  }

  /**
   * 递归数出血缘里的 ShuffleDependency。
   *
   * 这是判定的依据：DAGScheduler 遍历血缘时，每遇到一个 ShuffleDependency
   * 就切一刀。所以这个数 + 1 就是 Stage 数。
   *
   * 注意遇到 ShuffleDependency 之后**还要继续往它的 prev 里走**：
   * 一个 shuffle 边界之前可能还藏着别的 shuffle 边界。
   * 少走这一步，E 场景会被数成 1（实际是 2）。
   */
  private def countShuffleDeps(rdd: RDD[_]): Int = {
    rdd.dependencies.map {
      case sd: ShuffleDependency[_, _, _] => 1 + countShuffleDeps(sd.rdd)
      case d: Dependency[_] => countShuffleDeps(d.rdd)
    }.sum
  }

  def main(args: Array[String]): Unit = {
    val conf = new SparkConf().setAppName("d8-stage-cut-rules").setMaster("local[2]")
    val sc = new SparkContext(conf)

    val submitted = scala.collection.mutable.ArrayBuffer.empty[StageInfo]
    sc.addSparkListener(new SparkListener {
      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = {
        val i = e.stageInfo
        submitted += StageInfo(i.stageId, i.numTasks, opOf(i.name), i.parentIds)
      }
    })

    // 跑一个场景：先看血缘，再触发 Action，最后对账。
    def scenario(label: String)(build: => RDD[_]): Unit = {
      submitted.clear()
      val rdd = build
      val deps = countShuffleDeps(rdd)
      val parts = rdd.getNumPartitions
      // 触发 Action：只有跑到这里，Stage 才会被提交
      rdd.count()
      val stages = submitted.mkString(" + ")
      println(f"[d8] $label%-26s 输出分区数=$parts%2d | 血缘 ShuffleDependency=$deps | " +
        f"实测 Stage 数=${submitted.size} | $stages")
    }

    val base = sc.parallelize(1 to 8, 4)

    println("=== A: 分区数减半，但没有 shuffle ===")
    // coalesce 默认 shuffle=false，走 CoalescedRDD.getDependencies，
    // 返回的是 NarrowDependency —— 一个新分区认领多个父分区，不重分布数据。
    scenario("A coalesce(2)") { base.coalesce(2) }

    println("=== B: 分区数同样减半，但有 shuffle ===")
    // repartition(n) 就是 coalesce(n, shuffle=true)，里面包了 ShuffledRDD。
    // 跟 A 的输出分区数一模一样，Stage 数却不同。
    scenario("B repartition(2)") { base.repartition(2) }

    println("=== C: 分区数没变，但有 shuffle ===")
    // groupByKey(4) 的输出分区数也是 4，跟上游一样。
    // 分区数没动过，shuffle 照样发生了 —— 因为它换了数据的分布方式。
    scenario("C groupByKey(4)") { base.map(x => (x % 4, x)).groupByKey(4) }

    println("=== D: 分区数没变，也没有 shuffle ===")
    scenario("D map+filter") { base.map(_ * 2).filter(_ > 3) }

    println("=== E: 两个 shuffle 边界 ===")
    scenario("E reduceByKey x2") {
      base.map(x => (x % 4, x)).reduceByKey(_ + _).map(t => (t._1, t._2)).reduceByKey(_ + _)
    }

    println("=== F: groupBy 后面接 mapValues ===")
    // 常见误解：DataFrame 里 groupBy 接 mapGroups 有时能靠 map 端预聚合躲开 shuffle，
    // 于是以为 RDD 层的 groupBy 也能躲。躲不掉 —— RDD 层的 groupBy 直接造 ShuffledRDD。
    // 注意写法：RDD 自带 groupBy(f) 成员方法，会盖住 PairRDDFunctions 的 groupBy，
    // 所以分区数由 defaultPartitioner 决定，不能写 groupBy(4)。
    scenario("F groupBy.mapValues") {
      base.map(x => (x % 4, x)).groupBy(x => x._1).mapValues(v => v.size)
    }

    println("=== G: reduceByKey 后面接 mapValues ===")
    // 对照组：reduceByKey 已经 shuffle 过了，mapValues 不再引入新的边界。
    scenario("G reduceByKey.mapValues") {
      base.map(x => (x % 4, x)).reduceByKey(_ + _).mapValues(v => v + 1)
    }

    println("""[d8] 结论：
      |  1. Stage 数 = 血缘里 ShuffleDependency 的个数 + 1
      |     —— 唯一的判据。上面七行的「实测 Stage 数」列都等于「ShuffleDependency + 1」
      |  2. 分区数变没变不是判据，两个方向都会反例：
      |     A 分区数 4->2 没 shuffle，B 同样 4->2 有 shuffle；
      |     C 分区数 4->4 有 shuffle，D 同样 4->4 没 shuffle
      |  3. shuffle 的本质是「重分布数据」：下游分区不再只依赖一个上游分区。
      |     所以判据是「算子要不要按键分组」，不是「分区数变了没有」
      |  4. 每个 Stage 的 Task 数 = 该 Stage 最后一个 RDD 的分区数
      |  5. RDD 层的 groupBy 一定 shuffle（F）：GroupedRDD 内部就是 ShuffledRDD；
      |     mapValues 这类只改 value 的算子不引入新边界（G）
      |""".stripMargin)

    demos.DemoKit.keepAliveIfRequested(args)
    sc.stop()
  }
}
