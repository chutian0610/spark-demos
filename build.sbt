name := "spark-demos"
organization := "study"
version := "0.1.0"

// 版本必须与你要阅读的 Spark 源码严格一致，否则断点行号对不上
scalaVersion := "2.12.18"
libraryDependencies += "org.apache.spark" %% "spark-core" % "3.5.10"

// Spark 的 pom 里 jetty 是 <scope>provided</scope>，Maven 不传递 ——
// 但 local 模式要启动 Spark UI，必须显式加，否则 UI 起不来（且报错被静默吞掉）。
// 版本取自 spark-parent 的 jetty.version
val jettyVersion = "9.4.58.v20250814"
libraryDependencies ++= Seq(
  "org.eclipse.jetty" % "jetty-util"      % jettyVersion,
  "org.eclipse.jetty" % "jetty-server"    % jettyVersion,
  "org.eclipse.jetty" % "jetty-servlet"   % jettyVersion,
  "org.eclipse.jetty" % "jetty-http"      % jettyVersion,
  "org.eclipse.jetty" % "jetty-security"  % jettyVersion,
  "org.eclipse.jetty" % "jetty-util-ajax" % jettyVersion,
  "org.eclipse.jetty" % "jetty-webapp"    % jettyVersion
)

// fork 出独立 JVM：jdwp 参数、堆设置都不会影响 sbt 自身
fork := true

// JVM 参数放在 scripts/jvm-options.txt —— 与 scripts/run-local.sh 共用同一份，
// 改一处两边同时生效。
//
// 为什么要这些: JDK 9+ 的模块封装（JPMS）默认不把 sun.nio.ch 等 JDK 内部 API
// 导出给 unnamed module，而 Spark 3.5 的 StorageUtils 会直接访问
// sun.nio.ch.DirectBuffer —— 不加就会抛 IllegalAccessError。
// 取值来自 Apache Spark 的 project/SparkBuild.scala (JavaModuleOptions)。
//
// 注意: IDEA 的 Run Configuration **不读** build.sbt 的 javaOptions，
// 在 IDE 里跑 demo 需要手动把同样的参数填进 VM options（见 docs/02）。
javaOptions ++= IO.readLines(baseDirectory.value / "scripts" / "jvm-options.txt")
  .map(_.trim)
  .filter(line => line.nonEmpty && !line.startsWith("#"))

// 挂上 jdwp 调试端口：仅在 scripts/debug.sh 传入 -Ddemos.jdwp=true 时启用。
// 不能默认开启 —— 5005 端口会被长期占用，第二个进程就起不来。
// 参数格式与 Spark 官方一致（spark/project/SparkBuild.scala:1653）
javaOptions ++= {
  if (sys.props.getOrElse("demos.jdwp", "false").toBoolean) {
    val port = sys.props.getOrElse("demos.jdwp.port", "5005")
    Seq(s"-agentlib:jdwp=transport=dt_socket,suspend=n,server=y,address=localhost:$port")
  } else {
    Seq.empty
  }
}

// 日志级别：让 demo 输出干净，只留 WARN 以上。
// 注意属性名：log4j2 用 log4j2.configurationFile（log4j.configuration 是 1.x 的，不生效）
javaOptions += "-Dlog4j2.configurationFile=log4j2.properties"

// d7 的 REPL 探针（src/main/scala/demos/d7/ReplProbe.scala）用的是 REPL 顶层语句语法，
// 不是合法的 Scala 2 编译单元 —— 只能由 `spark-shell -i` 解释执行。
// 它跟 d7 的 demo 放在一起是为了让这一组代码聚在一处，但必须排除在编译之外，
// 否则 `sbt compile` 会直接报错。
Compile / unmanagedSources / excludeFilter :=
  (Compile / unmanagedSources / excludeFilter).value || {
    new SimpleFileFilter(_.getName == "ReplProbe.scala")
  }
