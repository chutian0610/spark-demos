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

javaOptions ++= Seq(
  // ── JDK 17 模块封装 ──
  // Spark 3.5 会访问 sun.nio.ch 等 JDK 内部 API，JDK 9+ 必须显式开放。
  // 取值来自 Apache Spark 的 project/SparkBuild.scala (JavaModuleOptions)
  "--add-opens=java.base/java.lang=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.invoke=ALL-UNNAMED",
  "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
  "--add-opens=java.base/java.io=ALL-UNNAMED",
  "--add-opens=java.base/java.net=ALL-UNNAMED",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/java.util=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent=ALL-UNNAMED",
  "--add-opens=java.base/java.util.concurrent.atomic=ALL-UNNAMED",
  "--add-opens=java.base/jdk.internal.ref=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.cs=ALL-UNNAMED",
  "--add-opens=java.base/sun.security.action=ALL-UNNAMED",
  "--add-opens=java.base/sun.util.calendar=ALL-UNNAMED",
  "-Djdk.reflect.useDirectMethodHandle=false"
)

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
