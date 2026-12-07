# IDEA 运行配置模板

把 `*.run.xml` 复制到 `.idea/runConfigurations/` 就能在 IDEA 里直接点运行：

```bash
mkdir -p .idea/runConfigurations
cp ide/*.run.xml .idea/runConfigurations/
```

然后 `Run > Edit Configurations` 里就能看到 `HelloSpark` / `StageSplitDemo` /
`DebugTarget` / `ClassSource` 四个配置。

## 为什么要这些 VM options

JDK 9+ 的模块封装（JPMS）默认不把 `sun.nio.ch` 等 JDK 内部 API 导出给
unnamed module，而 Spark 3.5 的 `StorageUtils` 会直接访问
`sun.nio.ch.DirectBuffer` —— 不加 `--add-opens` 就会抛：

```
java.lang.IllegalAccessError: class org.apache.spark.storage.StorageUtils$
  cannot access class sun.nio.ch.DirectBuffer (in module java.base)
  because module java.base does not export sun.nio.ch to unnamed module
```

**IDEA 的 Run Configuration 不读 `build.sbt` 里的 `javaOptions`**，
所以在 IDE 里跑 demo 必须自己带这些参数。参数清单的唯一来源是
`scripts/jvm-options.txt`，`build.sbt` 也是读它 —— 改一处两边同时生效。

## 注意

`build.sbt` 的 `javaOptions` 只对 `sbt run` / `sbt runMain` 生效。
在 IDEA 里跑，用的是本目录里的 `.run.xml`（或手动把
`scripts/jvm-options.txt` 的内容粘进 VM options）。
