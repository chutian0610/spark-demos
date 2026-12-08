# d0 · ClassSource

诊断：关键 class 实际从哪加载。断点命中不了、或改源码没效果时，先跑它看 class 到底从哪来。

源码：[`demos/d0/ClassSource.scala`](../../src/main/scala/demos/d0/ClassSource.scala)

```bash
./scripts/run.sh demos.d0.ClassSource
```

### 输出

```
[where] RDD           -> file:/.../spark-core_2.12-3.5.10.jar
[where] SparkContext  -> file:/.../spark-core_2.12-3.5.10.jar
[where] TaskContext   -> file:/.../spark-core_2.12-3.5.10.jar
[where] --- java.class.path (前 5 项) ---
[where]   /.../bg-jobs/sbt_xxx/job-1/target/xxx/spark-demos_2.12-0.1.0.jar
[where]   /.../bg-jobs/sbt_xxx/target/xxx/scala-library.jar
[where]   /.../bg-jobs/sbt_xxx/target/xxx/spark-core_2.12-3.5.10.jar
```

### 用途

**断点命中不了、或改源码没效果时，先跑这个看 class 到底从哪来。**

用 `run-local.sh` 跑时会变成：

```
[where] RDD -> file:/tmp/xxx/spark-core-LOCAL.jar     ← 本地源码生效
```

原理见 [断点调试指南第 7 节](../02-断点调试指南.md#7-让改过的-spark-源码生效)。
