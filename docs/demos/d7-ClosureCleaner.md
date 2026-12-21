# d7 · ClosureCleaner

闭包捕获什么，以及不可序列化的闭包在哪一级暴露。

源码：[`demos/d7/ClosureCleaner.scala`](../../src/main/scala/demos/d7/ClosureCleaner.scala)

配套探针：[`demos/d7/ReplProbe.scala`](../../src/main/scala/demos/d7/ReplProbe.scala)
—— REPL 版的对照实验，用 `spark-shell -i` 跑，见文末「对照」一节。

## 怎么跑

```bash
./scripts/run.sh demos.d7.ClosureCleaner
```

## 输出

```text
=== A: 闭包引用了外层对象的字段 ===
[d7] A 异常 = org.apache.spark.SparkException: Task not serializable
[d7] A 栈[0] = org.apache.spark.util.ClosureCleaner$.ensureSerializable
[d7] A 栈[1] = org.apache.spark.util.ClosureCleaner$.clean
[d7] A 栈[2] = org.apache.spark.util.ClosureCleaner$.clean
[d7] A 栈[3] = org.apache.spark.SparkContext.clean
[d7] A 栈[4] = org.apache.spark.rdd.RDD.$anonfun$map$1
[d7] A 期间新增的 Job 数 = 0   // 0 = Action 还没发生
=== B: 闭包直接捕获了不可序列化的值 ===
[d7] B 异常类型 = org.apache.spark.SparkException
[d7] B 异常消息 = Task not serializable
[d7] B 栈[0] = org.apache.spark.util.ClosureCleaner$.ensureSerializable
[d7] B 栈[1] = org.apache.spark.util.ClosureCleaner$.clean
[d7] B 栈[2] = org.apache.spark.util.ClosureCleaner$.clean
[d7] B 栈[3] = org.apache.spark.SparkContext.clean
[d7] B 栈[4] = org.apache.spark.rdd.RDD.$anonfun$map$1
[d7] B 期间新增的 Job 数 = 0   // 0 = Action 还没发生
=== C: 先把值取成局部变量再捕获 ===
[d7] C 结果 = 65.0
```

## 解读

### ① 闭包捕获的是值，不是作用域

A 场景里闭包只读了 `holder.used`，可捕获的是**整个 `holder` 对象**——
它内部那个从没被读过的 `unused` 字段照样被一起带走，序列化照样失败。

「只用了其中一个字段，所以只带走那个字段」是不成立的：闭包捕获的是引用，
不是字段。编译器把 `holder` 塞进闭包，序列化时整个对象都会被写出去。

### ② 不可序列化的闭包在 `map()` 那一行当场暴露

A、B 两个场景的栈顶都是 `ensureSerializable`，最后落在 `RDD.$anonfun$map$1`——
也就是 `RDD.map` 里那句 `sc.clean(f)`。`clean` 默认 `checkSerializable = true`，
当场试序列化一次，失败就抛 `Task not serializable`。

**「A/B 期间新增的 Job 数 = 0」是这条结论的关键证据**：
异常发生时 Action 还没被调用，一个 Job 都没提交。
容易记错的地方是：真正把 RDD 和函数序列化并发到 Executor 的动作
（`DAGScheduler.scala:1596` 附近的 `closureSerializer.serialize`）在更后面，
而这道坎在变换阶段就绊倒了。

### ③ 解法：先把值取出来

C 场景只改了一行：`val usedOnly = holder.used`，闭包捕获的是这个 `Int`，
不再牵扯整个对象，序列化就过了。

实践里这就是那句老生常谈的「别在闭包里引用对象，把值先取出来」。
要传大数据就用 `broadcast`，别让每个 Task 拖一份过去。

## 对照：为什么在 spark-shell 里能跑

`ClosureCleaner` 真正会做字段级清理的，是 **REPL 行对象**——
也就是 spark-shell 里那些 `$line` 对象。它会把行对象克隆一份，只保留闭包用到的字段，
没用到的字段（比如一个不可序列化的 `unusedObj`）留 null，于是照样能序列化。

编译成应用后这条路走不通：Scala 2.12 的 lambda 是 indy 生成的，
捕获的值以 `arg$N` 直接传给闭包，编译器从一开始就不捕获没被引用的东西，
`ClosureCleaner` 在这条路径上只做最后的序列化校验。

这就是「在 spark-shell 里跑得好好的，提交成应用就 Task not serializable」的根源。
可以用同一个对照在 shell 里验证：

```bash
spark-shell --master 'local[1]' -i src/main/scala/demos/d7/ReplProbe.scala
```

探针见 [`ReplProbe.scala`](../../src/main/scala/demos/d7/ReplProbe.scala)，
它放在 d7 的源码目录里（这一组代码聚在一起），但**不是编译单元**：
用的是 REPL 顶层语句语法，合法 Scala 2 编译单元装不下，
所以 `build.sbt` 把它排除在 `sbt compile` 之外，只能由 `spark-shell -i` 解释执行。

实测输出：

```text
[REPL] A 结果 = 65.0
[REPL] B 失败 = org.apache.spark.SparkException: Task not serializable
[REPL] C 失败 = org.apache.spark.SparkException: Task not serializable
[REPL] D 结果 = 65.0
```

A 是「shell 里定义了但闭包没用」的不可序列化对象——被清理掉了，所以成功。
C 是「闭包引用了对象的字段」——整个对象被带走，所以失败。
D 是「先把值取成局部变量」——成功，和编译后的 A/C 完全对得上。

## 异常栈怎么读

只打印「类名.方法名」，不带行号 —— 代码挪一行，文档里的示例输出就该过期了。
`getStackTrace.take(5).map(f => s"${f.getClassName}.${f.getMethodName}")`。

注意是 `f.getClassName`（栈帧里的类名），不是 `f.getClass.getName`
（那是 `StackTraceElement` 自己）。
