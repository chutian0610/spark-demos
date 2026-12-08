# Spark UI 与 REST API

> Spark UI 是读懂一次运行最直接的窗口：Job、Stage、Task、环境参数全在里面。
> 这篇讲怎么让它留在屏幕上、每个页面能回答什么问题，以及怎么用 REST API 把数据取出来。

## 1. UI 为什么留不住

demo 默认算完就退，UI 也就没了。两层原因：

1. `sc.stop()` 一执行，UI 立刻关闭；
2. 光「不调 `sc.stop()`」也留不住 —— Spark 的 Jetty 线程池是 **daemon 线程**，
   `main` 返回后 JVM 直接结束，shutdown hook 随即把 UI 关掉。

（实测过：去掉 `sc.stop()` 后 sbt 照样立刻退出，进程不残留。）

所以要**显式阻塞主线程**。

## 2. `--keep-alive` 协议

本仓库所有 demo 都支持这个参数，由 `demos.DemoKit` 实现：

```bash
./scripts/run.sh demos.d1.HelloSpark --keep-alive
open http://localhost:4040
```

它会在 `sc.stop()` 之前调 `DemoKit.keepAliveIfRequested(args)`：起一个本地 HTTP 服务，
把主线程挂在 `CountDownLatch` 上，直到收到关闭请求。

### 两个端点

| 端点 | 返回 | 用途 |
|---|---|---|
| `GET /health` | `200 ok` | 探活。脚本/CI 可以据此判断 demo 是否就绪 |
| `GET /shutdown` | `200 shutting down` | 关闭。解除主线程阻塞，demo 走完 `sc.stop()` 正常收尾退出 |

```bash
$ curl -s http://localhost:4041/health
ok
$ curl -s http://localhost:4041/shutdown
shutting down
```

端口默认 **4041**（4040 被 Spark UI 占了），可指定：

```bash
./scripts/run.sh demos.d1.HelloSpark --keep-alive=4042
```

### 两个实现细节

**① HTTP 线程池必须是 daemon 线程**

用 `Executors.newSingleThreadExecutor()` 默认建的是**非 daemon** 线程，
它会一直撑着 JVM —— 结果是 `/shutdown` 调了、UI 也关了，但进程不退出。
所以显式设了 `setDaemon(true)`，并在收尾时 `executor.shutdownNow()`。

**② 用 JDK 自带的 `com.sun.net.httpserver`**

零额外依赖。它在 `jdk.httpserver` 模块里，该模块 `exports com.sun.net.httpserver`，
所以 classpath 应用直接能用，**不需要 `--add-modules`**。

## 3. 不想用 HTTP 的话

发行版的 `spark-shell` 也不退出，UI 同样是常驻的，适合随手试算子：

```bash
$SPARK_DIST/bin/spark-shell --master 'local[2]'
```

## 4. 五个页面分别回答什么

`d4.UiTour` 会按顺序走一遍 UI，每一步都告诉你现在去看哪个页、看哪个字段。
它的完整输出与解读见 [d4-UiTour](demos/d4-UiTour.md)，这里只列结论：

| 页面 | 回答的问题 |
|---|---|
| Jobs | 有几个 Action？各自耗时多少？带 Shuffle 的那条有几个 Stage？ |
| Stages | Stage 是怎么切出来的？Shuffle 写与读的字节数对不对得上？ |
| Storage | 缓存了什么？内存不够时溢写到磁盘了吗？ |
| Executors | 有几个 Executor？并发上限是多少？GC 时间高不高？ |
| Environment | 所有配置项的**实际生效值**——排查参数问题比翻文档准 |

两条容易忽略的结论：

- **Shuffle 写与读的字节数必须相等**。写和读对不上，说明 Shuffle 数据流的起点与终点之间出了问题；
- **Environment 页显示的是真正生效的值**，不是你想设的值。比如没显式配
  `spark.default.parallelism` 时，它显示「未设置」，实际用的是 total cores。

## 5. 用 REST API 取数据

Spark UI 自带 REST API，程序化取内部状态比翻 HTML 页面方便：

```bash
curl -s http://localhost:4040/api/v1/applications
```

```json
[ {
  "id" : "local-1796625999791",
  "name" : "d1-hello",
  "appSparkVersion" : "3.5.10",
  "completed" : false,
  ...
} ]
```

常用端点：

| 端点 | 内容 |
|---|---|
| `/api/v1/applications` | 所有 application |
| `/api/v1/applications/{appId}/jobs` | job 列表 |
| `/api/v1/applications/{appId}/stages` | stage 列表（能看到 numTasks、parents） |
| `/api/v1/applications/{appId}/stages/{stageId}` | stage 的 DAG 图 |
| `/api/v1/applications/{appId}/environment` | 完整的 Spark 配置（所有参数及其默认值） |

`environment` 那个端点特别有用 —— 能看到所有配置项的**实际生效值**，
排查参数问题时比翻文档快得多。

> 端口 4040 是 UI 的默认端口，端口被占用时会顺延到 4041、4042……
> 所以脚本里别写死端口，先从 `/api/v1/applications` 里确认实际的。

## 6. 把 UI 截图放进文章里

博客里讲「Stage 怎么切」「Shuffle 字节数对不对得上」这类问题时，
截图比文字描述有说服力得多。截图的取法：

1. `./scripts/run.sh demos.d4.UiTour --keep-alive` 让 UI 留在屏幕上；
2. 浏览器打开 `http://localhost:4040`，切到要讲的那个页；
3. 只截**有信息量的那一块**（比如 Stages 页里的 shuffle 写/读两列），
   整页截图会把无关的时间轴、图例一起带进来；
4. 存成 webp 再放进文章的 page bundle 目录。

博客仓库的图片规范（webp 转换、page bundle 相对路径引用）见
[hugo-blog 的写作规范](https://github.com/chutian0610/hugo-blog/blob/main/.agents/skills/blog-post/references/frontmatter.md)。
