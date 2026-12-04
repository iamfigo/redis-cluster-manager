# Redis Cluster Manager

Redis 运维命令行工具。运行环境为 Java 8 或更新版本，构建需要 Maven 3.6.3 或更新版本。

## 构建和验证

```sh
bash assembly.sh
python3 -m unittest discover -s src/test/python -v
```

`assembly.sh` 使用 `assembly:single` 生成 `target/redis-cluster-manager-jar-with-dependencies.jar`。Python 回归测试需要本地回环端口，共 17 项，覆盖账号密码认证、认证失败、无认证、离线分析、导出格式、扫描分页、节点分析，以及默认集群不可达时的帮助和离线分析入口；不会连接生产 Redis。可通过 `JAVA_HOME` 选择测试运行时，通过 `MONITOR_TEST_JAR` 指定待验证的完整 jar 路径。原有 Java 测试类是手动运行的 `main` 示例，不是 Maven 自动执行的单元测试。

## MonitorUtil 认证

传入 `host` 和 `port` 时，`MonitorUtil` 不读取 `conf.properties`，可以直接运行：

```sh
java -cp redis-cluster-manager-jar-with-dependencies.jar \
  tech.huit.redis.util.MonitorUtil \
  host=127.0.0.1 port=6209 monitorTime=5 \
  username=default 'password=your-password' isKeyStat=true isCmdDetail=false
```

如果省略 `host` 或 `port`，仅缺失的参数从旧配置的 `REDIS_HOST` / `REDIS_PORT` 读取，命令行参数优先。离线 `filePath` 分析不需要连接配置。

仅密码认证省略 `username`；无认证时同时省略 `username` 和 `password`。参数只在第一个 `=` 处分隔，因此密码可以含 `=`。认证失败会在启动监控计时器前退出。

## 依赖升级记录

2026-12-04 根据 Maven Central 元数据核对的稳定版本，未使用 beta、RC 或 Android 专用包：

| 依赖 | 原版本 | 当前版本 |
| --- | --- | --- |
| Jedis | 2.9.0 | 8.1.0 |
| Fastjson | 1.2.46 | Fastjson2 2.0.66 |
| SLF4J API | 新版 Jedis 默认引入 1.7.36 | 2.0.20 |
| Commons Pool2 | 2.4.2，旧 Jedis 传递依赖 | 2.13.1 |

新版 Jedis 另引入 JSON-java 20260814、Gson 2.15.0、redis-authx-core 0.2.0 和 error_prone_annotations 2.53.0。构建插件固定为 compiler 3.16.0、assembly 3.8.0、clean 3.5.0、resources 3.5.0、jar 3.5.1、surefire 3.6.1。

Jedis 的连接池、扫描结果和有序集合 API 已迁移；Fastjson 已切换到 `com.alibaba.fastjson2`。保留 Java 8 字节码目标，编译错误不再被构建配置忽略。

Jedis 8 官方支持 Redis 7.2 及以上。mg14 的 Redis 6.2.10 不在这个支持范围内，对该实例的验证只覆盖本次认证和 MONITOR 采样，不代表全部迁移、集群管理或写入功能均已在生产环境验证。

版本依据：[Jedis releases](https://github.com/redis/jedis/releases)、[Fastjson2 releases](https://github.com/alibaba/fastjson2/releases)、[Jedis 兼容性矩阵](https://github.com/redis/jedis#supported-redis-versions)、[Maven 插件](https://maven.apache.org/plugins/)。

## 审查中确认的历史问题

本次升级未改变以下既有行为：有序集合导入通过 `getLong("score")` 读取分数，可能截断小数；部分旧集群遍历路径未完整归还连接。导出和本次 MONITOR 路径已验证，执行数据导入前仍应单独验证业务数据精度和连接生命周期。
