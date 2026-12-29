# common

[English](README.md) | **简体中文**

所有后端服务共用的 Go 库，按普通 module 引用：

```sh
go env -w GOPRIVATE=github.com/devkit-infra      # 仅私有仓库需要
go get github.com/devkit-infra/devkit-common@latest
```

| 包        | 作用 |
|-----------|------|
| `zlog`    | 公司统一日志，基于 zap：由编译器检查的强类型字段；给人看的控制台格式（颜色、可点击的 `文件:行号`）和给采集系统的 JSON 格式；带 `trace_id` 的请求级 logger；详见下文 |
| `config`  | 读取 `conf/<APP_ENV>.yaml`，先解析 YAML 再在标量节点里展开 `${VAR}`、`${VAR:-默认值}` 与 `${VAR:?必填提示}`；`Dir`/`LoadDefault` 定位 conf 目录；`Duration` 支持 `3s` 这类写法 |
| `kitexx`  | 服务的 Runtime：配置里开了什么就在注册前打开（`rt.DB`、`rt.Redis`、`rt.Kafka`、`rt.Centrifugo`、`rt.S3`、`rt.Delay`、`rt.ID`、`rt.Report`、`rt.Provider(名字)`），Kitex 服务端/客户端选项（Nacos 注册发现、trace、指标、请求日志、参数校验、幂等、`limits:`），优雅停机，`--job`、`--verify`、`--dlq`；见下文 |
| `hertzx`  | API（HTTP）服务的同一套：和 `kitexx` 共用配置，带 trace_id 的请求日志一路传到 RPC 服务，recovery、CORS、网关防护（`guard:` 请求体、时限、限流）、客户端设备与 IP（`client:`、`X-Device-Type`）、按 IDL 注解的 `RequireLogin` / `RequirePermission` / `Audit`、`Bind` 校验、加 `{code, msg, data}` 壳的 `OK` / `Fail` / `FailCode`、`/docs`；见下文 |
| `devroute` | 从开发者本机接管 dev 的一个服务：`X-Dev-Tag` 作为 metainfo 持久值 `DEV_TAG` 跨每一跳，负载均衡器把带 tag 的请求送到同 tag 的接管实例（Nacos 分组 `DEV_TAKEOVER`），带 tag 的请求用调试超时；只在 `APP_ENV=dev` 开。工具是 `devkit takeover`；见下文 |
| `pagex`   | 分页：`Normalize(req.Page)` 返回 page、size、offset，默认值（第 1 页、20 条、最多 100）只在这一处；见下文 |
| `cmd/apidoc`、`cmd/errgen` | `make gen` 跑的两个生成器：网关从 IDL 目录生成 OpenAPI 文档（壳、required、x-error-codes）；每个服务从 `idl/errors/*.thrift` 的注释生成 `Message` / `Err` / `Errf`；见下文 |
| `otelx`   | trace（OpenTelemetry）：`kitexx`/`hertzx` 按 `otel:` 段装好，每个 RPC、HTTP 调用、SQL、Redis 命令、Kafka 消息都是一个 span；不用直接调 |
| `nacosx`  | Nacos：服务注册与发现、运行中自动刷新的配置，所有输出都走 zlog；详见下文 |
| `kafkax`  | 事件总线（Redpanda）：`Publish` 自动填信封和 trace 头，`Subscribe` 的消费者由框架在服务起来后拉起，失败重试后进 `<主题>.dlq`；详见下文 |
| `centrifugox` | 推送（Centrifugo）：`Publish` 到频道，`ConnectionToken` / `ConnectionTokenChannels` 给客户端签连接 JWT；详见下文 |
| `authx`   | 登录态：一个认证服务按领域（member、admin、agent，项目可自加如 finance_admin）签发 access（JWT，15 分钟）和 refresh（30 天，轮换、检测重放）令牌，会话在 Redis；每个网关本地校验自己领域的令牌加一次 Redis 读，把身份放进上下文（`kitexx.UID(ctx)`，随 RPC 透传）；`hertzx.RequireLogin` 保护 IDL 里没标 `// @public` 的所有接口；详见下文 |
| `s3x`     | 对象存储（dev 是 SeaweedFS，以后可换任何 S3），按 `s3:` 配置：`rt.S3.Put/Get/Stat/List/Delete`、预签名下载和上传链接、公开桶 `rt.S3.Public()`（每个对象一个固定 `URL(key)`），所有文件在服务自己的前缀下；库里只存 key 不存 URL；source static 或本部署的数据源表；每次调用一个 span 和一条指标；详见下文 |
| `httpx`   | 调外部 HTTP 接口（resty + otelhttp）：`providers:` 里登记 base URL、超时、重试、来自环境变量的头；`rt.Provider("odds-feed").GetJSON(ctx, path, &out)`；trace 带过去，每次调用一条不含密钥的日志，指标；有 providers 的服务必须部署在 provider namespace；详见下文 |
| `webhookx` | 厂商回调我们（支付结果、赛果结算），在 provider namespace 的 Hertz 服务上：`webhookx.Handle(rt, h, "pay", "/callbacks/pay/paid", onPaid)`；来源 IP、验签（hmac-sha256、basic 或厂商私有 Verifier）、原始报文留档到 Kafka、按事件 id 用 Redis 去重、handler 出错回 500 让厂商重试、指标；详见下文 |
| `metricsx` | Prometheus 指标，单独端口（`metrics.enabled`，默认 9091）：Kitex/Hertz 每个方法的请求数、结果码、耗时直方图，对外 RPC 调用，Go 运行时，MySQL 连接池，Redis 命令，Kafka 事件；由部署抓取；详见下文 |
| `jobx`    | 定时任务：服务在 `app/jobs.go` 里列出任务（名字、cron 时间表、超时、函数），框架按 `--job=<名>` 跑一个任务——根 span、日志带 run_id、锁、超时、退出码；`--list-jobs` 的输出由部署变成 CronJob；详见下文 |
| `redisx`  | 按 `redis:` 段连 Redis / Valkey，规则同 `mysqlx`（enabled、source static 或 platform），每条命令一个 span；`WithLock`（跨副本锁）、`Cache[T]`（读穿缓存）；幂等中间件用它；见下文 |
| `mysqlx`  | 按 `mysql:` 配置打开 MySQL（GORM）：连接池、每条 SQL 一个 span 和一条带 trace_id 的日志、慢查询告警；地址来自配置或平台的数据源表；详见下文 |
| `starrocksx` | 报表库（StarRocks，业务表的 CDC 副本）：`rt.Report.Query` / `QueryRow`，必须带 `:tenant`，只读，只给报表服务；见下文 |
| `delayx`  | 到某一刻执行一次（取消未支付订单、开赛封盘）：业务事务里 `rt.Delay.Schedule`，app.Setup 里 `rt.Delay.Handle`；至少一次、退避重试、failed 状态、指标；见下文 |
| `idx`     | 业务唯一号（`rt.ID.Next()`）：53 位、按时间有序、跨副本唯一（实例号在 Redis 租）、JSON 数字装得下；见下文 |
| `moneyx`  | 金额 = 小数 amount + 货币码，底层 shopspring/decimal，舍入模式、分账、`common.Money` 传输形式；见下文 |
| `verifyx` | 部署后验证：框架的检查加 `app/verify.go`，`--verify` 作为 PostSync Job 跑；见下文 |
| `testx`   | 测试用 Runtime（进程内 Redis 和 Kafka、记录推送的 Centrifugo、按迁移建的库）、身份 ctx、网关 JSON 助手；见下文 |

最小的服务入口：

```go
var cfg struct{ kitexx.Config `yaml:",inline"` }
if err := config.LoadDefault(&cfg); err != nil { /* 打印错误并以 1 退出 */ }
rt, err := kitexx.NewRuntime(cfg.Config)   // 日志、链路追踪，以及配置里启用的连接（MySQL …）
opts, err := rt.Options()
svr := orderservice.NewServer(handler.New(repo.New(rt)), opts...)   // rt.DB 交给 repo
kitexx.OnShutdown("cache", cache.Close)    // 在最后一个请求处理完之后执行
kitexx.Run(svr, cfg.Config)
```

### `kitexx` 为服务提供了什么

- **优雅退出。** 收到 SIGINT/SIGTERM（及未被忽略的 SIGHUP）后，服务先从 Nacos 注销，继续服务 `shutdown.deregister_wait`（默认 3 秒，未启用 Nacos 时同样等待）让调用方刷新实例列表，然后关闭监听，给在途请求最多 `shutdown.drain_timeout`（默认 15 秒），最后按显式阶段（入口监听 → Kafka 消费者、延时任务、outbox 转发器等后台工作者 → 服务的 `OnShutdown` 钩子 → 框架基础设施与 trace 刷盘）带单钩子和总预算时限执行清理。`deregister_wait + drain_timeout` 加清理余量应小于平台的强杀超时（Kubernetes 默认 30 秒）。
- **统一的日志格式。** Kitex 内部日志和你的日志一样走 zlog（带 `logger=kitex`，`caller` 是 Kitex 里打日志的那一行），handler 的 panic 是一条记录，堆栈放在 `stack` 字段里，JSON 日志采集不会被破坏。
- **跟随请求的 `trace_id`。** 服务端中间件取调用方传来的 `trace_id`，没有就生成一个，写进这次请求的每一条日志（`zlog.Ctx(ctx)`）；`ClientOptions`（TTHeader 传输）会把它继续传给本服务调用的其他服务，采集系统里用一个 id 就能看到整条调用链。请求日志里还会记录调用方是谁（`from`）。
- **链路追踪（OpenTelemetry）。** 配置里写上 `otel.endpoint`（OTLP gRPC 采集端，比如 Tempo 的 4317 端口），每个 RPC 就自动有一个服务端 span，本服务调用别人时有一个客户端 span，W3C `traceparent` 随 TTHeader 传给被调方，所以 Grafana 里能看到整条调用链的瀑布图。这时日志里的 `trace_id` **就是** span 的 trace id，Loki 和 Tempo 用同一个 id 互跳。只带 `trace_id` 不带 `traceparent` 的老调用方也能续上同一条 trace。`endpoint` 留空（通常是 `"${OTEL_EXPORTER_OTLP_ENDPOINT}"` 没有设置）时一切照旧：不记录 span，`trace_id` 还是原来的生成和传递方式。服务退出时会把没发完的 span 发出去。
- **运行时调整日志级别。** 设置 `log_level_data_id` 后，日志级别跟随一个 Nacos 配置，内容为 `debug`、`info`、`warn` 或 `error`。
- **不依赖启动目录的配置加载。** `config.LoadDefault` 依次查找 `$CONF_DIR`、`./conf`、可执行文件旁边，文件缺失时给出明确的文字说明而不是 panic。
- **连不上 Nacos 时给出明确的提示。** 在创建 Nacos 客户端之前，服务会先检查配置的服务器，Nacos 2.x 客户端需要的两个端口都检查（主端口，以及用于 gRPC 的主端口加 1000）。连不上就直接停下，并说明是哪个地址、什么原因、该看哪个配置项，而不是 SDK 那句 `client not connected, current status:STARTING`。
- **每个进程只有一个 Nacos 客户端**，注册、所有下游客户端和配置共用（`kitexx.Nacos(cfg)`、`nacosx.Shared`）。
- **自动刷新的配置**：`kitexx.WatchConfig[T](cfg)`，见下文 `nacosx`。
- 请求日志中间件（方法、调用方、耗时、结果）；handler 的 panic 会被转成错误（这一点由 Kitex 自身提供）。每个 RPC 一条 `rpc` 记录，级别看结果：成功 INFO；以业务码作答的调用 INFO，业务码在 `code` 字段，5000–5999（服务没办成，比如框架的 5001 下游失败、5002 幂等存储不可用、5003 忙）记 WARN；其他失败 ERROR，带 `err`。业务码的消息不记：参数校验的消息会带被拒的原值（thrift-gen-validator 对 pattern 规则写 `current value: <值>`），密码也在其中。v0.74.1 起 `FriendlyValidation` 对回显字段原文的规则（pattern、prefix、in……）也把这个值从回给客户端的 1001 消息里去掉，长度、数值类的规则保留。v0.74.0以前，以业务码作答的调用记成一条和成功一样的 INFO、没有 `code`：Kitex 把业务错误放进 RPCInfo、对中间件返回 nil，框架现在从 RPCInfo 读。

```yaml
shutdown:
  deregister_wait: 3s     # 0s 表示不等待
  drain_timeout: 15s
otel:
  endpoint: "${OTEL_EXPORTER_OTLP_ENDPOINT}"   # OTLP gRPC 采集端，如 tempo.monitoring:4317；空 = 关闭
  sample_ratio: 1.0       # 新 trace 的采样比例；调用方已决定的沿用其决定
  insecure: true          # 集群内不走 TLS
```

### `hertzx` 为 API 服务提供了什么

API 服务（`devkit nas`）的启动方式和 RPC 服务一样，`hertzx.Config` **就是** `kitexx.Config`：同样的 `conf/*.yaml`，同样的规则。

```go
rt, err := kitexx.NewRuntime(cfg.Config)   // 日志、链路追踪，以及配置里启用的连接
h, err := hertzx.New(rt)           // 监听、请求日志、panic 恢复、对 Nacos 的检查
app.Setup(&cfg, rt, h)             // 服务自己的部分：RPC 客户端、中间件
router.GeneratedRegister(h)        // hz 根据 IDL 生成的路由
err = hertzx.Run(h, cfg.Config)    // 提供服务，然后优雅退出
```

- **每个请求一条记录** `http`，带 `method`、`path`、`status`、`latency`、`client`；5xx 是错误，4xx 是警告。handler 里用 `zlog.Ctx(ctx)` 打的日志带着同一个 `trace_id`、`method` 和 `path`。
- **从 HTTP 请求到最后一个 RPC 服务是同一个 `trace_id`。** 开着链路追踪时，每个请求是一个服务端 span（名字是 `GET /user/:id` 这样的方法加路由），请求头里的 W3C `traceparent` 让它接在调用方的 span 下面；只有 `X-Trace-Id` 且是 32 位十六进制时，它就是这条 trace 的 id。关着时，`X-Trace-Id` 看起来像一个 id（8 到 64 位的字母、数字、`-`、`_`；其他内容不会进入日志）就沿用它，否则新生成一个。无论哪种情况，最终的 `trace_id` 都会写进响应头，并按 `kitexx` 的方式放进 context，所以用 `kitexx.ClientOptions` 创建的客户端会把它继续传下去（开着时还带着 span 的父子关系）。
- **handler 里的 panic** 是一条带堆栈的错误记录，并返回 500。
- **和 RPC 服务一致的生命周期与退出顺序**：`hertzx.Run`（或 `hertzx.Serve(h, rt)`）在接流量前自动启动 `rt.OnStart` 组件与 Kafka 消费者，端口真正可连接后通过 `nacosx` 注册（元数据带 `protocol=http`）；退出时先从 Nacos 注销，继续服务 `shutdown.deregister_wait`，关闭监听，给在途请求 `shutdown.drain_timeout`（超时未排空会打 WARN 告警），最后按阶段执行 `OnShutdown` 钩子与 `nacosx.CloseShared`。
- **端口被占用时是一句话**，说明是哪个端口、该改 `service.addr`；Hertz 自己遇到这种情况会 panic 并打出一大段 goroutine 堆栈。
- Hertz 自身的日志走 zlog，带 `logger=hertz`。

### 用 `nacosx` 对接 Nacos

```go
type Dynamic struct {                       // 只放服务运行期间可以改的东西
    Battle struct {
        MaxLevel int `yaml:"max_level"`
    } `yaml:"battle"`
}

dyn, err := kitexx.WatchConfig[Dynamic](cfg.Config)  // data id 取 config_data_id，默认 "<service.name>.yaml"
...
if level > dyn.Get().Battle.MaxLevel {               // 永远是当前生效的版本；只是一次原子读取
```

不用 Kitex 的程序写法相同：`nc, err := nacosx.New(cfg.Nacos)`，然后 `nacosx.Watch[Dynamic](nc, "gateway.yaml")`。

- **在 Nacos 控制台改完配置，片刻之后就生效**，不需要重启。每次变更都是一个新的 `T`，之前 `Get` 返回的那一份永远不会再被写入，所以不需要加锁。`dyn.OnChange(func(old, cur *Dynamic))` 用于需要“重建”而不是“读取”的东西（限流器、连接池）。
- **改错配置不会把服务搞挂。** 解析失败，或被 `Validate() error`（可选，定义在 `*T` 上）拒绝的内容不会生效：打一条 ERROR，上一个版本继续生效；配置被删除时同样保留最后一个版本。而在启动阶段，同样的问题会直接阻止启动：服务不应该带着半份配置启动，也不应该在 Nacos 不应答时用一份不知道多旧的本地快照启动。
- **日志会说清楚改了什么**，逐个 key 列出；看起来像密钥的 key（`password`、`secret`、`token`、`*_key` 等）的值会被隐藏；程序里没有对应字段的 key 会被指出来，手误写错的 key 就是这个样子：

  ```
  INFO  config changed data_id=order.yaml group=DEFAULT_GROUP md5=c50a4f9a→542f35bb
      changes:
        + battle.double_exp  true
        ~ battle.max_level   60 → 80
        - legacy_flag        false
        ~ pay.secret         *** → ***
  WARN  config has keys the program does not know; a typo? data_id=order.yaml keys="max_levle (line 2)"
  ERROR config change rejected; the previous one stays in effect data_id=order.yaml err="not valid: battle.max_level must be positive"
  ```

  JSON 格式下 `changes` 是 `{op, key, from, to}` 的数组。
- **服务注册与发现**，给不是 Kitex 服务的程序用：`deregister, err := nc.Register(nacosx.Registration{Service: "gateway", Addr: ":8080"})`、`nc.Instances("order")`、`nc.Pick("order")`（按权重随机）、`nc.Subscribe("order", fn)`。Kitex 服务由 `kitexx.Options` 和 `kitexx.ClientOptions` 代劳。两种方式日志里都能看到 `registered in Nacos`、`service discovered`、`instances changed`（每个实例一行：`+ 10.0.0.7:8888  weight=10`、`- 10.0.0.6:8888`）。
- **Nacos 故障期间只有三种记录，而不是几百条。** `nacos connection lost`（`cause` 是 SDK 的第一条报错）、每 30 秒一条 `nacos is still unreachable`、恢复时一条 `nacos connection restored down_for=48.7s sdk_records_hidden=194`。期间服务继续使用手上已有的实例列表和配置，恢复之后 SDK 会自己重新注册和订阅。
- **Nacos SDK 自己的日志也走 zlog**（带 `logger=nacos-sdk`），不再写 `nacos-sdk.log` 文件；由 `nacos.sdk_log_level` 控制从哪个级别起输出（默认 `warn`；设为 `info` 时 SDK 会打印每一份配置的内容，包括密码）。
- **每个服务都会说明当前有哪些服务存活。** 启动时打一条 `services alive`，列出每个服务的实例数和地址。之后每当有服务上线（`service online`）、下线（`service offline`）或实例数变化（`service instances changed`），都会打一条记录，既说明谁来了、谁走了，也再次列出当前存活的全部服务，所以最后一条这类记录永远反映当前的状况：

  ```
  INFO service online name=ser-auth alive=1 services=2 instances=3
      overview:
        ┌──────────┬───┬──────────────────────────────────┐
        │ SERVICE  │ N │ INSTANCES                        │
        ├──────────┼───┼──────────────────────────────────┤
        │ ser-auth │ 1 │ + 127.0.0.1:8889                 │
        │ ser-user │ 2 │   127.0.0.1:8888  ← this process │
        │          │   │   127.0.0.1:8890                 │
        └──────────┴───┴──────────────────────────────────┘
  ```

  `+` 表示新上线（绿色），`-` 表示已下线（红色；整个服务都没了时它仍保留一行，N 为 0），`~` 表示状态变了（黄色）。JSON 格式下同样的内容是 `overview: {service, changed, alive}`。

  已知服务的实例变化由 Nacos 推送（一秒以内）；全新的服务名靠每 3 秒查询一次服务列表来发现。这个功能使用一个单独的 Nacos 客户端，因为调用路径上的那个客户端永远收不到“某个服务的最后一个实例下线了”：Nacos 推来空列表时，SDK 会保留上一份列表，用来保护调用方不受 Nacos 丢数据的影响。这层保护保持不变，只有这些记录能看穿它。开启后，调用路径自己的 `service discovered` / `instances changed` 降为 debug 级别。`nacos.watch_services: false` 可以关闭；不是 Kitex 服务的程序调用 `nc.WatchServices(every)`。
- **笔记本不会出现在别人也在用的 Nacos 里。** 设置 `nacos.register: false` 后，服务照常查找其他服务、读取配置，只是不注册自己：开发者的电脑连开发服务器的 Nacos 时就这样用。不设置它时，本机环境（没有 `APP_ENV`）只允许注册到本机上的 Nacos；其余情况启动时直接拒绝，并说明地址和解决办法，因为否则所有使用那个 Nacos 的人都会有一部分请求被发到这台笔记本上。
- **注册进去的一定是调用方连得上的地址。** 主机留空时，注册的是“本机连向 Nacos 时使用的地址”：电脑上有 VPN 或 Docker 网络时它就是对的那一个；Nacos 在本机时它是 127.0.0.1，Wi-Fi 地址变了也不受影响。通过宿主机地址和映射端口访问的容器要设置 `service.advertise`（`"主机"` 或 `"主机:端口"`，通常写 `"${ADVERTISE_ADDR}"`）。
- **没有 Nacos 时**（`registry_disabled: true`，用于测试和断网时工作）配置就是文件：`conf/nacos/<data id>`，保存文件就等同于在控制台里改配置。此时不注册、也不查找服务：用 `client.WithHostPorts` 指明服务地址。
- 更底层的接口：`nc.Get(dataID)`、`nc.OnChange(dataID, func(content string))`、`nacosx.Group("other")`（配置在别的分组）、`nacosx.Static(&Dynamic{...})`（测试用）、`nacosx.NewFrom`（在底下放假的 SDK 客户端）。`go run ./examples/nacosx` 可以看到以上全部效果。

```yaml
nacos:
  addrs: ["nacos:8848"]
  namespace: ""            # 命名空间 ID；每个环境一个
  group: DEFAULT_GROUP     # 服务和配置共用的分组
  sdk_log_level: warn      # debug | info | warn | error
config_data_id: order.yaml # kitexx.WatchConfig 使用；默认 "<service.name>.yaml"
```

### 用 `mysqlx` 连 MySQL

**框架代码只有一套，用不用 MySQL 由配置决定。** 每个服务的配置都有 `mysql:` 一段，默认 `enabled: false`；
启用后 `kitexx.NewRuntime` 在服务注册到 Nacos **之前**连库、ping，连不上就不启动并说明原因，
连上的句柄在 `rt.DB`（`*gorm.DB`）。服务代码不打开连接，只在 repo 里用它：

```go
// repo/member.go
func (r *Repo) GetMember(ctx context.Context, uid int64) (*Member, error) {
	var m Member
	err := r.db.WithContext(ctx).Where("uid = ?", uid).First(&m).Error   // WithContext：这条 SQL 是请求 trace 里的一个 span
	return &m, err
}
```

数据库在哪，`mysql.source` 说了算：

```yaml
# conf/dev.yaml、uat、prod：部署只说自己服务哪个租户（环境变量 TENANT_CODE），
# 地址从平台库的 datasource 表取，平台库的地址在 Nacos 的 infra.yaml，密码都来自环境变量
mysql:
  enabled: true
  source: platform
  role: tenant            # tenant：本租户的库；platform：平台库本身

# conf/local.yaml：开发者自己的库
mysql:
  enabled: true
  source: static
  addr: "${MYSQL_ADDR}"   # 不设就是 127.0.0.1:3306
  db: tenant_a
  user: tenant_a
  password: "${MYSQL_PASSWORD}"
  max_open: 20            # 连接池，默认 20 / 5 / 30m
  max_idle: 5
  conn_max_lifetime: 30m
  slow_query: 200ms       # 超过就记一条 warn "mysql slow query"
  # log_values: true      # SQL 日志带绑定值；只在本机生效，其它环境写了也忽略并告警
```

- **每条 SQL 一条日志**，带请求的 `trace_id`：正常 debug，慢的 warn，失败的 error（查不到行不算失败）；
  每条 SQL 也是请求 trace 里的一个 span（语句不带参数值）。
- **SQL 日志不带绑定值**（v0.82.0）：`sql` 字段在所有级别、所有环境都只有占位符（`WHERE phone = ?`），失败语句的报错文本里
  MySQL 引用的值也被遮掉（`Duplicate entry '?' for key 'member.uk_phone'`，键名和列名保留）。绑定值里有个人数据和密钥
  （手机号、厂商回调的带签名原文、验证器种子），而失败的语句在所有环境都记 error。handler 拿到的 error 不变：
  `errors.As` 取驱动的错误、按报错文本判断都和以前一样。调试语句要看值时，在 `conf/local.yaml` 写 `mysql.log_values: true`：
  只在开发者自己的机器上生效（`APP_ENV` 为 local 且不是接管模式——接管模式连的是共享库的数据），其它环境写了也忽略并告警。
  失败语句的 span 里也是这份去掉了值的文本。框架管不到的：handler 自己把 error 打进日志
  （`mysqlx.MaskValues(err.Error())` 就是去掉值的文本），和把值拼进语句文本而不是绑定的写法。
- **本机连了别人也在用的库会有一条 WARN**（source static、地址不是本机、`APP_ENV` 未设置），
  和 Nacos 的"笔记本不许注册到共享 Nacos"是同一类提醒。
- **GORM 的约束**：不用 `AutoMigrate`（表结构只来自迁移文件）；不定义关联、不用 `Preload`（要连表就写明确的 Join）；
  事务显式传递（`repo.WithTx(tx)`），资金路径的多表写在一个明确的事务里；
  `SkipDefaultTransaction` 已开，一条语句就是一条语句。
- **`mysqlx.Tx(ctx, r.db, func(tx *gorm.DB) error {...})`**（v0.83.0）就是 `db.Transaction`，只是事务因死锁被 MySQL
  回滚（1213）时整个重跑：最多三次，每次重跑前记一条 WARN、随机等几毫秒。几个事务会同时写相邻的行时用它：多个副本往同一张表存，
  或者"先查没有再插入"。函数可能不止跑一次，所以里面只通过 `tx` 读写（不调 RPC、HTTP，不写 Redis），写到外面的变量每次重新赋值，
  语句失败时把原来的 error 返回（用 `%w` 包一层可以）：换成业务错误就认不出死锁了。等锁超时（1205）不重跑。
  在别的事务里面调用时只跑一次，因为死锁连外层事务一起回滚了。
- `rt` 属于框架：服务从里面取，不往里加。

### 只读从库：`rt.ReadDB`

报表、大列表和允许复制延迟的导出使用 `rt.ReadDB`。写入、事务以及必须读取最新数据的查询使用 `rt.DB`。

```yaml
mysql:
  enabled: true
  read_addr: "${MYSQL_READ_ADDR:-}"
  read_max_open: 20
  read_max_idle: 5
  read_conn_max_lifetime: 30m
```

`read_addr` 适用于所有 `mysql.source`。从库使用主库解析出的数据库、账号和连接参数，并拥有独立的连接池，池大小不受主库连接池配置影响。`read_addr` 为空时，`rt.ReadDB` 与 `rt.DB` 是同一个句柄。设置后，从库的每个连接都是只读的（`transaction_read_only`），通过 `rt.ReadDB` 写入会返回错误。启动时从库不可用，服务不会启动；运行中从库故障时，查询返回错误，不会转到主库。停机时关闭两个连接池；共用同一个句柄时只关闭一次。如需更强的保障，可为从库配置只有读权限的账号。

### 表结构在模型里：`rt.AutoMigrate`

**表结构写在项目 `lib/model/mysql` 里，一张表一个 Go 结构体；拥有这张表的服务在启动时把表补到和结构体一致。**
默认情况下，业务表不需要 SQL 迁移文件，repo 里不写 `CREATE TABLE`；需要手写 SQL 的变更见[显式 SQL 迁移](#显式-sql-迁移---migrate)：

```go
// app/app.go
func Setup(cfg *Config, rt *kitexx.Runtime) (*handler.Impl, error) {
	if err := rt.AutoMigrate(mysql.Bet{}, mysql.ExportTask{}); err != nil {   // 本服务拥有的表
		return nil, err
	}
	...
}
```

```go
// lib/model/mysql/bet.go：每个字段写明 column 和 type
type Bet struct {
	ID          int64  `gorm:"column:id;type:bigint;primaryKey;autoIncrement"`
	BetNo       int64  `gorm:"column:bet_no;type:bigint;not null;uniqueIndex:uk_bet_no"`
	StakeAmount string `gorm:"column:stake_amount;type:decimal(24,3);not null"`
	SettleTime  int64  `gorm:"column:settle_time;type:bigint;not null;default:0;index:idx_bet_settle_time"`
}
func (Bet) TableName() string { return "bet" }
```

`rt.AutoMigrate` 做的事：缺表建表，缺列、缺索引补上，列的类型、可空、默认值和模型不一致就改过来（放宽 varchar、int 变 bigint、
换默认值；v0.75.0 起 `type:` 标签里写的 `COLLATE <排序规则>` 也算：GORM 的迁移器不看排序规则，由 AutoMigrate 自己 ALTER，只允许改成 `*_bin`，反方向当收窄拒绝——放宽后原本不同的键会相等、唯一索引可能出现重复），每处差异打一条日志（`auto migrate: bet: columns added [settle_time]; columns altered [remark: varchar(64) -> varchar(255)]`），
没差异也说一句。它用两条 `information_schema` 查询一次读完这批表的列和索引（和表数无关），在内存里比对，没差异立刻返回；
有差异才拿 Redis 锁（`lock:<服务>:auto-migrate`，多副本、多服务同时启动也只有一个在改表），锁内再规划一次，**只把有差异的表**交给
GORM，GORM 改之前还会逐列再比一遍。字段没有显式 `type:` 直接拒绝、不碰库：GORM 的默认类型（string 变 longtext、float 变 double）不是金额列该有的样子。

它**故意不做**、必须由人来做的改动：删字段或改字段名（GORM 只加不删，改名会变成旧列旁边多一列）；收窄类型（varchar 变短、
整数变小或有符号变无符号、decimal 位数变少、text 变 varchar：服务拒绝启动并指出是哪一列，因为 ALTER 可能截断或拒绝已有数据）；
需要回填数据的变更。这些走人工迁移，和管数据库的人商量，用 `--migrate` 执行。

在哪开着：`local` 和 `dev` 开，表结构跟着代码走；`uat` 和 `prod` 关，只打印差异，由发布流程把迁移当独立一步跑。
`mysql.auto_migrate: true|false` 可覆盖。`--verify` 下什么都不做。接管模式（`devkit takeover`）下不管怎么配都不改表：本机实例连的是共享的 dev 库，本地模型里可能有没推送的改动，所以只打印差异（推送模型、发布服务后 dev 的表自然跟上）。一张表只由一个服务迁移（它所属的领域），别的服务只读。

框架自己的表（PublishTx 的 `outbox`、延时任务的 `delayed_task`）也由框架在开了对应功能时按同一规则建（`EnsureFrameworkTables`，
`NewRuntime` 调），项目里不声明它们。

测试：`testx.New(t, "ser-bet", testx.WithMySQL(""), testx.WithModels(mysql.Bet{}))`，一个空库（同一进程的测试依次复用，每个测试开始前清空），框架表和本服务的表都在，
哪里都没有 SQL 迁移。

### 显式 SQL 迁移：`--migrate`

`--migrate` 在发布前执行带版本号的 SQL 文件，执行完退出。服务正常启动时不会执行这些文件。
该命令在 `kitexx.NewRuntime` 和 `app.Setup` 之前运行，只打开本服务的 MySQL 数据库。
它按运行时相同的规则解析 `mysql.source` 的 `static`、`platform` 和 `service`：
`platform` 和 `service` 还会从 Nacos 读取 `infra.yaml`，`platform` 会读取平台的数据源表。

如果 `mysql.source` 为 `service`，但尚未配置服务自己的数据库，
`--migrate`、`--migrate-baseline` 和 `--migrate-resolve` 会在连接数据库前拒绝执行。
请配置服务自己的数据库；如果服务需要迁移共享租户数据库，请显式设置：

```yaml
mysql:
  source: platform
```

过渡期间，服务正常启动时仍会回退到共享租户数据库。

```sh
./order --migrate
./order --migrate --migrate-dir=/app/migrations
./order --migrate --migrate-lock-timeout=2m
./order --migrate-baseline=3
./order --migrate-resolve=4:applied
./order --migrate-resolve=4:retry
```

| 参数 | 含义 |
|------|------|
| `--migrate` | 执行所有待执行的迁移后退出 |
| `--migrate-dir=<dir>` | 迁移文件目录；默认依次查找 `./migrations`、可执行文件旁的 `migrations`、可执行文件相对路径 `../migrations` |
| `--migrate-lock-timeout=<duration>` | 等待同一数据库其他迁移的时长；默认 `60s` |
| `--migrate-baseline=<version>` | 将截至该版本的迁移记录为已执行，不执行 SQL，然后退出 |
| `--migrate-resolve=<version>:applied` | 检查并手动完成处于 dirty 状态的迁移后，将其标记为已执行并退出 |
| `--migrate-resolve=<version>:retry` | 手动撤销 dirty 迁移已产生的部分变更后，将其标记为待执行并退出 |

文件命名为 `<version>_<description>.up.sql`，例如 `000001_init.up.sql`，与
`testx.WithMySQL(dir)` 读取的是同一批文件。版本号是正整数，按数值顺序执行，允许有间隔。
一个文件可以包含多条以分号分隔的语句，不支持 MySQL 客户端的 `DELIMITER` 命令。
加载文件时，执行器会在连接数据库前拒绝空文件、仅含注释的文件、使用 `DELIMITER` 的文件，以及字符串或标识符引号未闭合的文件。
`/*!40101 ... */` 这类 MySQL 可执行注释会保留并发送给 MySQL。
字符串和带引号的标识符中的注释符号及 `DELIMITER` 文本按内容本身处理。
`*.down.sql` 文件不会被执行。迁移执行后不要修改或删除文件：执行器会比较 SHA-256 校验和，
遇到已修改、缺失或顺序错乱的文件会拒绝执行。

`testx.WithMySQL(dir)` 同样按数值版本顺序执行带版本号的文件，
并继续支持没有数字版本号的旧测试文件名。

如果迁移目录不存在或不包含 `*.up.sql` 文件，所有迁移命令（包括设置基线和恢复操作）
都会在连接数据库前报错退出。服务正常启动时不会读取该目录。

执行器在整条命令期间使用同一个专用连接持有 MySQL `GET_LOCK`，每个数据库一把锁。
`schema_migrations` 保留兼容的 `version` 和 `dirty` 字段，供 `--verify` 读取。
独立的 `schema_migrations_audit` 表记录每次尝试的版本、文件、SHA-256 `checksum`、
`duration_ms`、`executor`、状态和错误。执行人默认为操作系统用户和主机名；
可设置 `MIGRATION_EXECUTOR` 标明流水线或发布。迁移账号需要有创建和修改本服务数据表的权限，
包括这两张表。

如果数据库中已有其他迁移工具的记录（`schema_migrations`、`flyway_schema_history`、
`goose_db_version` 或 Liquibase 的 `DATABASECHANGELOG`），执行器会停止，不做任何更改。
确认该数据库已经包含哪些迁移后，运行 `--migrate-baseline=<version>`。
当 `schema_migrations` 中有记录时，基线版本必须与其版本一致。
由 `rt.AutoMigrate` 建表的数据库也可以用同样的方式设置基线。

MySQL 的 DDL 会隐式提交。执行每个文件前，执行器会将其标记为 dirty；如果文件执行失败或进程中止，
数据库保持 dirty，之后的运行会拒绝继续。检查数据库后，选择一种 `--migrate-resolve` 操作。
恢复操作本身不执行迁移文件。如果无法将失败记录写入 `schema_migrations_audit`，
执行器会输出警告日志，数据库仍保持 dirty。

接管模式下拒绝所有迁移命令。迁移完成后，服务照常启动：在 `uat` 和 `prod` 中，
`rt.AutoMigrate` 仍只读检查结构漂移，`--verify` 会检查 `schema_migrations` 是否为 dirty。

Go 程序使用 `mysqlx.Migrate(ctx, target, mysqlx.MigrationOptions{Dir: "migrations"})`；
服务模板调用 `kitexx.MigrateFlag()` 和 `kitexx.RunMigrate(cfg)`。

### 用 `redisx` 连 Redis，以及幂等请求

`redis:` 段和 `mysql:` 一模一样：`enabled`、`source: static`（`addr`、`password`、`db`）或 `source: platform`
（datasource 表里 kind 为 valkey 的那一行，`db_name` 是库序号），框架在启动时打开，句柄在 `rt.Redis`。

**幂等请求**：接口规范要求资金和状态变更的请求带 `request_id`。IDL 里给 Req 加一个 `request_id` 字段，
这个方法就自动是幂等的——`rt.Options()` 装的中间件会：

- 第一次调用在短租约续期保护下执行（进程崩溃约 1 分钟自愈），结果（指针、切片、map、标量或空返回）连同请求参数指纹按 `request_id`（上限 256 字节）保存 24 小时
- 同一个 `request_id` 且参数一致再来，直接返回保存的结果，handler 不再执行（日志 `replayed`）；相同 `request_id` 但参数不同回业务码 1001
- 第一次还在执行中又来一次：业务码 1002
- `request_id` 留空：业务码 1003
- handler 返回 error：丢掉这个 id，调用方可以重试；业务错误（`errcode.Err`，BizStatusError）也一样。Kitex 把业务错误经 RPCInfo 交给调用方、对外层中间件返回 nil，v0.73.1 以前它被当成成功、存下空结果，同一个 id 重试会拿到没有错误的空响应，handler 不执行
- 没有开 `redis.enabled`：服务启动时就拒绝启动并列出这些方法（v0.52.3 起）；万一跑起来了，请求一律 5002——转账执行两次比拒绝更糟

没有 `request_id` 字段的方法不受影响。

**往下游传 `request_id`**（v0.53.0 起）：handler 处理一个带 `request_id` 的请求时又调了别的服务的写方法，下游的 id
必须是这个 id 或由它派生，上游重试时下游才认得出是同一次。框架把收到的 id 放进 ctx（RPC 由幂等中间件放，
网关由 `hertzx.New` 装的 `RequestID()` 从请求体取），提供：

- `kitexx.RequestID(ctx)`：当前请求的 id，照原样传下去
- `kitexx.SubRequestID(ctx, "fee")`：同一请求里对同一个方法调两次时各用各的（`<id>:fee`、`<id>:stake`），part 是业务含义，不是重试计数
- `kitexx.WithRequestID(ctx, id)`：job、事件消费者、延时任务没有上游 id，自己定一个每次重跑都相同的（`"settle:"+matchID`、`"event:"+ev.ID`）

`ClientOptions` 装的客户端中间件 `ClientRequestID` 在发出前检查，不对就不发、返回错误并记 Error 日志：

- id 为空
- 在一个带 id 的请求里，传了不是由它派生的 id（新生成的 UUID、时间戳）——重试时下游会再执行一次
- 同一请求里用同一个 id 调同一个方法第二次——下游只会回放第一次的结果
- 调用失败后用同一个 id 重试是允许的，这正是幂等的用途

`devkit lint` 的 `request-id-source` 规则在写代码时拦同样的错：`RequestId` 字段只能取自请求（`req.RequestId`、
`req.GetRequestId()`）或这几个函数。

### 锁与缓存 `redisx`

**跨副本的锁。** `redisx.WithLock(ctx, rt.Redis, "settle:"+matchID, 30*time.Second, func(ctx context.Context) error {...})` 在服务所有副本范围内持锁执行函数（key `lock:<服务>:<名字>`）：结算一场比赛、改一个会员的余额、同步一个厂商。第二个调用方立刻得到 `redisx.ErrLocked`，或 `redisx.Wait(2*time.Second)` 等一会再放弃。函数运行期间锁在后台自动续期，所以 TTL 是"进程死掉多久后别人能接手"，不是工作时限；中途锁丢了（Redis 不可用、key 被删）函数的 ctx 被取消，WithLock 返回 `redisx.ErrLockLost`。handler 里的 `sync.Mutex` 只锁本副本，所以 `devkit lint` 的 `mutex` 规则在 handler、repo 里拦它，自己写 `SetNX` 也拦（规则 `lock`）。指标 `locks_total{name,result}`、`lock_wait_seconds`。

**读穿缓存。** `members := redisx.NewCache[repo.Member](rt.Redis, "member", 5*time.Minute).Negative(repo.ErrMemberNotFound, 30*time.Second)`，然后 `m, err := members.Get(ctx, id, func(ctx) (repo.Member, error) { return r.load(ctx, id) })`：有缓存给缓存（key `cache:<服务>:member:<id>`，JSON），没有就跑 loader——同一个 key 同一进程同时只跑一次，热 key 不会打穿数据库——结果按 TTL ±10% 存起来。`Negative` 把"查无此物"也记一小段时间。写方在事务**提交之后**调 `members.Del(ctx, id)`（提交前删，并发的读会把旧值填回去）。Redis 不可用时 Get 就是直接调 loader，每分钟告警一条：缓存是优化，不是真相来源；`rt.Redis` 为 nil（没开 redis）同理。类型结构变了就换个缓存名。指标 `cache_requests_total{name,result}`（hit、miss、negative、error）。

### 统计缓冲：`redisx.StatBuffer`

`rt.NewStatBuffer` 使用 `HINCRBY` 在 Redis 中聚合计数，再批量写入 MySQL 主库。在 `app.Setup` 中创建一次即可；它会立即启动，并在停机时刷盘。

**StatBuffer 仅用于统计数据**（浏览量、点击量、曝光量）。不要用于资金账本、余额或其他需要直接数据库事务持久性的记录。

```go
// app/app.go：需要 mysql.enabled 和 redis.enabled
views, err := rt.NewStatBuffer(kitexx.StatBufferOptions{
    StatBufferOptions: redisx.StatBufferOptions{
        Name:          "views",
        FlushInterval: 5 * time.Second, // 默认 5s
        Threshold:     1000,            // 默认 1000 次增量
    },
})
if err != nil {
    return nil, err
}

// handler 或 repo
err = views.Incr(ctx, "item:42")       // +1
err = views.Add(ctx, "item:42", 3)     // +3；负数表示减少
```

- 每隔 `FlushInterval` 刷盘一次，累计 `Threshold` 次增量时，或当前缓冲区达到 `FieldThreshold` 个不同的键（默认 1000）时也会刷盘。`Flush(ctx)` 可手动刷盘。
- 刷盘在提取批次前获取可续期的 Redis 租约，同一缓冲区的所有副本共享该租约。只有持有者能释放租约；持有者退出后租约会自动过期。其他副本持有租约时，后台刷盘跳过本次；`Flush(ctx)` 会等待租约，直到 `ctx` 结束，无法获取时返回错误。
- `FlushTimeout` 限制一次后台刷盘的时间（默认 10s）。键数量达到 `FieldThreshold` 的批次失败后，重试超时时间翻倍，最多为 `FlushTimeout` 的八倍。后台刷盘失败后等待 `FlushInterval`（默认 5s）再重试；连续失败时等待时间翻倍，最多为一分钟，若 `FlushInterval` 更长则以它为准。刷盘成功后恢复原间隔。`Flush(ctx)` 和停机时的最终刷盘不等待此间隔。
- 指标：`stat_buffer_flush_total{buffer,status}`（`success`、`error`、`skipped`）、`stat_buffer_flush_duration_seconds{buffer}` 和 `stat_buffer_batch_size{buffer}`（键数量）。`buffer` 是配置的 `Name`；超过 100 个不同名称后，其余名称记为 `other`。
- Lua 脚本将增量原子地移入带有唯一 ID 的待处理批次，新的增量继续单独累积。
- MySQL 在同一个事务中把批次 ID 记录到 `stat_buffer_batches`，并把增量累加到 `stat_counters`（`buffer_name`、`stat_key`、`value`、`updated_at`）。事务提交后才删除 Redis 中的待处理批次。失败或崩溃后会重试同一批次，且只应用一次。
- 停机时，缓冲区在服务自身的清理钩子之后、Redis 和 MySQL 关闭之前刷盘。`Close` 根据 `FlushTimeout` 确定等待时间；运行时会把它的停机时间预算传给缓冲区。其中一半时间留给最终刷盘：仍在运行的后台刷盘会被取消，最终刷盘重试其待处理批次，必要时等待其他副本。如果刷盘失败，数据保留在 Redis 中。`Stop()` 会取消正在进行的后台刷盘，并将增量保留在 Redis 中。
- `buffer_name` 为 `<服务名>:<名称>`，可用 `b.Name()` 获取。键为 1 到 255 个字符，区分大小写。使用动态租户时，请在键中包含租户。
- local 和 dev 在创建缓冲区时自动创建这两张表。uat 和 prod 需要先用 `--migrate` 执行 `kitexx.StatBatchesDDL` 和 `kitexx.StatCountersDDL`。新表为清理建立 `(buffer_name, created_at)` 索引。已有表仍可使用；如需为使用旧索引的表添加此索引，执行 `ALTER TABLE stat_buffer_batches DROP INDEX idx_stat_buffer_batches_created, ADD INDEX idx_stat_buffer_batches_buffer_created (buffer_name, created_at);`
- `--verify` 和接管模式不会启动后台刷盘。接管模式下记录的增量保留在 Redis 中，由已部署的服务刷盘。
- `stat_buffer_batches` 每个批次保留一行。运行时以每批 500 行删除超过 `kitexx.StatBufferOptions.BatchRetention`（默认 30 天）的记录，缓冲区启动一分钟到一分半钟后开始，之后每小时执行一次。`BatchRetention` 为负数时关闭此清理。删除前会检查 Redis，保留仍处于待处理状态的批次；3 秒内无法读取 Redis 时不删除任何记录。数据库账号需要 `stat_buffer_batches` 的 `DELETE` 权限。
- 要让缓冲中的增量在 Redis 故障后仍然保留，Redis 需要开启持久化，并且不能淘汰这些键。

要写入自己的 InnoDB 表，设置 `Write`。它与记录批次 ID 在同一个事务中执行，只能使用 `tx`：

```go
Write: func(ctx context.Context, tx *gorm.DB, batch redisx.StatBatch) error {
    for key, delta := range batch.Values {
        if err := tx.Exec("UPDATE items SET views = views + ? WHERE id = ?", delta, key).Error; err != nil {
            return err
        }
    }
    return nil
},
```

### 滑动窗口限流：`redisx.SlidingLimiter`

`redisx.SlidingLimiter` 可按任意维度组合限流，例如租户加用户、账号名或资源 ID。
在 `app.Setup` 中创建一次（需要 `redis.enabled: true`）。它是可选功能，与
`hertzx.Guard` 现有的按 IP 固定窗口限流同时生效。

```go
limiter, err := redisx.NewSlidingLimiter(rt.Redis, redisx.SlidingLimiterOptions{
    Name:          "generate",
    Window:        time.Minute,
    Limit:         10,
    FailurePolicy: redisx.FailClosed, // 默认值；也可设为 redisx.FailOpen
})
if err != nil {
    return err
}

// handler 或 repo
res, err := limiter.Allow(ctx, kitexx.TenantID(ctx), strconv.FormatInt(uid, 10))
if err != nil {
    // fail-closed 下 Redis 故障，或输入、上下文无效。
    return err
}
if !res.Allowed {
    // 等待 res.RetryAfterSeconds 秒后重试。
}
// res.Remaining：该键剩余可发起的请求数。
```

- 每个被接受的请求都记录在 Redis 有序集合中。一个 Lua 脚本读取 Redis 服务端的 `TIME`，删除超出 `Window` 的记录，并在剩余记录少于 `Limit` 时记录本次请求。因此所有副本使用同一时钟和同一计数。被拒绝的请求不会被记录。
- `Allow` 接收一个或多个维度。各维度按长度编码，不同组合彼此区分。使用账号名前请先规范化（例如去除首尾空格并转为小写）。服务面向多个租户时，请把租户加入维度。
- 每次调用只使用一个键 `sliding:{<sha256>}`，其哈希标签使键分散到 Redis Cluster 的各个槽。键在 `Window` 后过期。构造函数接受 `*redis.Client`、`*redis.ClusterClient` 及其他 `redis.Scripter` 客户端。
- `FailurePolicy`：`redisx.FailClosed`（默认）在 Redis 故障时返回包装了 `redisx.ErrSlidingLimiterUnavailable` 的错误。`redisx.FailOpen` 放行请求且不返回错误。两种情况都会设置 `res.Degraded`。Redis 客户端为 nil 时处理方式相同。登录、支付等敏感操作请使用 fail-closed。`Timeout` 限制 Redis 调用时间（默认 150ms）。调用方的上下文被取消或超时时，无论哪种策略，`Allow` 都返回该上下文的错误，且不计为降级。
- 同一个限流器在所有副本上必须使用相同的 `Name`、`Window` 和 `Limit`。内存随窗口内被接受的请求数增长，因此适合按用户或资源设置的中等额度限流。
- 指标：`sliding_limit_rejected_total{limiter}` 和 `sliding_limit_degraded_total{limiter,policy}`。`limiter` 是固定的 `Name`；维度不会成为标签。限流器名称超过 100 个后，其余名称记为 `other`。

HTTP 路由使用 `hertzx.SlidingLimit`。可以把它挂到路由上，或在生成的服务中由
`router/*/middleware.go` 返回。使用 `hertzx.SlidingLimitUser` 时，该中间件必须在
`hertzx.RequireLogin` 之后执行：

```go
mw, err := hertzx.SlidingLimit(limiter, hertzx.SlidingLimitUser)
if err != nil {
    return err
}
h.POST("/v1/generate", mw, generateHandler)

// 自定义维度，例如资源 ID：
resourceMW, err := hertzx.SlidingLimit(limiter, func(ctx context.Context, c *app.RequestContext) ([]string, error) {
    return []string{kitexx.TenantID(ctx), c.Param("id")}, nil
})
```

`hertzx.SlidingLimitUser` 使用经过验证的租户、realm 和用户，未登录时返回 401。动态租户模式下，请求没有租户时返回 500 并记录错误日志：租户中间件缺失或执行顺序过晚。键函数返回错误或空键时返回 400。超过限制返回 429、code 1008 和 `Retry-After`；fail-closed 返回 503、code 5001。Redis 正常响应时，响应带有 `X-RateLimit-Limit` 和 `X-RateLimit-Remaining`；串联多个限流器时，这些响应头对应最后执行的限流器。handler 可通过 `hertzx.SlidingLimitResult(c)` 读取该结果。请求上下文取消时，中间件以状态码 499 终止请求；请求超时仍返回 503。返回 429 时会记录警告日志，包含限流器名称、路由模板和 `Retry-After`，每个限流器每十秒最多记录一次。指标仍统计每一次拒绝。

### 用 `kafkax` 发事件和消费事件

`kafka:` 段和前面一样（`enabled`、`source static` 的 `brokers` 或 `source platform` 的 datasource 表 kind 为 kafka 的行），
句柄在 `rt.Kafka`。

**发**：`rt.Kafka.Publish(ctx, "events.member", "42", "member.updated", data)`——主题、分区键（实体 id，同一实体有序）、
事件名、数据。框架包上标准信封 `{id, type, tenant_id, time, data}`，把 ctx 的 trace 放进消息头，等集群确认后返回。

**收**：`app.Setup` 里 `rt.Kafka.Subscribe("events.member", func(ctx, ev *kafkax.Event) error { ... })`，
消费组是服务名。框架在服务启动后拉起消费者（`rt.Run`），退出时先停消费者。每条消息是生产者那条 trace 里的一个 span、
一条带 trace_id 的日志；handler 返回 error 重试 3 次（`kafka.max_retries`）后发到 `<主题>.dlq`（消息头带 error）
并继续，不堵分区；handler panic 同样处理。至少一次语义，handler 要幂等（按 `ev.ID` 去重或操作本身幂等）。

事件命名、主题命名在 idl 仓库的 README。

#### 消费者只看到一次

Kafka 和 outbox 都是至少一次投递，同一条事件可能到消费者两次（重平衡、回放、转发器重试）。有 Redis 时框架替你去重：处理成功的事件 id 不再交给 handler。键 `dedupe:<服务>:<主题>:<事件 id>` 有两个状态（v0.82.0 起）：handler 运行期间是「处理中」占位 `p:<实例>`，有效期 `kafka.dedupe.inflight_ttl`（60s，最小 5s），由持有它的消费者续期；handler 返回 nil 之后才变成「已处理」`1`，保留 `kafka.dedupe.ttl`（24h）。已处理的 id 再投递时记日志、计数（`kafka_events_handled_total{result="duplicate"}`）、提交位移但不跑 handler。handler 失败时交还占位（事件进死信），所以下一次投递或从死信回放还会执行。消费者在 handler 中途被杀（kill -9、内存超限）留下的占位没人续期：重投的事件等它到期后再处理一次。v0.82.0 之前键在 handler **运行之前**就写成已处理，这样的事件会被当成重复跳过、丢失。**所以 handler 必须能重跑：一个事件的第一次处理可能只做了一半。** 两个消费者同时拿到同一条事件（一个 handler 还没跑完就被踢出消费组）不会并排执行：后来的等先来的做完（算重复）、失败或死掉（由它执行）；等满两倍 `inflight_ttl` 占位仍在续期就接手并告警。`kafka.dedupe.enabled: false` 关掉；没有 Redis 就不去重并告警；Redis 出错时照常处理。handler 仍要幂等，覆盖去重管不到的情形（处理到一半被打断、两个生产者用不同 id 发同一件事）。

#### 事务里的事件：outbox

和数据库变更同属一件事的事件走 outbox，不走 `Publish`：在事务里 `rt.Kafka.PublishTx(ctx, tx, "events.wallet", id, "wallet.debited", data)` 把事件写进本服务的 `outbox` 表（项目迁移建表，`kafkax.OutboxDDL` 是表结构）。事务提交则变更和事件都落地，回滚则都没有；同一进程里的转发器（服务同时有 Kafka 和 MySQL 时自动开，`kafka.outbox.enabled: false` 关）随后把行发出去，信封和 `Publish` 一样，trace 是发起请求的那条。至少一次投递、event id 不变，消费者照旧按 `ev.ID` 去重。发不出去的行按退避重试（1s、2s…5 分钟；表里有 `attempts`、`last_error`、`next_attempt_at`），一个坏主题不会挡住别的；多副本分摊（`FOR UPDATE SKIP LOCKED`）。表里的 `service` 列记是哪个服务写的，转发器只发本服务的行（以及加这一列之前的旧行），所以多个服务共用一张 outbox 时，每个服务的 Kafka 账号只需要写自己的主题；旧表在 dev 启动时自动加列（`kafkax.OutboxServiceColumn`）。已发的行保留 `kafka.outbox.retention`（7 天）后删除。指标 `kafka_outbox_pending`、`kafka_outbox_oldest_age_seconds`（按它告警）、`kafka_outbox_published_total{topic,status}`。`devkit lint` 的 `outbox` 规则拒绝在跑事务的代码里直接 `Publish`。

#### 死信与积压

handler 一直失败的消息在 `<主题>.dlq` 里，错误在 header 里。`<二进制> --dlq list` 列出本服务订阅的每个主题的死信队列里待处理的消息（offset、时间、key、事件类型和 id、错误）；`--dlq show <主题> <offset>` 看一条的全文；`--dlq replay <主题>` 在**本进程里**用该主题已注册的 handler 把待处理的消息再跑一遍——原始记录（key、value、trace 头）加一个 `replayed-from` 头，去重和重试都和正常消费一样——成功的标记完成；仍失败的留在原地（不会再进一条死信，也不发布任何消息），该分区的位置停在它前面，命令退出码非零；`--dlq replay <主题> <offset>` 只跑一条（它是该分区第一条待处理时顺带标记完成）；`--dlq drop <主题>` 不跑直接标记完成。回放不写回源主题（v0.72.0 起）：消费方不需要源主题的写权限，主题的其它消费者也不会被迫重处理。几个服务共用一个 `<主题>.dlq` 时，`list` 把别的服务 park 的记录标成 `(parked by <服务>)`，`replay` 只跑自己 park 的、跳过别人的（各自在自己的 Pod 里回放）。"待处理"是工具自己的消费组（`<服务>-dlq`）还没提交过去的部分，队列本身只追加。线上在服务自己的 Pod 里跑：`kubectl -n <ns> exec deploy/<服务> -- /app/<服务> --dlq list`；本机 `make dlq ARGS="list"`。先把修复发上去再回放。消费者还会上报 `kafka_consumer_lag{topic}`（每次拉取后离主题末尾还差多少条），`kafka_events_handled_total{result="dlq"}` 计被放进死信的数量；部署按这两个告警。

### 到某一刻执行一次：`delayx`

必须在某个时刻执行的函数（15 分钟后取消未支付订单、开赛封盘、一小时后重试派彩）是延时任务，不是 `time.AfterFunc`（进程重启就丢），也不是定时扫表（一分钟延迟、全表扫）。在需要它的那次业务变更的事务里 `rt.Delay.Schedule(ctx, tx, "order.cancel-unpaid", orderNo, time.Now().Add(15*time.Minute), payload)` 往本服务的 `delayed_task` 表写一行（项目迁移建表，`delayx.DDL` 是表结构）：订单和它的取消任务要么一起存在，要么都不存在。`app.Setup` 里每种 kind 注册一次函数 `rt.Delay.Handle("order.cancel-unpaid", func(ctx, t *delayx.Task) error {...})`；同一进程里的调度器（服务有 MySQL 且注册了 handler 时自动开，`delay.enabled: false` 关）认领到点的行（`FOR UPDATE SKIP LOCKED`，多副本分摊）并执行；只认领、统计、清理本服务 `Handle` 过的 kind——几个服务共用一张 `delayed_task` 时各管各的行（v0.70.0 起；之前会把别人的任务领走再放回，互相争抢），延迟不超过一个轮询间隔（1s）。`rt.Delay.Cancel(ctx, tx, kind, key)` 撤掉还没执行的任务（订单付了）。至少一次（执行中崩溃会重跑），所以 handler 要幂等：先重读状态（"订单还没付吗？"），没事可做就返回 nil。返回错误的 handler 按退避重试（1m、2m、4m…1h）直到 `delay.max_attempts`（5 次），然后任务标 `failed`、记 `last_error`、计入 `delay_tasks_failed`（按它告警）；`delay_tasks_overdue_seconds` 是最早到点未执行的任务晚了多久，`delay_tasks_run_total{kind,result}` 是结果计数。已完成的行保留 `delay.retention`（7 天）。部署后检查 `delay`：有任务超时两分钟未执行或已彻底失败就不通过。`devkit lint` 的 `delay` 规则拒绝服务代码里的 `time.AfterFunc` / `time.NewTimer`。周期性的工作（每晚报表）是 job（`jobx`），不是延时任务。

一次要跑几分钟的工作（导出一张几十万行的表、一轮对账）也是延时任务，注册时加选项：`rt.Delay.Handle("export.run", h.OnExportRun, delayx.Long(), delayx.Timeout(30*time.Minute))`。`Long()` 的 kind 在长任务池里跑（每副本同时 `delay.long_workers` 个，默认 1），不占轮询协程，短任务不会排在它后面；池满时多出来的任务留在 pending 排队，由有空位的副本认领。`Timeout(d)` 代替 `delay.timeout`（60s）给这个 kind 单独的时限，到时 ctx 结束，重试与否仍看 handler 返回什么（导出超时想直接算失败，就在自己的任务行上记失败后返回 nil）。所有运行中的任务每 `delay.heartbeat`（30s）刷新一次行上的 `locked_at`，三个心跳没刷新的行（进程死了）才会被重新认领，长任务不会因为跑得久被别的副本重跑。`rt.Delay.Abort(ctx, tx, kind, key)` 终止一个任务：pending 的直接取消，running 的在本进程里立刻结束 ctx、在别的副本上在下一个心跳结束，handler 用 `context.Cause(ctx) == delayx.ErrAborted` 区分终止和超时。服务停机时正在跑的任务 ctx 结束（cause 是 `delayx.ErrShutdown`），任务放回 pending、`run_at` 改为现在、不计一次尝试，新副本起来立刻接着跑；handler 分块处理、每块看 `ctx.Err()`，被打断时就不会丢太多。测试里 `rt.RunDue()` 会等长任务跑完再返回。

### 唯一号 `idx`

注单号、订单号、流水号用 `rt.ID.Next()`：53 位整数，跨服务所有副本唯一、按毫秒有序、看不出数量。选 53 位是为了它到哪都精确：JSON 数字、JavaScript 的 Number（整数到 2^53 为止）、Go 的 int64、BIGINT 列；64 位雪花过了网关必须转字串，哪里忘了就丢精度，而我们的规模用不着那几位。高 41 位是 2026-01-01 起的毫秒（够到 2095），低 12 位按 `id.instance_bits` 分给副本数和每毫秒的号数（默认 5 + 7：每服务 32 副本，每副本每毫秒 128 个、每秒 12.8 万；副本少单量大的项目设 3 + 9；以后改分配也不会和旧号冲突，高位的时间把它们分开）。实例号在 Redis 里租（`idx:<服务>:<n>`，后台续租、退出释放），副本之间不会重；没有 Redis 用 `INSTANCE_ID`；两者都没有只有本机运行会退到主机名哈希（并告警），线上 `Next` 会报 `idx.ErrNoInstance`（panic，由 Recovery 变成一次失败请求），宁可失败也不发重号。租约拿不准时也一样：Redis 80 秒没有应答，`Next` 就拒绝出号（`idx.ErrLeaseLost`），直到恢复。一个号空着却没有归还记录（服务在这个环境第一次启动，或 Redis 丢了数据），可能还有副本在用而不自知，这时启动会多等 10 秒再出第一个号；正常发布不用等。`rt.ID.NextContext(ctx)` 把原因作为 error 返回，不 panic。网关 IDL 和 RPC IDL 一样写 `i64 bet_no`。`idx.Time(id)` 是生成时刻。号不是秘密：读注单的 handler 要校验它属于登录的 uid。没人引用的行（会员、角色）继续自增；生成器给会离开系统的号用。

### 报表 `starrocksx`

`report.enabled` 把 StarRocks 的 `report` 库打开为 `rt.Report`：业务表的 CDC 副本（MySQL binlog → Canal → Redpanda → Routine Load），延迟几秒，给报表、统计、大范围的后台列表和导出用。只有报表服务开它（`devkit lint` 的 `report-only` 规则，devkit.yaml 里 `report_service`）：它是副本，任何要据此做判断的读都不走它，那些读经拥有该表的服务查 MySQL。句柄只能查：`rt.Report.Query(ctx, &rows, "SELECT status, COUNT(*) AS n FROM member WHERE tenant_id = :tenant GROUP BY status")` 扫进结构体切片（列按 `db` 标签或字段名的 snake_case 对上）或标量切片，`QueryRow` 一行（没有是 `sql.ErrNoRows`）。每条查询必须用 `:tenant` 写租户，句柄填本部署的租户，没写的拒绝执行；有 `report.timeout`（30s）和 `report.max_rows`（10000，超了分页或聚合）。source platform 读 Nacos 里 infra.yaml 的 `starrocks` 段（只读账号 `report` 的密码来自那里指明的环境变量）。StarRocks 走 MySQL 协议，所以用 MySQL 驱动，测试也用 MySQL 顶替。指标 `report_queries_total{status}`、`report_query_duration_seconds`。

### 用 `centrifugox` 推送

`centrifugo:` 段：`enabled`，`source static` 的 `api_addr`、`api_key`、`token_secret`，或 `source platform` 从 Nacos 的
`infra.yaml` 取地址、从它指名的环境变量取密钥。句柄在 `rt.Centrifugo`。

- `rt.Centrifugo.UserChannel(uid)`：一个会员的频道名（`user:<uid>`），用它、不要自己拼字串
- `rt.Centrifugo.Publish(ctx, "user:42", data)`：推给订阅了这个频道的客户端，是 trace 里的一个 span
- `rt.Centrifugo.ConnectionToken("42")`：给登录后的会员签连接 JWT（HS256，`token_ttl` 默认 24h），
  网关在登录响应里返回；Centrifugo 据此知道连接是谁，服务就能往 `user:<id>` 推。令牌永远先带 `user:<uid>`，
  再带传入的额外频道（`ConnectionToken("42", "content:"+tenant)` 让会员同时收广播）
- `rt.Centrifugo.ConnectionTokenChannels(subject, channels...)`：按明确的频道列表签令牌，不自动加 `user:`。给代理这类
  不是会员的连接用：代理与会员的数字 uid 可能重叠，用 `ConnectionToken` 会让代理订到会员的 `user:` 频道。Centrifugo
  把 subject 当用户身份用在各处（在线状态、按用户踢连接、每用户连接数），非会员的 subject 用 `agent:42` 这类不会和会员
  撞上的值，不要裸 uid：`ConnectionTokenChannels("agent:"+uid, "agent:"+uid, "agent_content:"+tenant)`
- `History(ctx, channel, n)`：取频道最近的消息（命名空间开了 history 时），测试和断线重连用

### 用 `s3x` 存文件

```yaml
s3:
  enabled: true
  source: platform      # dev / uat / prod：数据源表 kind=s3 那行（地址、两个桶、对外地址、密钥变量名）
  # source: static      # 本机：项目的一键环境 local/local.sh up --full（SeaweedFS 8333，两个桶都建好）
  # endpoint: "http://127.0.0.1:8333"
  # bucket: sportsbook-local-assets          # 私密桶：证件、凭证、导出；用 PresignGet 临时链接给出去
  # public_bucket: sportsbook-local-public   # 公开桶（谁都能读）：头像、banner、logo；直接给 URL
  # public_endpoint: "http://127.0.0.1:8333" # 浏览器能访问到的 S3 地址（默认同 endpoint）
  # public_url: ""                           # 公开桶前面有 CDN 时填它，替代 <public_endpoint>/<public_bucket>
  # prefix: ser-user    # 默认是服务名；两个桶里的 key 都在它下面
```

```go
// 私密文件（rt.S3）：只有服务和本人能看，客户端拿到的是带有效期的链接。
err  := rt.S3.Put(ctx, "kyc/42/front.jpg", file, "image/jpeg")
data, err := rt.S3.GetBytes(ctx, "kyc/42/front.jpg")                    // Get 是流式，Stat 看大小和类型，PutBytes 收 []byte
url, err  := rt.S3.PresignGet(ctx, "exports/2026-10.xlsx", 10*time.Minute)   // 客户端直接下载
url, err  := rt.S3.PresignPut(ctx, "kyc/42/front.jpg", "image/jpeg", 5*time.Minute) // 客户端直接上传，再把 key 提交上来
objs, err := rt.S3.List(ctx, "kyc/42", 100)
err  = rt.S3.Delete(ctx, "kyc/42/front.jpg")
// 公开文件（rt.S3.Public()，没配公开桶时是 nil）：浏览器直接显示的东西。
pub := rt.S3.Public()
url, err  := pub.PresignPut(ctx, "avatars/42.png", "image/png", 5*time.Minute)   // 上传链接；客户端 PUT 完把 key 提交上来
resp.AvatarUrl = pub.URL(row.AvatarKey)                                  // "http://s3.example.com/sportsbook-dev-public/ser-member/avatars/42.png"
```

一套部署两个桶，一个服务一个前缀（默认服务名，两个桶一样），服务之间碰不到彼此的文件；key 是 "avatars/42.png" 这样的路径。
**库里只存 key，不存 URL**（列名 `avatar_key`，不是 `avatar_url`）：URL 在写响应时按配置拼出来，换域名、换桶、加 CDN 不用动任何一行数据。
响应里给 `<名>_url`（公开文件用 `URL`，私密文件用 `PresignGet`），写请求里传 `<名>_key`。上传不经过网关（请求体限 1 MiB）：`PresignPut` 给客户端一个直接 PUT 的链接。
不存在返回 `s3x.ErrNotFound`。其他需求用 `rt.S3.Raw()` 拿 AWS SDK 客户端。
每次调用是一个客户端 span（`s3.<op>`）、一条 debug 日志和 `s3_requests_total{op, status}` / `s3_request_duration_seconds`；`Get` 在等待响应头和流式读取空闲时均受 `s3.timeout` 与 `ctx` 约束，`GetBytes` 约束整次下载，`List(ctx, "", limit)` 支持服务根前缀并自动翻页至 `limit`（默认 1000）。
dev 的凭证是 SeaweedFS 的 admin 身份，放在 `app-datasources`（S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY）；正式环境给业务
单独建一个只能访问这个桶的身份。

#### 分片上传、对象响应头与区间读取

```go
opts := []s3x.PutOption{
    s3x.WithCacheControl("public, max-age=31536000, immutable"),
    s3x.WithContentDisposition(`attachment; filename="video.mp4"`),
    s3x.WithMetadata(map[string]string{"owner": "42"}),
}
err := rt.S3.PutBytes(ctx, "video/42/cover.jpg", data, "image/jpeg", opts...)
// Put 和 PresignPut 接受相同的可选参数。
// 传入 PutOption 时请使用 PresignPutRequest：它会返回客户端必须发送的签名请求头。
// PresignPut 只返回 URL。
upload, err := rt.S3.PresignPutRequest(ctx, "video/42/cover.jpg", "image/jpeg", 5*time.Minute, opts...)

id, err := rt.S3.InitMultipart(ctx, "video/42/file.mp4", "video/mp4", opts...)
partURL, err := rt.S3.PresignUploadPart(ctx, "video/42/file.mp4", id, 1, 15*time.Minute)
// 客户端 PUT 分片并保存响应中的 ETag。
// 断点续传时，列出已经上传的分片。
parts, err := rt.S3.ListParts(ctx, "video/42/file.mp4", id)
obj, err := rt.S3.CompleteMultipart(ctx, "video/42/file.mp4", id, parts)
// 或者放弃未完成的上传：
err = rt.S3.AbortMultipart(ctx, "video/42/file.mp4", id)

body, info, err := rt.S3.RangeGet(ctx, "video/42/file.mp4", 0, 1023) // 包含首尾；end 为 -1 时读到末尾
```

分片编号为 1 到 10000。在 Amazon S3 上，除最后一个分片外，每个分片至少 5 MiB。
服务端要保存上传 id 以及对应的 key 和用户，在签发分片链接、列出分片、完成或放弃上传前核对这条记录。
浏览器直传时，桶的 CORS 规则要允许 PUT 并暴露 `ETag` 响应头。建议配置桶的生命周期规则，清理废弃的分片上传。
上传已不存在时，`AbortMultipart` 也返回成功。`CompleteMultipart` 返回的对象包含 key 和 ETag；大小用 `Stat` 获取。

`Get`、`RangeGet` 和 `Stat` 会返回保存的响应头和元数据。所有操作都会拒绝含有
`.` 或 `..` 路径段的 key。SeaweedFS 3.80 不会保留分片上传时设置的
`Cache-Control` 和 `Content-Disposition`；单次上传会保留。

#### CDN 签名线路

```yaml
s3:
  cdn:
    lines:
      - name: main
        base_url: https://cdn.example.com
        mode: path                 # path（默认）或 query
        secret_env: CDN_SIGNING_SECRET
        weight: 3                  # 默认 1；0 表示停用
        regions: [cn]              # 留空：所有地域
      - name: backup
        base_url: https://cdn-backup.example.com
        mode: query
        secret_env: CDN_BACKUP_SIGNING_SECRET
        backup: true
```

```go
u, err := rt.S3.SignedURL("video/42/master.m3u8", "cn", 10*time.Minute)
// u.URL, u.Line
all, err := rt.S3.SignedURLs("video/42/master.m3u8", "cn", 10*time.Minute) // 选中的线路，然后是备选线路
key, err := rt.S3.CDN().Verify(r.URL.RequestURI())                              // 源站校验：返回完整 key
```

`s3.cdn` 同时适用于 `static` 和 `platform` 两种来源。线路默认对应私密桶；公开桶前面的线路设置
`public: true`，并通过 `rt.S3.Public()` 使用。密钥（至少 16 字节）来自 `secret_env` 或 `secret`。
同一组线路必须指向同一个桶：URL 中包含服务前缀和 key。
HMAC 签名不包含主机名和基础路径。提供相同内容的主线路和备用线路可以共用密钥；提供不同内容的线路必须使用不同的密钥。

`CDN.Sign` 返回 `CDN.SignAll` 中第一个成功的 URL；某条线路无法签名时会尝试下一条可用线路。

线路优先级顺序为：指定地域主线路 → 全局主线路 → 指定地域备用线路 → 全局备用线路，
各组内按权重随机选择。设置 `force_backup: true` 时可将备用线路提升至主线路之前
（`backupSpecific → backupGlobal → primarySpecific → primaryGlobal`）。
服务端不探测 CDN 健康状态；`SignedURLs` 为客户端提供切换用的备选地址。

要使用 CDN 厂商自己的签名方式，实现 `s3x.LineSigner` 并在**调用 `kitexx.NewRuntime` 之前**
给 `cfg.S3.CDN.Factories`（`yaml:"-"`）赋值，使 `Config.Validate` 与 `Open` 在启动期即可识别自定义
`mode`（`CDNConfig.Build` 同样支持），或调用 `rt.S3.SignWith` / `s3x.NewCDNWithConfig`。
运行期可通过 `rt.S3.SetCDN` 与 `rt.S3.SetCDNs(privateCDN, publicCDN)` 原子热更新私有桶及公开桶的 CDN 线路。

路径签名 URL 的格式是
`<base_url>/_signed/<expires>.<depth>.<hmac>/<prefix>/<directory>/<file>`。
它授权对象所在的目录，因此相对路径的 HLS 子清单和分片会继承令牌。
`s3x.WithDirectory("video/42")` 可以指定上级目录。路径签名不会授权整个服务前缀；
直接位于服务前缀下的对象请使用 Query 签名。Query 签名的 URL 只授权一个对象。

CDN 边缘或源站必须先校验签名再返回内容，边缘回源时要去掉 `/_signed/<token>`。
`s3x.VerifyPathSignature` 和 `s3x.VerifyQuerySignature` 使用 `s3x.HMACConfig` 校验。
HMAC-SHA256 的输入依次为 `devkit-s3x-v1`、模式（`path` 或 `query`）、服务前缀、授权范围、过期时间，
每一项编码为 `<字节长度>:<值>`；路径签名的授权范围是不带末尾斜杠的完整目录，Query 签名的授权范围是完整对象 key，
过期时间是 Unix 秒。校验会拒绝不属于签名的 Query 参数。路径签名默认拒绝所有 Query 参数；
`s3x.HMACConfig.AllowedPathQuery` 可列出允许的无害参数名。CDN 必须在返回缓存的私密内容之前校验令牌。
要使用 CDN 厂商自己的签名方式，实现 `s3x.LineSigner` 并调用 `rt.S3.SignWith`，或者构建 `s3x.NewCDN`。

### 用 `httpx` 调外部接口

```yaml
providers:
  odds-feed:
    base_url: "https://api.vendor.com"
    timeout: 3s                       # 单次尝试；默认 5s
    retries: 2                        # 默认 2；只对 GET/HEAD/OPTIONS/PUT/DELETE，且只在网络错误、429、5xx 时
    headers:
      X-Api-Key: "${ODDS_FEED_API_KEY}"   # 密钥在环境变量里，不在文件里
```

```go
odds := rt.Provider("odds-feed")        // 在 app.Setup 里取；配置里没有这个名字会在这里 panic
var out OddsResp
err := odds.GetJSON(ctx, "/v1/odds?match=123", &out)
err  = odds.PostJSON(ctx, "/v1/payout", req, &resp)   // POST 框架绝不重试
odds.R().SetContext(ctx).SetQueryParam(...)           // 其他需求：它就是一个 *resty.Client
```

认证也是配置，写在 provider 的 `auth:` 下：

```yaml
    auth: {type: bearer, token: "${ODDS_FEED_TOKEN}"}
    auth: {type: basic, username: "${PAY_USER}", password: "${PAY_PASS}"}
    auth: {type: oauth2, token_url: "https://id.vendor.com/token", client_id: "${PAY_CLIENT_ID}", client_secret: "${PAY_CLIENT_SECRET}"}
    auth: {type: hmac-sha256, secret: "${PAY_HMAC_SECRET}", header: X-Signature, payload: "{method}\n{path}\n{timestamp}\n{body}"}
    auth: {type: custom}        # 厂商私有算法：对接代码设一个 Signer
```

oauth2 是 client credentials 流程，token 缓存并在过期前刷新。hmac-sha256 对一个模板（{method} {path} {query} {timestamp} {body}）
签名，时间戳放在 `timestamp_header`（默认 X-Timestamp），`encoding` 为 hex 或 base64。都不合适的厂商用 `type: custom`，在 app.Setup 里
`rt.Provider("pay").UseSigner(paysig.Sign)`，`Sign(req *http.Request, body []byte) error` 是对接代码包里的一个普通函数，
只负责按厂商算法设请求头；每次尝试都会调用，body 已经替它读好。所有密钥都来自环境变量：部署把 `provider-secrets` 这个 Secret
注入每个服务，一个密钥一个变量，命名 `<厂商>_<字段>`（ODDS_FEED_API_KEY）；对接同事说需要哪些名字，运维填值。

每次调用下面有两道保护，裸用 `R()` 也一样。`max_concurrent`（默认 64）限制对一个 provider 同时在途的调用数，多出来的在自己的
超时内排队。熔断器在连续 `breaker_failures` 次失败（网络错误、429、5xx；默认 5）后打开，`breaker_open_for`（默认 30s）内
所有调用立刻以 `httpx.ErrCircuitOpen` 失败而不是等满超时；然后放一个探测请求过去，成功就恢复。状态变化有日志，
`http_client_breaker_state` / `http_client_rejected_total` 可以看。连接池每个 host 保留 100 条空闲连接
（Go 默认 2 条，高频拉取的供应商几乎每次都要重新 TLS 握手）。

一次调用最坏耗时是 (retries + 1) 次尝试、每次最多 `timeout`、加上中间的等待，默认值下约 16s；等不起的 handler 给 ctx 加
deadline。`debug: true` 把每次请求响应连头和 body 打到日志，只在本机（APP_ENV local）生效；部署环境忽略并告警。
`deny_private_hosts: true`（v0.80.0，默认关）在拨号时拒绝解析到回环、私网（含 100.64/10）、链路本地（含云元数据地址）、组播、
未指定地址的连接（`httpx.ErrPrivateHost`，什么都没发出去）：请求地址来自数据的厂商（支付渠道在后台填的网关地址、场馆的 api_url）要打开，
否则能改地址的人就能让本服务带着签名去请求集群里任何它够得着的东西。判断的是 DNS 解析后的地址，域名指向内网同样拒绝；开启后该 provider 自动禁用环境变量代理
（`HTTP_PROXY` / `HTTPS_PROXY`），直接解析并校验目标主机。`max_response_bytes` 默认限制缓冲响应体 10 MiB（负数不限，超限返回 `httpx.ErrResponseTooLarge`）；非 `GET`/`HEAD` 请求不跟随重定向，`GET`/`HEAD` 在跨主机或 `https -> http` 时自动剥离凭据与静态头，`auth:` 只对 provider 自身的 `scheme + host` 签名，默认关闭 CookieJar，裸用 `R()` 时可调 `c.Redact(err)` 对错误中的 URL 查询参数与登记密钥打码。

每次调用都带 trace（client span `GET odds-feed /v1/odds`，请求头里有 W3C traceparent），写一条带 trace_id 的日志
（provider、方法、不含查询串的路径、状态码、耗时、第几次尝试；绝不记头和 body；错误文本里 URL 查询参数的值一律打成 `***`，因为厂商的 key 常放在那里，返回给调用方的错误也已打码；厂商要求放在 URL 其他位置的密钥用 `c.Secret(token)` 登记一次，日志、错误、span 里的 URL 一并打码），并计数
`http_client_requests_total{provider, http_method, status}` / `http_client_duration_seconds`。
非 2xx 的响应是 `*httpx.StatusError`，带状态码和 body 的前几百字节。业务 namespace 不能出网，所以有 `providers:` 的服务
必须部署到 `-provider` namespace：`NewRuntime` 读 `POD_NAMESPACE`，放错了拒绝启动并告诉你搬到哪。

### 用 `webhookx` 收回调

另一个方向：厂商调我们。规则写在 provider 的 `callback:` 下，handler 是一个函数，路由在 provider namespace 里某个 Hertz 服务的
`app.Setup` 注册（回调路径是厂商定的，不进 IDL）：

```yaml
providers:
  payment-x:
    base_url: "https://pay.vendor.com"
    callback:
      verify: {type: hmac-sha256, secret: "${PAYMENT_X_CALLBACK_SECRET}", header: X-Signature, payload: "{timestamp}.{body}", timestamp_header: X-Timestamp, max_skew: 5m}
      allow_cidrs: ["203.0.113.0/24"]          # 可选，厂商公布的来源地址
      event_id: {json: "data.id"}               # 或 {header: X-Event-Id}；重复投递靠它变成空操作
      dedupe_ttl: 168h                          # 默认 7 天
      archive_topic: callbacks.payment-x        # 默认值；"-" 关闭留档
```

```go
webhookx.Handle(rt, h, "payment-x", "/callbacks/payment-x/paid", func(ctx context.Context, ev *webhookx.Event) error {
	var n PaidNotice
	if err := ev.Decode(&n); err != nil { return err }
	return wallet.Credit(ctx, n.OrderID, n.Amount)   // 按订单号幂等
}, webhookx.WithReply(200, "application/json", `{"code":"SUCCESS"}`))
```

在 Kitex 服务（对接厂商的那个服务）上，收回调的 HTTP 监听由框架提供：配置 `callbacks: {enabled: true, addr: 8081}`，
`app.Setup` 里 `webhookx.Server(rt)` 返回引擎（trace、指标、请求日志、panic 恢复都已装好），`rt.Run` 在起 RPC 服务器之前
把它起来、退出时一起停。部署只把这个端口的 `/callbacks/` 开给公网。要设 `callbacks.max_body_bytes`（v0.82.0）：监听读取的最大请求体，
对监听上所有路由生效（包括直接挂在引擎上的路由）；更大的请求在读请求体之前回 413（不进路由，没有请求日志，也不计入
`callbacks_received_total`）。Hertz 按 Content-Length 一次分配整块缓冲、读完才进路由，所以厂商的 `callback.max_body` 是在内存已经
占用之后才检查的，只有监听级上限能把大请求体挡在外面。不设时和以前一样读到 Hertz 的 4 MiB，并在启动时打一条 Warn（默认不收紧，
因为框架不知道服务自己挂的路由最大会收到多大的合法报文）。某个厂商的 `callback.max_body` 大于 `callbacks.max_body_bytes` 时启动报错。
`callbacks.read_timeout`（默认 Hertz 的 3 分钟）是一次读等不到数据的最长时间：能断开「发了头不发体」的连接，管不住一点一点慢慢发的请求体。

```go
cb := webhookx.Server(rt)
webhookx.Handle(rt, cb, "payment-x", "/callbacks/payment-x/paid", callbacks.OnPaid)
```

监听按服务的 `client:` 段（`trusted_proxies`、`edges`）判断回调从哪来，和网关是同一条规则。`webhookx.UseClientRule(h, cfg.Client)`
（v0.82.0）就是这条规则，`Server` 自己也是用它装的。在自己的引擎上挂回调路由的测试（`server.New()` + `ut.PerformRequest`）要在
`Handle` 之前调它：不调的话测的是 Hertz 的默认规则——信 `X-Forwarded-For` 最左一项，而那一项是调用方自己能写的，生产会拒掉的
来源白名单在测试里会通过。

```go
h := server.New(server.WithDisablePrintRoute(true))
if err := webhookx.UseClientRule(h, cfg.Client); err != nil { t.Fatal(err) }   // 传 conf 文件自己的 client: 段
webhookx.Handle(rt, h, "payment-x", "/callbacks/payment-x/paid", callbacks.OnPaid)
```

每个回调依次经过：来源地址对照 `allow_cidrs`（403）、body 上限（413，默认 1 MiB）、验签（401；`verify.type` 为 hmac-sha256
对带时间戳窗口的模板签名、basic，或 `custom` 配 `webhookx.WithVerifier(fn)` 走厂商算法——fn 拿到的 `Event` 带 `ClientIP`，
是监听按可信代理规则算出的来源地址，和 `allow_cidrs` 判的同一个值，给「允许的来源是后台数据而不是配置」的厂商核白名单用，v0.80.0；fn 判断不了（它依据的数据此刻读不到）时返回 `webhookx.ErrUnavailable`
（原样或用 `%w` 包一层）：回 503 让厂商重试，计入 `verify_unavailable` 而不是 `bad_signature`，请求不留档、不进 handler，v0.82.0；
fn 的其它错误仍是表示「不是这家厂商」的 401）、原始请求复制到 Kafka 留档主题
（`Authorization`、`Proxy-Authorization`、`Cookie`、`Set-Cookie` 自动脱敏；留档失败回 500 让厂商重试，没留住的绝不处理）、事件 id（保留完整 64 位整数 JSON id）用短租约两段式去重（处理途中的并发重投回 503 让对方稍后重试，已完成则直接应答不跑 handler）、然后是 handler：
返回 nil 就按路由的应答回（默认 200 "ok"，可 `WithReply`），返回 error 或 panic 回 500 并忘掉这个事件 id，厂商重试时会再跑。
每个回调一条带 provider 和 event_id 的日志，指标 `callbacks_received_total{provider, http_route, result}`——路由注册时各个 result 的
序列就以 0 存在（v0.82.0），按 `increase(...{result="bad_signature"})` 告警时第一次被拒也看得到。
handler 仍要幂等：厂商可能用两个 id 发同一件事。

### 服务之间的调用：超时、重试、熔断

`ClientOptions` 给本服务对其他服务的每次调用加上保护，默认值就是集群里该有的，`rpc_client:` 段只用来改它们：
单次调用 3s 超时（`timeout`）、建连 1s（`connect_timeout`）、重试 1 次（`retries`）但只在请求根本没发出去时
（没有实例、没有连接；超时或 handler 的错误不重试，因为那次可能已经执行了）、按被调服务和方法熔断（`breaker: false` 关闭）：
至少 200 次调用里错误超过一半就立刻以 `kerrors.ErrCircuitBreak` 失败，直到下游恢复。写操作要重试的话由调用方自己带同一个
request_id 再调，幂等中间件会回放结果；以业务码作答的调用（1002 处理中、5003 忙……）也可以带同一个 request_id 再调，
被调方已经丢掉了这个 id（v0.74.0 起客户端中间件不再把这种重试当成「同一请求调了两次」拒掉）。

熔断器每个客户端一份（v0.74.0 起）：同一份 `ClientOptions` 交给几个客户端（网关的 deps）时，每个客户端在建出来时拿到自己的
熔断器。以前全进程共用一份，而 Kitex 在客户端 `Close` 或被回收（终结器）时会关掉它的熔断器：其他还在用的客户端的熔断窗口从此
不再滚动，反复建客户端又丢掉（handler 测试里每次 `app.Setup`、部署后检查）时还是一处数据竞争（`go test -race` 报）。

### 按调用方放行（`callers:`）

动钱、持密钥的服务只让该调它的服务调它：`callers.rules` 每条列出一组方法和允许的调用方服务名（Kitex 客户端在 TTHeader 里带的服务名，就是请求日志里的 `from`）。写进规则的方法只接受列出的服务和本服务自己（部署后检查用自己的客户端），没带名字的调用在这些方法上被拒。没写进任何规则的方法按 `callers.default`（没写时取环境变量 `CALLERS_DEFAULT`）：`allow`（默认）谁都能调，`log` 放行但计数（`reason="caller_unlisted_log"`）并记 WARN，`deny` 只放本服务自己（`reason="caller_unlisted"`）。`methods: ["*"]` 覆盖全部方法，`allow: ["*"]` 放行任何调用方；只有本服务自己调的方法写 `allow: [<本服务名>]`。`devkit lint` 的 callers-coverage 要求 IDL 里每个方法都写进每份 conf 的规则。被拒回业务码 1007（`kitexx.CodeForbidden`），日志一条 WARN，指标 `rpc_server_rejected_total{rpc_method,reason="caller"}`。中间件排在请求日志之后、参数校验之前。

```yaml
callers:
  rules:
    - methods: [DebitBet, CreditSettle, ReverseBet]
      allow: [ser-bet]
    - methods: [ManualAdjust, ReviewApproval, ClearVenueBonus]
      allow: [ser-admin-api]
```

### RPC 服务过载保护（`limits:`）

Kitex 服务的一个实例拒绝超出能力的请求，让过载变成快速的"忙"而不是一堆慢请求：同时处理不超过 `limits.max_in_flight`（默认 1000），每秒不超过 `limits.max_qps`（默认关，服务知道自己容量后再开；按 100ms 窗口计）, 连接不超过 `limits.max_connections`（10000）。被拒的请求不执行，回业务码 5003（`kitexx.CodeBusy`），网关像别的码一样透传，调用方稍后重试；指标 `rpc_server_rejected_total{rpc_method,reason}`，日志每分钟一条 WARN。Kitex 自带的限流器只用来限连接：限 QPS 时它直接断连接，客户端分不出是过载还是崩了（`devkit lint` 拦 `server.WithLimit`）。中间件排在链的最前面，拒绝一次不花别的代价。

### 网关防护（`guard:`）

API 服务在 handler 之前就拒绝一些请求，不配置也有默认值：请求体超过 `guard.max_body_bytes`（1 MiB）回 413、code 1001——个别要收大批量的接口在 IDL 方法注释里写 `// @maxbody 384k`（apidoc 写成 x-max-body，单位 k / m 或字节）单独放大，其余接口仍按 `guard.max_body_bytes`；服务器读请求体之前按其中最大的那个拒（`hertzx.SetSpec` 在启动前把服务器级上限抬到最大的 @maxbody），所以默认值可以定得很小；每个请求通过 ctx 带 `guard.timeout`（10s）的截止时间，它发起的 RPC 调用到时放弃，到时还没产生响应的回 504、code 1010；一个客户端 IP 对本服务每个窗口最多 `guard.rate.per_ip` 个请求（默认 "600/m"，也可 "20/s"、"5000/h"、"off"），IDL 里标了 `// @limit 10/m` 的接口（apidoc 写成 x-rate-limit）再按 IP 单独限一次——登录、注册、改密码、验证码这些接口 `devkit lint` 的 `limit` 规则要求必须标。超限回 429、code 1008、带 Retry-After。有 Redis 时按固定窗口在 Redis 里计数（副本共用），没有就在内存里。限流故意放在登录校验之前，猜密码也受限；`/ping`、`/docs` 不限。指标 `http_requests_rejected_total{reason}`（rate_limit、timeout）。在代理后面客户端 IP 只采信可信代理转发的（见下节 `client.trusted_proxies`）。

### 客户端设备与 IP（`client:`）

请求的客户端是什么，是调用方的属性而不是某个操作的参数，所以走请求头和 context，不进请求体：`hertzx.Client`（`New` 装上，排在限流之后）从 `c.ClientIP()` 取 IP：连接方不是可信代理就用连接地址；是可信代理就从 `X-Forwarded-For` 右往左取第一个不是可信代理的地址，客户端自己带的转发头只会出现在左边，伪造无效；不读 `X-Real-IP`。可信代理 = 内网（10/8、172.16/12、192.168/16、fc00::/7）与本机，加 `client.trusted_proxies` 列的网段：服务前面有 CDN（如 Cloudflare）时把它的网段列上，否则取到的是 CDN 节点地址。hertz 默认信任一切、取最左边的值，经 Cloudflare 填办公室 IP 就能冒充（2026-10-21 实测，v0.61.0 改）。webhookx 的回调监听用同一个规则，从 `X-Device-Type` 取设备类型、`X-Device-Id` 取设备号，写成 metainfo 持久值（`CLIENT_IP`、`DEVICE`、`DEVICE_ID`），和 uid 一样跨每一跳 RPC。网关和 RPC 服务的任何 handler 用 `kitexx.ClientIP(ctx)`、`kitexx.Device(ctx)`、`kitexx.DeviceID(ctx)`（或 `kitexx.ClientOf(ctx)`）读；请求体里不许再有 IP 或设备字段。

服务前面有 CDN 时不要再靠 `trusted_proxies` 列 CDN 网段，用 `client.edges`（v0.77.0；头名自 v0.77.1 起是 `X-CDN-*`：CloudFront 不许回源自定义头叫 `X-Edge-*`、`X-Amz-*`、`X-Real-Ip`，`EdgeSet` 启动时也拒绝这类名字）。部署后检查的 Job 在集群内直连网关、前面没有 CDN，所以它自己带第一家 CDN 的密钥进来（v0.77.2，`EdgeSet.SelfHeaders`，`NewRuntime` 设成 `verifyx` 的默认头），否则 `required` 会把它的业务检查拒成 403 / 1011：每家 CDN（边缘）回源时用「设置」语义写两个请求头——密钥头 `X-CDN-Key`（值是只有它和我们知道的密钥，从环境变量来）和客户端 IP 头 `X-CDN-Client-IP`（值是它接受连接的地址；头名可在 `key_header` / `ip_header` 改，某家 CDN 写不了我们命名的头就在它自己那条里写 `ip_header`，如 CloudFront 的 `CloudFront-Viewer-Address`，`ip:port` 形式也接受）。密钥对上哪家，客户端 IP 就从那家写的 IP 头取，连接从哪来完全不参与；对不上密钥的请求仍按上一段的连接规则判定，同样伪造不了。来源 IP 从此不决定可信与否，几家 CDN、多少域名都不用维护网段。`client.edges.required: true`（正式服必开）时没有任何 CDN 担保的业务请求回 HTTP 403、code 1011「请求未经平台入口」，密钥对而 IP 头缺失、重复或不是地址的也拒：IP 驱动地区限制，错的 IP 比停服更糟，CDN 配置丢了回源头要立刻报错而不是悄悄变成节点地址；`/ping`、`/docs` 不拒；本机和 api-tester 这类不经 CDN 的地方不开。每家可列 `keys` 两把（新的在前）做轮换，空值忽略，所以上一把的环境变量平时可以不设；密钥至少 16 字节、不许两家共用。可选 `peer_cidrs` 写这家 CDN 公布的回源网段：**不是条件**，密钥对但连接（按连接规则算出的那一跳）不在网段里照常放行，只计数 `http_edge_requests_total{edge,result="peer_outside"}` 并打 WARN，密钥泄露或网段过期靠它发现而不会断流。中间件 `hertzx.Edge` 在请求日志之后、限流之前（拒绝也有记录，经 CDN 的请求按真实地址限流），把密钥头删掉再往下走（handler、回调归档、日志都看不到），请求日志多一个 `edge` 字段，`kitexx.Edge(ctx)` / `ClientOf(ctx).Edge` 在每一跳都能读到是哪家 CDN。指标 `http_edge_requests_total{edge,result}`，result 为 ok、peer_outside、bad_ip、bad_key、none；拒绝计入 `http_requests_rejected_total{reason="not_via_edge"}`。接一家新 CDN 的验收（dev 上逐家跑）：客户端带伪造的两个头、重复头、大小写变体经它回源后到源站只剩它写的那一个；经它访问判定返回的是探针自己的出口地址（v4、v6 各一次）；直连源站不带密钥在 required 下被拒；删掉它的回源头配置一分钟内告警；轮换一次密钥探测不中断。链式 CDN（高防在前）只有最外层写头、内层透传。

```yaml
client:
  device:
    required: true                               # 没带合法 X-Device-Type 的请求回 code 1001
    types: [PC, H5, Android, iOS, Telegram]      # 允许的取值，匹配不分大小写，存的是这里的写法
```

没配 `types` 就完全不读这个头（后台网关）；配了，值不在列表里的不管是否 required 都回 1001（`X-Device-Type: 不合要求`），`required` 时没带也回 1001（`X-Device-Type: 必填`）。`/ping`、`/docs`、`/openapi.*` 永远不拒。`X-Device-Id` 可选，1 到 128 位 `[A-Za-z0-9._:-]`，别的拒绝。请求日志和这次请求的每条 RPC 记录都带 `device`。`ServeDocs` 把这两个头写进对外提供的 OpenAPI 文档（一个参数组件，每个接口引用，取值是 enum），前端生成器看得到；`/docs` 页默认带第一个取值。测试：网关测试用 `testx.Device("iOS")` / `testx.DeviceID(id)` 两个请求头，RPC handler 测试用 `kitexx.WithClient(ctx, kitexx.Client{Device: "iOS", IP: ...})` 扮演某个设备的请求；部署后检查把 `X-Device-Type` 放进 `verifyx.Gateway.Headers`。

### 接口文档（`cmd/apidoc`、`hertzx.ServeDocs`）

API 服务的文档从 IDL 生成。`make gen` 对服务的 IDL 目录跑 `go run github.com/devkit-infra/devkit-common/cmd/apidoc -dir <idl>/<服务>/`：
目录里每个声明了 `service` 的文件（一个领域一个）先给没写注解的结构体字段补上 `api.body`（我们的约定是 POST + JSON），再用 thriftgo 加
CloudWeGo 的 `thrift-gen-http-swagger` 插件生成，然后合并（schema 名加 `<namespace>.` 前缀，两个领域都有 `ListReq` 不会撞；同一条路由出现在两个文件里报错），
写到 `cmd/<服务>/openapi.yaml`，`main.go` 把它嵌进二进制。`-idl <文件>` 仍可只生成一个文件。开了 `docs.enabled`，服务就提供 `/openapi.yaml`、`/openapi.json` 和
`/docs`（Scalar 文档页，"Send request" 直接打本服务）。
字段的说明来自 IDL 字段注释：行尾的 `// ...`，没有就取紧贴在字段上方的 `//` 行；结构体类型的字段（`common.Money`、`common.PageInfo`、`list<Item>`）插件不带注释，apidoc 把 `$ref` 包进 `allOf` 后补上。没写注释的字段在文档里就没有说明，客户端看得到的字段都要写。结构体先在本网关目录里找、再到整个 IDL 仓库（common/）里找，别的网关用了同名 namespace 和结构体不会影响本网关的 `required`。

方法的 IDL 返回类型就是数据结构体；apidoc 给每个响应包上网关要加的 `{code, msg, data}` 壳（见下一节），返回 `common.Empty` 的方法合成一个 200，
响应结构体里没写 `optional` 的字段标成 `required`（Go 一定会序列化它们）；请求结构体（从 requestBody 能引用到的 schema）只把网关真会拒绝缺失的字段标成 `required`：thrift 写了 `required` 的，或 `api.vd` 规则不接受零值的（apidoc 用 `$` 取空值把表达式算一遍，如 `len($)>0`、`$>=1 && $<=2`；`len($)<=64`、`$>=0` 这类接受零值的不算），其余请求字段标 `nullable: true`，因为 Hertz 把缺失和 null 都绑定成零值、当作没传；读不懂的表达式按 required 处理并在 stderr 提示。请求和响应共用的结构体（如 `common.Money` 既在筛选条件里又在余额里）拆成两份：请求侧引用 `<名>Request` 副本（带 nullable），原 schema 只服务响应、required 按 Go 一定会序列化的字段写，这样前端生成器不会因为某个请求可以不传金额就把所有响应里的金额都当成可空。文档的 info.description 末尾会附上这条约定，让按文档验收的人看得到。`// @limit` 写成 `x-rate-limit`，`// @maxbody` 写成 `x-max-body`，`// @sensitive` 写成 `x-sensitive`（响应含明文个人信息的接口：审计只记请求不记响应），`idl/errors/*.thrift` 的码表写成 `x-error-codes`（code、name、message、domain）给前端生成器。
IDL 里方法和字段的注释就是文档说明：方法注释的第一句是接口标题，其余是说明。`// @docs` 行（`// @docs title: ...`、`// @docs description: ...`、`// @docs tag member: 会员`）
放在一个没有 `service` 的文件里，约定叫 `docs.thrift`；`@public`、`@perm`、`@audit`、`@limit` 从全部文件读。接口按路径第二段 `/v1/<领域>/...` 分组，`/ping` 归到"系统"。一个领域的接口多了可以再分一层：方法注释里加一行 `// @docs group: <名字>`，这个方法就归到「<领域> › <名字>」下（文档里是领域标签的子标签 `<领域>/<名字>`，带 `parent` 和 `x-displayName`），组按领域文件里第一次出现的顺序排，没写的方法仍直接挂在领域下；左栏里领域是一个可展开收起的目录、组缩进在里面（一个领域的方法全部分了组时 Scalar 原本把领域画成固定标题、组和别的领域平级，`hertzx` 在下发 `/docs/scalar.js` 时去掉了那一句，内嵌文件本身不改；页面按内容哈希带 `?v=` 请求它，换版本不受浏览器和 CDN 一天缓存的影响）；页面打开时左栏全部收起（含第一个领域），直达某个接口的链接仍会展开它所在的领域和组；路径、类型都不变，`PermissionPoints` 的 Tag 仍是领域。
local 和 dev 开，生产关。

#### 按网关和受众过滤导出

为每个网关方法标记可以获得其契约的客户端，并列出该方法返回的错误码：

```thrift
service OrderService {
    // Create an order.
    // @audience web, mobile
    // @errors OrderStateInvalid, 1001
    Order Create(1: CreateReq req) (api.post="/v1/order/create")
}
```

```sh
apidoc -idl-root ../idl -gateway ser-api -audience web -out web.yaml
apidoc -dir ../idl/ser-api -client mobile -out mobile.yaml
apidoc -idl-root ../idl -export-dir output/openapi -format json
```

`-client` 是 `-audience` 的别名；`// @client` 是 `// @audience` 的别名。
`// @audience *` 表示所有受众都包含该方法。没有标记受众的方法不会出现在任何按受众导出的文档中。
只指定 `-gateway` 时，导出该网关的全部接口。

`-export-dir` 向空目录写入 `<dir>/<gateway>/<audience>/openapi.yaml`
（使用 `-format json` 时为 `openapi.json`）。未指定 `-gateway` 时，会在 `-idl-root` 下查找网关；
未指定 `-audience` 时，会导出所有已声明的受众。用逗号分隔 `-gateway` 和 `-audience` 可选择多个。

过滤时会先移除指向未导出接口的响应链接（包括对可复用链接的引用），
然后只保留所导出接口能够引用到的组件、标签和安全方案。
只包含这些接口通过 `// @errors` 声明的错误码，框架错误码也是如此。
未知错误码或无法解析的引用会导致导出失败。此过滤控制导出的文档；网关仍在运行时执行鉴权。

### 响应壳与分页（`hertzx.OK`、`pagex`）

网关方法的 IDL 返回类型就是数据结构体（没有数据用 `common.Empty`）；handler 以 `hertzx.OK(c, &data)`（`hertzx.OK(c, &common.Empty{})` 回没有 `data` 的壳）
或 `hertzx.Fail(ctx, c, err)` 结束：`kerrors.BizStatusError` 变成它的 code 和 msg，其他错误连 trace 记日志并回 5001。网关自己定的码用 `hertzx.FailCode(c, code, msg)`；
`hertzx.CodeOf(ctx, err) (int32, string)` 是 `Fail` 用的那套映射，给只想拿码、不想在这里应答的 handler。`{code, msg, data}` 的壳只在这里加一次，IDL 里不写，
`devkit lint` 的 `no-envelope`、`envelope-write` 守着。业务失败 HTTP 是 200、前端看 code；例外是框架中间件自己带状态回的码：`Fail` / `FailCode` 回 1004、1005 时 HTTP 是 401，1007 时是 403，
和 `RequireLogin` / `RequirePermission` 的回法一样（callers.rules 拒绝、`CheckMemberUID`、`RequireRealm` 透传上来的 1007 也是 403）（RPC 透传上来的也是，如 ser-auth 的 Refresh 在会话被吊销后回的 1005），1005 带 `data.reason`：取服务放在错误 extra 里的 `reason`
（`kerrors.NewBizStatusErrorWithExtra(code, errcode.Message(code), map[string]string{"reason": authx.RevokeReason(err)})`），没给就是空串。

列表请求带 `common.PageReq {page, page_size}`，响应在 `items` 旁边带 `common.PageInfo {page, page_size, total}`（`idl/common/common.thrift`）；
`page, size, offset := pagex.Normalize(req.Page)` 统一默认值（第 1 页、每页 20、最多 100），默认值只在这一处。lint 规则 `paging` 拦裸的 `page` / `page_size` / `total` 字段。

### 错误码与消息（`cmd/errgen`）

码只在 IDL 仓库声明一次：`idl/errors/<领域>.thrift`（`namespace go errcode`，每个 `const i32 名字 = 码` 上一行一句说明）。`make gen` 先用 thriftgo 把它们编成
`kitex_gen/errcode`，再跑 `go run github.com/devkit-infra/devkit-common/cmd/errgen -dir <idl>/errors -out kitex_gen/errcode`，生成 `zz_messages.go`：
`Message(code) string`、`Err(code) error`、`Errf(code, detail string) error`（消息是那句说明，Errf 把 detail 用冒号接在后面的 `BizStatusError`；不是 printf 风格，细节自己拼好）。
服务写 `return nil, errcode.Err(errcode.MemberNotFound)`，不写消息字符串（lint 规则 `error-msg`）；网关的 `Fail` 把它变成壳，前端从 `x-error-codes` 显示同一句话。

### 金额 `moneyx`

金额是货币主单位的十进制小数加 ISO 4217 货币码：`moneyx.MustParse("12.34", "USD")`。不是"分"的整数——钱在系统每个边界上都是小数（厂商回调、支付、玩家、流水、报表），整数要在每个边界换算一次、每次都得知道货币小数位；也不是浮点——浮点存不下 0.1。运算交给 shopspring/decimal（唯一依赖），`moneyx` 补货币、货币小数位（USD 2、JPY 0、KWD 3、BTC 8；`RegisterCurrency` 可加）、舍入策略和 IDL / JSON / GORM 的形状。完整理由见包注释。

IDL 侧是 `common.Money {string amount, string currency}`（项目的 `idl/common/common.thrift`）：`m, err := moneyx.Of(req.Stake)` 转进来并拒绝超出货币小数位的输入；`a, c := m.Parts()` 回去。JSON 是 `{"amount":"12.34","currency":"USD"}`，字符串，JavaScript 不会碰到浮点。比例（赔率、费率、汇率）是 `common.Decimal`，字符串，Go 里是 `decimal.Decimal`。

`Add`、`Sub`、`Cmp`、`Equal`（别用 `==`，decimal 的 `==` 比的是内部结构）精确且要求同货币。小数只在一处出现：`m.Mul(rate, mode)` 按指定 `Rounding` 舍入一次到货币小数位（`RoundHalfUp`、派彩用 `RoundDown`、手续费用 `RoundUp`、`RoundHalfEven`）；多步公式中间用 `m.Amount` 走小数，最后 `FromDecimal(d, 货币, mode)` 回来一次。`Split(n)`、`Allocate(70, 20, 10)` 分出加起来正好的几份（尾差仅在正权重份额间按最大余数法分配；零值 `Money{}` 与 JSON `null` 可无损反序列化；币种须匹配 `^[A-Z0-9]{3,8}$`，整数部分限 16 位以契合 `DECIMAL(24,8)`，存 `USDT` 等 4–8 位币种时把 GORM 默认的 `CHAR(3)` 覆盖为 `VARCHAR(8)`）。GORM 存两列：嵌入并加前缀 `Balance moneyx.Money \`gorm:"embedded;embeddedPrefix:balance_"\``，迁移里 `balance_amount DECIMAL(24,8)`、`balance_currency CHAR(3)`。`devkit lint`（`money-type`、`rate-type`、`no-float-money`）拒绝金额和比例字段的其他类型。

### 版本号

每条日志和 span 带的 `version`：配置里的 `log.version`，否则环境变量 `APP_VERSION`（部署把镜像 tag 注进来），否则编译进二进制的 git 提交号（构建时工作区有改动会带 `-dirty`，CI 的 `go mod tidy` 可能导致；用环境变量就不会）。

### 用 `authx` 管登录态

```yaml
auth:
  enabled: true
  issuer: shop                               # 必填：认证服务、网关和 RPC 服务使用同一个值
  private_key: "${AUTH_JWT_PRIVATE_KEY}"     # 只有认证服务：Ed25519 种子（base64），用它签 EdDSA 令牌
  public_keys: ["${AUTH_JWT_PUBLIC_KEY}"]    # 网关：验签用的公钥（不保密），轮换时列两个
  # secret: "${AUTH_JWT_SECRET}"             # 旧的 HS256 共用密钥：只在迁移期间填，填了才签 / 认 HS256
  realm: member                  # 网关填：服务哪类主体（member | admin | agent，或项目自己的领域名，小写字母数字下划线）
  access_ttl: 15m
  refresh_ttl: 720h
  single_session: true           # 新登录顶掉旧会话
```

访问令牌用 Ed25519 签名（EdDSA，头里带 `kid`）：私钥只在认证服务里，网关只有公钥，所以攻破任何一个网关都签不出令牌。
`go run github.com/devkit-infra/devkit-common/cmd/authkey@latest` 生成一对。旧的 HS256 共用密钥（`secret`）只为迁移保留：网关同时配着它和
公钥时两种都认，等最后一个 HS256 令牌过期（access_ttl）就从所有服务拿掉；刷新令牌不是 JWT，切换不用大家重新登录。

**必填的身份配置（devkit-common v0.86.0）**：用户令牌没有默认签发方。`auth.enabled` 为 true 时必须设置 `auth.issuer`；
`identity.mode` 为 `log` 或 `enforce` 时必须设置 `identity.issuer`。认证服务、网关和 RPC 服务使用同一个值。
留空时取 `AUTH_JWT_ISSUER`。配置值和环境变量中的签发方都会去除首尾空白。`service_identity.mode` 为 `log` 或 `enforce` 时必须设置 `service_identity.dir` 和
`service_identity.audience`；留空时分别取 `SERVICE_IDENTITY_DIR` 和 `SERVICE_IDENTITY_AUDIENCE`。
显式配置优先于这些环境变量。未开启的功能不需要这些值。集群签发方 `service_identity.issuer` 保留 Kubernetes 默认值。

升级到 v0.86.0 之前，请在每个环境的配置或部署环境中设置这些值。只通过 `IDENTITY_CHECK` 或 `SERVICE_IDENTITY`
开启检查的部署也一样：缺少必填值时 `kitexx.NewRuntime` 会启动失败。
发送服务令牌的调用方需要设置 `service_identity.dir`（或 `SERVICE_IDENTITY_DIR`），即使它自身的服务身份检查是关闭的；
没有目录时不会发送令牌。若要继续使用现有令牌和挂载，请显式配置以前的值（`sportsbook`、
`sportsbook-rpc`、`/var/run/secrets/sportsbook`）。更改签发方会使之前签发的 access 令牌失效。

**下游核对登录者（`identity:`）**：网关把登录者（uid、realm、会话）放进调用链的 metainfo 往下传，但 metainfo 是调用方自己写的，
能连上某个服务的程序就能冒充任何人。所以网关也把用户的访问令牌一起传下去（`kitexx.Token(ctx)`），RPC 服务用公钥核对：令牌有效，
且就是声称的 uid、realm、会话。`identity.mode`：`off`（默认）、`log`（只计数 `rpc_identity_checks_total` 和记 warn，放行）、
`enforce`（拒绝，1004）。没写时取环境变量 `IDENTITY_CHECK` 和 `AUTH_JWT_PUBLIC_KEY`，部署可以统一下发、不用每个服务改 conf。
没声称登录者的调用（定时任务、事件、公开接口）`mode` 不查。

**网关必须带登录者（`identity.require_login`，v0.72.0）**：被攻破的网关可以干脆不声称登录者、在请求体里写任意 uid，上面那条查不到它。
打开后，来自网关的调用（`identity.gateways`：网关名 → 它登录的 realm，如 `{ser-api: member, ser-admin-api: admin}`；没写时取
`IDENTITY_GATEWAYS`，形如 `ser-api=member,ser-admin-api=admin`；调用方名字优先用服务身份核对出的）必须声称登录者，除非方法在本服务
conf 的 `identity.anonymous` 名单里（注册、登录各步、找回密码、公开查询——网关本来就没有用户时调的方法）；声称了登录者则 realm 必须是
该网关登录的 realm（会员令牌打到后台方法、或反过来，都算 `realm_mismatch`）。`off`（默认）/ `log` / `enforce`（拒绝，1004），没写时取
`IDENTITY_REQUIRE_LOGIN`；它要 `mode` 配合（log 要 log 或 enforce，enforce 要 enforce），因为没核对过的声称不算数。服务之间的调用、
任务、消费者不是网关，不受影响。指标还是 `rpc_identity_checks_total`，结果多了 `no_login`、`realm_mismatch`。

RPC 的 handler 不要再信请求体里的 uid：对登录者本人办事的方法用 `kitexx.LoginUID(ctx)`（没有登录者回 1004），IDL 里不放 uid 字段；玩家和
后台（或别的服务）共用、请求体里带目标 uid 的方法用 `kitexx.CheckMemberUID(ctx, req.Uid)`（声称的是会员时目标必须是本人，否则 1007；
服务调用和后台登录者放行）；只给后台用的方法可以 `kitexx.RequireRealm(ctx, authx.RealmAdmin)`。devkit lint 的 `rpc-uid-from-ctx` 规则
盯着玩家网关可达的方法。

**服务身份（`service_identity:`）**：callers 认的调用方服务名是调用方自己写在 TTHeader 里的，可以冒充。每个 Pod 挂一个集群为它
自己的 ServiceAccount 签发的投射令牌（受众为 `service_identity.audience`，位于 `<service_identity.dir>/rpc-token`，旁边是读集群公钥用的
`api-token` 和 `ca.crt`），客户端每次调用附上它（只到下一跳），服务端用集群的 OIDC 公钥本地核对签名、签发方、受众、过期、允许的
namespace，以及 ServiceAccount 名字等于调用方服务名；核对通过后 callers 按核对出的名字判断。`service_identity.mode`：off（默认）/
log / enforce（拒绝，1007）；没写时取环境变量 `SERVICE_IDENTITY`、`SERVICE_IDENTITY_NAMESPACES`。指标 `rpc_service_identity_total`。接管模式下，本机实例附上 devkit 放在
标记旁边的令牌（`.devkit/takeover.json.rpc-token`，为被接管服务的 ServiceAccount 签发），自己不做核对。

一个服务负责所有人的认证（`ser-auth`）：通过账号所属的服务校验密码（会员是 ser-member），用
`authx.NewIssuer(rt.Config.Auth, rt.Redis)` 做 `Login`、`Refresh`（旧 refresh 作废；再用它就是泄露，吊销该主体全部会话）、
`Logout`（结束会话、拉黑 access）和 `RevokeAll(ctx, realm, uid, reason)`（改密码、封号、后台踢人；reason 是项目自己定的一个词，如
`disabled`、`password_reset`，说明为什么吊销）。会话数据在它的 Redis 键里（`auth:*`）。

网关只校验、不按请求调 ser-auth：`authx.NewVerifier(rt.Config.Auth, rt.Redis)` 本地验签名和声明，再读一次 Redis
（会话是否还活着、令牌是否被拉黑）；`hertzx.RequireLogin(h, verifier, openAPI, publicPaths...)` 把它装到所有接口上，除了 IDL 里标了
`// @public` 的（apidoc 不给它们加安全要求）和框架自己的路径（/ping、/docs、/openapi.*）。没带令牌或令牌过期无效回 HTTP 401
`{code: 1004}`，会话已失效回 `{code: 1005}` 并在 `data.reason` 里说明原因（`replaced`、`logout`、`refresh_replayed` 或 `RevokeAll` 传入的词），会话存储（Redis）异常时记 ERROR 并回 HTTP 503 `{code: 5001}`，避免短暂抖动导致客户端丢弃令牌全员掉线。身份随上下文走：网关 handler 和它调用的每个 RPC 服务里 `kitexx.UID(ctx)`（登录校验已经跑过的地方用 `kitexx.MustUID(ctx)`；`kitexx.Realm(ctx)` 取领域）
都能拿到，`uid` 永远不再是请求字段。授权（能做什么）不在这里。

### 动态租户

`tenant.dynamic`（默认 `false`）让一套部署服务多个租户。关闭时，每个服务继续使用
`TENANT_CODE` 指定的静态租户，`kitexx.TenantID(ctx)` 返回该值。请在部署中的所有网关
和 RPC 服务上开启；切换模式需要重启。

动态模式下，`hertzx.New` 会安装 `hertzx.Tenant(rt)`。默认情况下，它只根据 HTTP `Host` 请求头
解析租户：转为小写，去掉端口和末尾的点。请求体、查询参数和转发请求头都不会决定租户。
未知域名返回 403。`/healthz` 和 `/readyz` 无需租户域名即可访问。

动态模式同时提供三项网关能力：

- **管理后台独立域名（`tenant.admin_hosts` / `tenant.admin_tenant`）**：配置 `admin_hosts` 后，
  后台网关只接受白名单域名并绑定平台管理租户（默认 `"platform"`，禁止与业务租户重名）。
  即使消费端品牌映射被清空，管理网关的 `RealmAdmin` 认证与 `/readyz`（标记为 `degraded`）仍保持可用；
  普通会员令牌与服务身份携带平台租户均会被拒绝。
- **可信边缘路由（`tenant.edge_routes`）**：命中 `path_prefix` 的路由跳过 `Host` 映射，改为强制校验
  `client.edges`（复用多密钥轮换与 `Guard` 真实客户端 IP 限流）。未配 `tenant_header` 时以无租户系统态放行
  （用于共享资源如解密密钥回源）；配置 `tenant_header` 时校验并注入边缘传入的租户。
- **动态 CORS（`cors.allow_tenant_domains: true`）**：实时放行当前 `tenant-domains.yaml`（或 `admin_hosts`）
  中的浏览器 Origin，新增域名无需重启网关。

框架自己读取域名映射：

- 本地：每个服务的 `conf/local.yaml` 中的 `tenant.domains`，每秒重新读取。请给网关
  和本地 RPC 服务配置相同的映射。
- 部署环境和接管模式：独立的 Nacos 配置 `tenant-domains.yaml`，位于 Nacos 客户端的
  命名空间和分组中。框架监听变更，另外每 5 秒读取一次。

```yaml
# conf/local.yaml
tenant:
  dynamic: true
  # admin_tenant: platform          # 可选，默认 "platform"
  # admin_hosts:                    # 可选，开启管理后台独立域名隔离
  #   - admin.localhost
  # edge_routes:                    # 可选，需同时配置 client.edges
  #   - path_prefix: /internal/media/key
  domains:
    a.localhost: tenant_a
    b.localhost: tenant_b
```

```yaml
# Nacos: tenant-domains.yaml
domains:
  a.example.com: tenant_a
  b.example.com: tenant_b
```

租户 ID 为 1 到 64 个字母、数字、`_`、`.` 或 `-`，以字母或数字开头。启动时，映射缺失、
为空、格式错误或 Nacos 不可用，服务都会停止启动。有效映射会原子地替换内存快照。

| 运行时变更 | 结果 |
|---|---|
| 变为空或被删除 | 清空映射；业务请求和 `/readyz` 返回 503，直到收到有效映射 |
| 格式错误 | 拒绝更新并记录警告；保留之前的有效映射 |
| Nacos 断开 | 记录警告；保留最后一份有效映射 |

保存域名的业务后台在保存后发布完整映射：

```go
err := rt.SyncTenantDomains(ctx, map[string]string{
    "a.example.com": "tenant_a",
    "b.example.com": "tenant_b",
})
```

部署环境中它写入 Nacos，本地则改写 `conf/local.yaml`。后台需要串行化并发写入：
最后一次写入会替换整个映射。发布空映射会使服务不可用。框架不会回调业务代码查询租户。
底层的订阅和写入操作是 `nacosx.Client.WatchRaw` 和 `nacosx.Client.Publish`。
无法从 Nacos 回读变更时，`WatchRaw` 订阅者会收到错误通知，同一 data id 的普通 `OnChange` 订阅者仍会收到推送的内容。

**RPC 与认证。** 租户通过持久 metainfo `TENANT_ID`（`kitexx.TenantKey`）传递；
处理器用 `kitexx.TenantID(ctx)` 读取。认证服务验证用户凭据后签发绑定租户的令牌：

```go
tokens, err := issuer.LoginTenant(ctx, kitexx.TenantID(ctx), authx.RealmMember, uid)
```

显式指定的租户必须与上下文一致。动态模式下，`issuer.Login` 同样绑定上下文中的租户，
并拒绝没有租户的上下文。访问令牌、刷新令牌和 Redis 会话都带有租户；同一 UID 在两个
租户中有各自独立的会话。网关和每个 RPC 服务都会拒绝租户缺失或与上下文不一致的令牌，
与 `identity.mode` 无关。RPC 服务需要 `identity.public_keys` 和 `identity.issuer`，
或者其 `auth:` 段中的密钥。

匿名 RPC 调用，包括后台任务和事件消费者发出的调用，必须来自经 `service_identity`
验证的调用服务。因此 RPC 服务需要将 `service_identity.mode` 设为 `log` 或 `enforce`，
每个调用方都需要 `service_identity.dir`。两种模式下都会强制执行租户检查。仅在本地环境
（`APP_ENV=local` 或未设置）且非接管模式下，RPC 服务可以在没有 `service_identity` 时启动；
此时会记录警告，仍会校验用户令牌，并继续拒绝未经验证的调用方发出的、不带用户令牌的调用。接管实例
无法验证调用服务，会拒绝这类调用。

**后台任务与管理员。** 由 `rt.RunJob` 启动的任务开始时没有租户，也没有用户：

```go
err := kitexx.ForEachTenant(ctx, func(ctx context.Context) error {
    tenant := kitexx.TenantID(ctx)
    _ = tenant
    return nil
})
```

`kitexx.JobTenants(ctx)` 和 `kitexx.WithJobTenant(ctx, id)` 只能在这样的任务上下文中
使用。对于管理员，请从可信的权限存储中加载 `allowedTenantIDs`：

```go
ctx, err := kitexx.AdminTenantContext(ctx, target, allowedTenantIDs)
```

每个目标租户，包括管理员自己的租户，都必须列在 `allowedTenantIDs` 中。
`kitexx.AdminTenants` 列出当前已配置且被允许的租户，`authx.CheckAllowedTenant` 检查
单个目标租户。切换到其他租户会移除管理员的用户身份和令牌，因为该令牌绑定原租户。
下游调用随后是服务身份调用：请用于允许服务调用的 RPC 方法；要求用户登录的方法会拒绝该调用。
`kitexx.AdminAuditFromContext(ctx)` 返回管理员 ID、原租户和目标租户，用于在当前进程中记录审计。
这些审计信息不会转发给其他服务。

动态模式下，上下文没有租户或身份属于其他租户时，`hertzx.PermissionCache.Points` 返回错误。

**事件。** Kafka 事件和 outbox 记录携带请求的租户，消费者将其恢复到上下文中。没有租户
时发布会失败。local 和 dev 会自动添加 `outbox.tenant_id`；uat 和 prod 请在开启动态模式前
对已有的 outbox 表执行 `kafkax.OutboxTenantColumn`。`kafkax.DynamicOutboxDDL()` 创建带有
该列的新表。静态模式既不写入也不读取 `tenant_id`，因此也适用于旧表。
切换到动态租户前，请排空 outbox，或为所有未发送记录回填 `tenant_id`；动态消费者会把没有租户的事件送入死信队列。Kafka 主题只能允许可信服务写入，因为消费者信任事件中保存的租户。

数据库、Redis 和 Kafka 连接仍在启动时选定。各租户共享这些连接，因此业务查询必须按
`kitexx.TenantID(ctx)` 过滤。

**延迟任务（`delayx`）与可信回调。** 动态模式下 `delayx` 会在每行记录保存 `tenant_id`
（`delayx.DynamicDDL()` / `delayx.TenantColumn`，由 `EnsureFrameworkTables` 检查）。
`Schedule`、`Cancel` 与 `Abort` 均强制要求 `ctx` 携带租户；调度器执行 handler 前校验租户状态，
清空用户身份并注入纯净租户上下文（已停用租户直接标记失败，映射暂不可用时退避重试）。静态模式自动忽略
`tenant_id`，兼容旧表。对于 `webhookx` 等从业务订单反查租户的可信回调，使用
`kitexx.WithServiceTenant(ctx, tenantID)` 校验并绑定服务态租户上下文。

### 后台操作审计 `hertzx.Audit`

后台网关记录谁做了什么：`hertzx.Audit(h, openAPI, sink)`（app.Setup 里装在 RequireLogin 之后）对每个被审计的接口每次调用记一条 `AuditEntry`，不论成功失败：时间、realm 与 uid、IDL 里的接口标题、方法、路径、权限点、请求体和响应体（JSON 任意层级含数组、表单都打码：password、token、key、card、证件号、银行账号等键的值换成 ***；其他格式不记内容只记大小——v0.82.0 起解不开的 JSON 也算这一类、不再当表单解析：以 `{`、`[`、`"` 开头的，或有任何一个键不像字段名的请求体只记大小，因为键从不打码，而坏 JSON 的碎片连同里面的密钥会变成键；`hertzx.Bind` 回的 1001 `msg` 也不再带 JSON 解码器在原因后面打印的请求体片段，那段文字会随响应进审计；各最多 4 KiB，在字符边界上截并以 `hertzx.AuditTruncated` 结尾）、HTTP 状态与业务码、trace id、来源 IP、User-Agent 与客户端送来的设备号（`X-Device-Id`，经 Client 中间件）、耗时。哪些接口记：IDL 方法注释 `// @audit` 一定记（登录），`// @noaudit` 不记，其余看权限点——有且不以 `.view` 结尾就记。handler 不写任何东西。sink 决定记到哪；`hertzx.NewAsyncSink(store)` 把"存一批"的函数（调账号服务的 RPC、写表）变成不阻塞请求的 sink：队列 1000、每秒或满 100 条刷一次、失败整批重试一次后逐条存（一条被拒不连累同批；连续 3 条被拒判定存储宕了，同批剩下的直接丢弃，原因 `store_down`）、丢弃记日志并计入指标 `audit_entries_dropped_total{reason}`；用 kitexx.OnShutdown 注册 Close 以便退出前刷完。

### 存活与就绪探针

指标监听端口（`metrics.enabled: true`）和 `hertzx.New` 创建的 HTTP 服务都提供 `/healthz` 和 `/readyz`。

- `/healthz` 表示存活，从不访问外部服务。启动期间、服务期间和退出期间都返回 200，直到全部退出钩子执行完毕。
- `/readyz` 表示就绪。服务开始监听并完成注册之前，以及收到终止信号之后，返回 503。正常服务期间，
  它并发检查已启用的 MySQL、Redis 和 Kafka，所有检查合计限时 500ms。MySQL 或 Redis 故障时返回 503。
- Kafka 也会被检查，但默认情况下 Kafka 故障只会在响应中标记为 `degraded`，服务仍保持就绪。
  如果服务离开 Kafka 就无法工作，设置 `kafka.critical: true`，此时 Kafka 故障会让 `/readyz` 返回 503。

HTTP 探针是框架保留的路径，不经过登录、限流、租户和客户端检查。`rt.Health()` 向 HTTP 适配层提供生命周期状态。
`metricsx.SetProbeHandlers` 把该状态接到指标监听端口，`metricsx` 因此不需要依赖 `kitexx`。

退出时，就绪探针先于注销变为失败。随后服务继续提供服务 `shutdown.deregister_wait`，未启用 Nacos 或从 Nacos 注销失败时也会等待。
指标端口在其他所有退出钩子之后关闭。

```yaml
kafka:
  enabled: true
  critical: false   # true：Kafka 无响应时 /readyz 返回 503
```

RPC 服务的 Kubernetes 示例。HTTP 服务可以使用相同配置，也可以让探针访问其 `service.addr` 端口：

```yaml
spec:
  terminationGracePeriodSeconds: 60
  containers:
    - name: order
      ports:
        - name: metrics
          containerPort: 9091
      startupProbe:
        httpGet:
          path: /readyz
          port: metrics
        periodSeconds: 5
        timeoutSeconds: 2
        failureThreshold: 60
      livenessProbe:
        httpGet:
          path: /healthz
          port: metrics
        periodSeconds: 10
        timeoutSeconds: 2
        failureThreshold: 3
      readinessProbe:
        httpGet:
          path: /readyz
          port: metrics
        periodSeconds: 2
        timeoutSeconds: 1
        failureThreshold: 1
```

### 用 `metricsx` 出指标

```yaml
metrics:
  enabled: true     # dev / uat / prod 打开；本机关掉（两个服务会抢端口）
  addr: 9091        # 默认值，服务 chart 抓的就是这个端口
```

不用写代码：开了 `metrics.enabled`，框架在这个端口提供 `/metrics`（和 `/healthz`、`/readyz`），与服务自己的端口分开，
所以永远不会从 ingress 暴露出去。记录的指标：

- `rpc_server_requests_total{rpc_service, rpc_method, code}` 和 `rpc_server_duration_seconds`：处理的每个 RPC；
  `code` 只有三种取值：`ok`（成功）；业务码的数字（以 `BizStatusError` 作答的调用，如 `2001`、`1007`，码表有限，在 idl 仓库）；
  `error`（其他失败：handler 返回普通 error 或 panic、超时、连不上、熔断）。业务码不是错误，错误率只数 `code="error"`。
  Kitex 把业务码放在 RPCInfo 里、对中间件返回 nil，框架从那里读（v0.74.0 起；以前以业务码作答的调用全记成 `ok`）
- `rpc_client_requests_total{rpc_service, rpc_method, code}` / `rpc_client_duration_seconds`：本服务发出的调用，按被调服务分，
  `code` 的取值同上（客户端同样从 RPCInfo 读：Kitex 等所有中间件返回后才把业务错误交给调用方）
- `http_server_requests_total{http_method, http_route, status}` / `http_server_duration_seconds`（Hertz）：
  route 是 IDL 里的模式，不是原始路径；没匹配到路由的请求记为 `unmatched`
- `sliding_limit_rejected_total{limiter}` 和 `sliding_limit_degraded_total{limiter,policy}`：`redisx.SlidingLimiter` 拒绝的请求，以及 Redis 不可用时做出的决定
- `stat_buffer_flush_total{buffer,status}`、`stat_buffer_flush_duration_seconds{buffer}` 和 `stat_buffer_batch_size{buffer}`：`redisx.StatBuffer` 的刷盘
- `go_sql_*`（MySQL 连接池，按库）、`redis_commands_total{cmd, status}` / `redis_command_duration_seconds`、
  `kafka_events_published_total`、`kafka_events_handled_total{topic, result}`（`ok`、`retried`、`dlq`）、
  `kafka_records_produced_total`、`kafka_records_fetched_total`、`kafka_broker_connects_total`，以及 Go 运行时和进程指标

服务自己的指标：包顶层 `promauto.With(metricsx.Registry).NewCounter(...)`；Prometheus 默认注册表不会被提供。
端口被占用是启动时的一条告警，不是启动失败。

### 从本机接管 dev 的服务（`devroute`）[takeover]

`devkit takeover <服务>` 让开发者在 IDE 里（带断点）跑的实例，替 dev 环境处理带 `X-Dev-Tag: <tag>` 的请求，其余请求照常走 dev 自己的实例。框架这边是 `devroute`，只在 `APP_ENV=dev`（或下面的接管模式）打开；uat、prod 里它不在请求路径上，测试锁住了这一点：网关忽略请求头、没有第二个 Nacos 客户端、不换负载均衡器、超时不动。dev 里：`hertzx` 把 `X-Dev-Tag`（校验 `^[a-z0-9-]{1,32}$`，逗号分隔多个）写成 metainfo 持久值 `DEV_TAG`，和 uid 一样跨每一跳；Kitex resolver 合并 `DEFAULT_GROUP` 和 `DEV_TAKEOVER`（第二个 nacosx 客户端，相信空列表，Diff 能看见 tag 变化）；`devroute.NewBalancer` 把带 tag 的请求送到 `dev-tag` 元数据相同的实例（按 tag 顺序第一个匹配，多个同 tag 轮询），其余交给 Kitex 默认的加权均衡器、只在基线实例里选，绝不选接管实例；带 tag 请求的 RPC 超时和网关的 `guard.timeout` 换成 `devroute.debug_timeout`（30 分钟）。请求日志带 `dev_tag`。

接管模式是本地实例连 dev 的方式：`devkit takeover` 运行期间维持 `<服务>/.devkit/takeover.json`（5 秒心跳，服务认 15 秒内的），并用一条 ssh 把集群里的地址全部打通。不设 `APP_ENV` 启动的服务发现属于自己的新鲜标记（`config.Takeover`），就读 `conf/<标记里的 env>.yaml`、拿到部署的环境变量、把 `platform` 来源解析出的所有地址（MySQL、Redis、Kafka 的 broker 及其公布的地址、Centrifugo、S3、StarRocks、OTLP）改写到隧道口（`config.RewriteAddr`），下游服务解析到其 ClusterIP 的隧道口，**不注册**，也不起任何后台工作者：不消费（否则和 dev 实例争分区）、不转发 outbox（本地写进共享表的行由 dev 实例转发）、不轮询延时任务、不开 metrics 端口，也不改表结构（`rt.AutoMigrate` 只打印差异，框架表不建）。启动日志第一行是 `TAKEOVER MODE`。`testx` 关掉标记检测，测试永远不会碰到正在进行的接管。可选的 `devroute:`（`enabled`、`debug_timeout`）覆盖 APP_ENV 规则，不进模板。

### 部署后验证 `verifyx`

每次发布后，部署用新镜像再起一次 `<二进制> --verify`（ArgoCD 的 PostSync Job）：框架的检查和服务自己的检查对刚上线的部署跑一遍，失败就是 Job 失败，几分钟内触发告警。框架按配置检查：MySQL 能应答且迁移不是 dirty、Redis 能应答、outbox 没有超过两分钟还没发出的事件、Nacos 里至少有一个本服务实例、网关的 `VERIFY_BASE_URL/ping` 能应答。服务在 `app/verify.go`（`Checks(cfg, rt) []verifyx.Check`）加自己的几条：用测试账号登录读一条、调一个 RPC。检查必须对线上无害：只读，或对测试账号自己数据的幂等写。`verifyx.NewGateway(rt.GatewayURL())` 是网关调自己接口的客户端（`Get`、带响应壳的 `Post`、登录后带 Bearer）。`make verify` 在本机对本地环境跑同一套。失败的检查每 10 秒重试一次、持续两分钟才算失败（Job 在滚动刚健康时就开跑，外面的世界可能慢几秒）；每次重试记一条 `verify retrying`。

可选环境变量 `VERIFY_HOST` 可为验证请求指定 HTTP `Host` 请求头，例如启用动态租户时设置 `VERIFY_HOST=a.example.com`。连接仍发往 `VERIFY_BASE_URL`。`VERIFY_HOST` 为空时使用 URL 中的主机名。网关只根据 HTTP `Host` 请求头确定租户，`/ping` 同样需要通过租户检查。

### 发布不用排顺序：依赖闸门（`idl.deps`）

一个改动横跨几个服务（新 RPC 方法加调用它的网关）时，结果曾取决于各条流水线谁先跑完：网关先于 RPC 服务上线，就回 5001、验证失败。框架把顺序去掉了。`make gen` 在 `idl.lock` 旁写 `idl.deps`：本服务和它调用的每个 RPC 服务的 **IDL 代数**——IDL 仓库里改过该服务目录的提交数（截至生成代码的那个提交，沿主干单调递增）。`main.go` 把它嵌进二进制（`kitexx.SetIDLDeps`）。每个实例把自己的代数注册进 Nacos 元数据 `idl.gen`（另有 `idl.deps`：它调用的服务名单）；服务监听之前，`kitexx.WaitIDLDeps` 等到它调用的每个服务都至少有一个可用实例、且全部实例的代数不低于生成客户端时的代数。部署的 startupProbe 让等待中的 Pod 既不进 Service 也不被杀，旧 Pod 继续服务；依赖的版本一到，闸门几秒内打开，验证在之后才跑（并再查一次，检查名 `idl-deps`）。依赖一直不来，滚动就停在那里，部署在 progress deadline 后报出来；日志 `deps gate waiting` 写明等哪个服务、哪个实例、两边的代数。本机、没有 Nacos、`DEPS_GATE=off` 时闸门关闭；没有 `idl.gen` 的实例（在 `idl.deps` 之前构建的）不等，把本服务列为自己依赖的服务也不等（互等会等到天荒地老）。`devkit lint`（规则 `idl-deps`）在 `idl.deps` 缺失或没随 `idl.lock` 重新生成时报错。

### 用 `testx` 写测试

handler 测试先建一个和框架交给 `app.Setup` 一样的 Runtime，底下是只活一个测试的设施：`rt := testx.New(t, "order", testx.WithMySQL(testx.MigrationsDir()), testx.WithTopics("events.order"))` 给出进程内 Redis（miniredis，`rt.MiniRedis` 可直接看）、进程内 Kafka（kfake）、记录推送内容的假 Centrifugo（`rt.Pushes()`、`rt.WaitPush(channel, timeout)`），加了 `WithMySQL` 还有一个测试开始时是空的库：没有数据、AUTO_INCREMENT 都从 1 开始，框架表和 `WithModels` 的表都在（测试结束时关掉 `rt.DB` 的连接池；v0.74.0以前连接池不关，每个测试留下最多 5 条空闲连接直到进程退出，`go test -count` 跑很多遍时会把本机 MySQL 的连接数打满，报 1040）。v0.79.0 起同一个进程的测试依次复用每个服务一个库，每个测试开始前清空（删数据、AUTO_INCREMENT 归 1，前一个测试删掉的表由随后的 AutoMigrate 补回来）：以前每个测试都建库建表，每张表几十次 fsync，一个 60 个测试的 handler 包就是 6 万次，在 CI 的盘上是几分钟的 I/O 等待。清空时也删掉测试建的触发器、视图、存储过程和事件（有测试用触发器让写入失败，以前靠删库带走）；测试改了它拿到的表（改列、删索引），测完就把共用库删掉，下一个测试从新库开始，而不是撞上 AutoMigrate 拒绝收窄。别的测试还占着它时（`t.Parallel`、同一个测试建第二个 Runtime）给一个测完就删的新库；带 SQL 迁移的测试（`WithMySQL(dir)`）也每次给新库，免得清空丢掉迁移里的种子数据；测表结构本身的测试（AutoMigrate、要求某张表还不存在、另一个测试里同名表的列不同）加 `testx.WithFreshDatabase()` 要一个自己的新库。进程退出时删不了自己的共用库，同一台机器上下一个测试进程会删掉进程已结束的那些（`test_<服务>_<主机>_p<pid>`）。库是唯一不在进程内的：来自 `MYSQL_TEST_DSN_ROOT`（模板 Makefile 指向本机一键环境，CI 指向 MySQL 服务容器），连不上就跳过而不是失败。然后 `h, _ := app.Setup(&app.Config{Config: rt.Config}, rt.Runtime)`，用 `testx.Ctx(uid)`（已登录会员；其他 realm 用 `CtxAs`；绕过真实登录的路由测试用 `kitexx.WithIdentity` 塞身份）调 handler。`rt.Start()` 跑服务器在 Setup 之后会跑的东西（订阅的消费者、outbox 转发器、延时任务轮询）；`rt.RunDue()` 不等时间直接执行到点的延时任务（先把 `run_at` 改到过去）；`rt.WaitEvent(topic, type, timeout)`、`rt.Events(topic, timeout)` 读主题里到了什么。网关用 `testx.Post(t, h, "/v1/x", body, testx.Bearer(token))`、`testx.Get` 进程内调路由，拿到解析好的响应壳（`MustCode(t, 200, 0)`、`Decode(t, &out)`）；`testx.From(ip)` 设 guard 计数用的客户端 IP。`devkit lint` 的 `tests` 规则提醒 handler 包一个测试都没有的服务。

### 用 `jobx` 写定时任务

一个任务就是一个带名字和 cron 时间表的函数，列在服务的 `app/jobs.go` 里（同事只碰这一个文件，时间表和代码放在一起）：

```go
func Jobs(rt *kitexx.Runtime) []jobx.Job {
	r := repo.New(rt)
	return []jobx.Job{{
		Name:     "reconcile-bets",
		Schedule: "*/5 * * * *",          // 五段式，UTC
		Timeout:  10 * time.Minute,
		Run:      func(ctx context.Context) error { return reconcile.Run(ctx, r) },
	}}
}
```

剩下的由生成的 `main.go` 负责：`<二进制> --list-jobs` 不读任何配置，直接把清单打成 JSON
（`{"jobs":[{name, schedule, timeout_seconds}]}`），CI 把它和镜像 tag 放在一起，部署为每个任务生成一个
Kubernetes CronJob；`<二进制> --job=<名>` 就是 CronJob 跑的命令：框架打开配置里启用的东西（数据库、Redis……），
跑完这个任务就退出，不起服务器、不注册 Nacos、不拉消费者。失败退出码为 1，Kubernetes 据此记一次失败。

一次运行得到：根 span `job <名>`（慢任务在 Grafana 里是一张瀑布图，里面的 SQL 和调用都是它的子 span）、每条日志都带
`job`、`run_id`、`trace_id` 的 logger（`zlog.Ctx(ctx)`）、结束时一条带结果和耗时的记录、Redis 里的锁 `job:<服务>:<名>`
保证同一任务不重叠（没开 Redis 则告警后照跑，CronJob 的 `concurrencyPolicy: Forbid` 仍挡住按时间表的重叠）、到超时即取消的
context、panic 变成一次失败。每次启动都校验清单（名字符合 Kubernetes 命名、不重复、时间表能解析），写错是启动失败，
不是凌晨三点的惊吓。

函数的规矩：幂等且可续跑（一次运行可能被重试），分块处理、每块提交，块之间看 `ctx.Err()`，不要相信"上次运行时间"，
水位从数据里读。

#### 权限巡检与账本对账

`jobx.PermissionAudit` 使用服务自己的 MySQL 主库连接检查跨库隔离。
`DB` 只在任务运行时调用：

```go
audit := jobx.PermissionAudit{
    DB: func(context.Context) (*sql.DB, error) {
        if rt.DB == nil {
            return nil, errors.New("MySQL is disabled")
        }
        return rt.DB.DB()
    },
    Targets: []jobx.DatabaseTable{{Database: "shop_other", Table: "items"}},
}
jobs = append(jobs, audit.Job())
```

只有 MySQL 错误 1044、1142 和 1143 算作成功。
读取成功（包括空表）、表不存在、网络错误以及目标列表为空，都会使任务失败。
可选的 `Alert` 回调会收到巡检错误。
服务模板会巡检主库；当 `rt.ReadDB` 是独立从库时，也会巡检该从库。
共享同一个连接时只巡检一次。

`jobx.Reconciliation` 对同一个左闭右开的时间窗口调用 `Ledger` 和 `External`，
默认核对上一个完整的 UTC 日。记录按 `ID`、整数 `Amount` 和 `Currency` 匹配。
可选的 `Accounts` 回调会比较账户余额与流水汇总。
发现差异时会调用必需的 `Alert` 回调，并返回 `ErrReconciliationMismatch`。
`Reconciliation.Job()` 返回每日执行的任务。
`ID` 或 `Currency` 为空的记录会报告为 `invalid_entry`，并且不参与匹配，
因此不会对同一 ID 产生额外的缺失、重复或不匹配报告。
这些记录仍会触发 `Alert`，并使任务失败。
请使用同一个只读 `REPEATABLE READ` 事务，从同一快照读取账户余额和流水汇总，
参见模板中的 `readAccountSnapshot`。
两个任务都只读取数据；服务模板在 `app/audit_jobs.go` 中提供了默认关闭的示例。

### 用 `zlog` 打日志

```go
zlog.Info("player login", zlog.Int("uid", uid), zlog.Str("ip", ip))
zlog.Error("save failed", zlog.Int("uid", uid), zlog.Err(err))
zlog.Infof("player %d login from %s", uid, zlog.Blue(ip))   // printf 风格
zlog.Ctx(ctx).Info("saved")                                  // 自动带上本次请求的 trace_id 和 method

var log = zlog.With(zlog.Str("component", "repo"))           // 写在包顶层也安全：会跟随 Init
```

- **字段是强类型的，由编译器检查**：`Str`、`Int`、`Float`（泛型：任何整数或浮点类型）、`Bool`、`Dur`、`Time`、`Err`（字段名固定为 `err`）、`Any`、`Secret`（输出为 `***`）。少写一个值、key 不是字符串都无法通过编译；`go vet` 会检查 `Infof` 的调用。
- **控制台格式给人看**（`format: console`）：每个级别一种颜色；`文件:行号` 在 GoLand 的 Run 窗口和终端里可以点击跳转（工作目录内为相对路径，之外为绝对路径）；字段显示为 `key=value`；多行的值和堆栈显示在记录下方，堆栈的每一行都可以点击。字段和 printf 参数都可以上色：`zlog.Int("age", 15).Blue()`、`zlog.Blue(uid)`（`Red Green Yellow Blue Purple Cyan Gray`；`err` 默认红色）。GoLand 的**测试**窗口会把颜色码显示成文字，请用 Run，或 `go run ./examples/zlog`。
- **JSON 格式给采集系统**（`format: json`）：每行一个对象，RFC 3339 带时区偏移的时间，短格式的 `caller`，每条记录都带 `service`、`env`、`host`、`version`（这几个标识字段是控制台唯一省略的内容）。一条记录里不会出现重复的 key：与记录自带字段同名的字段（`level`、`time`、`msg` 等）会变成 `fields.level`；两个同名字段保留后一个。
- **只有一种输出格式。** `Init` 会把标准库的 `log` 和 `log/slog` 也接到 zlog，`kitexx` 对 Kitex 的 klog 做同样的事，所以依赖库打的日志也是同一种格式。
- **服务一启动就能看到日志是怎么配置的。** `Init` 的第一条记录 `logger configured` 会列出实际生效的全部设置，名字与配置文件里的一致：没写的项显示默认值（控制台里标注 `(default)`），写错的项显示回落后的值。它不受日志级别影响，配置写错时的告警也一样；JSON 格式下这些设置放在一个对象里：`"config": {...}`。由 `kitexx` 代填的值会注明来源：`service: order (from service.name)`、`env: prod (from APP_ENV)`，或 `env: local (APP_ENV is not set)`；JSON 格式下这些说明放在 `"config_notes": {...}` 里。
- **`Init` 之前**（比如服务读不到配置）的日志由环境变量 `ZLOG_FORMAT`、`ZLOG_LEVEL`、`ZLOG_SERVICE`、`ZLOG_ENV` 决定格式；部署环境应设置 `ZLOG_FORMAT=json`。
- **采样会说明它丢了多少。** 开启 `sampling` 后，凡是有日志被丢弃的那一秒，结束时都会按“级别 + 消息”各补一条记录：`zlog: records dropped by sampling dropped_msg="redis down" dropped=4213`，级别与被丢弃的日志相同，这样从日志里就能看出洪峰的规模。`zlog.Sync()` 会立即写出当前这一秒的计数。
- `zlog.Enabled(zlog.LevelDebug)` 用于保护构造代价高的日志；`zlog.SetLevel("debug")` 运行时调整级别；退出前调用 `zlog.Sync()`；`zlog/zlogtest` 包用于在测试里捕获或静音日志。
- 实现了 `zlog.Blocker`（`LogBlock(colored bool) string`）的值传给 `zlog.Any` 时，控制台里显示为记录下方的若干行，JSON 里仍是值本身；`nacosx` 的 `changes` 和 `instances` 就是这样输出的。

```yaml
log:
  level: info            # debug | info | warn | error
  format: json           # console | json
  stacktrace: error      # 从这个级别起附带调用堆栈；不写则不带
  max_field_bytes: 8192  # 截断过长的消息和字段值（容器会把超过 16KB 的行拆开）
  sampling: {first: 100, thereafter: 100}       # 洪峰保护，按每秒、每条消息计
  buffer: {size: 262144, flush_interval: 1s}    # 写缓冲，可选
log_level_data_id: order.log-level              # kitexx：日志级别跟随这个 Nacos 配置
```

版本规则：语义化 tag `vX.Y.Z`。0.x 阶段破坏性变更提升次版本号；各服务在 `go.mod` 中锁定版本。

```sh
go test ./...
```

### 按服务分账号（2026-10-22，v0.69.0）

- 数据源表一行给一个租户；`username` 列里的 `${SERVICE}` 替换成本服务名，于是 Valkey ACL 用户、Kafka SCRAM 用户就是服务名（`ser-member`），密码仍按 `password_env` 从环境变量取，由每个服务自己的 Secret 给出。`redis.username` 是静态配置下的 ACL 用户。
- S3 启动检查不再用 HeadBucket（那是整个桶的权限），改为在本服务前缀下列一个 key：只能碰自己前缀的身份也能启动，桶不存在、密钥没有本前缀权限照样启动失败。
- Centrifugo：API 密钥和连接令牌密钥各给需要的服务，只要有一把就能开；只有令牌密钥的服务（只签连接令牌）启动时不调服务端，调 Publish / History 会报错。

### 每个服务自己的库（`mysql.source: service`，v0.71.0）

- 库名和账号都是 `<租户>_<领域>`（租户 = TENANT_CODE，领域默认服务名去 `ser-`、`-` 换 `_`，`mysql.domain` 可改），密码来自 `mysql.password_env`（默认 `MYSQL_SERVICE_PASSWORD`，由服务自己的 Secret `ds-mysql-<服务>` 给），地址来自 Nacos `infra.yaml` 的 `mysql.<租户>.addr`——不再连平台库查地址。
- 双轨：密码变量没设、或 infra.yaml 没有该租户的地址时，回落到 `source: platform` 的平台库查询（共用的租户库）并打 WARN 说缺什么；输入齐全而连不上（账号错、库不存在）直接启动失败，不回落，免得数据分裂到两个库。
- 启动日志 `mysql connected` 多了 `rule=static|platform|service|fallback`、`domain`、`fallback_reason`；部署后检查 `mysql` 在 rule=service 时核对 `DATABASE()` / `CURRENT_USER()` 就是自己的库和账号，rule=fallback 时只打 WARN。
- `source: static` 的地址现在也经过接管隧道改写。

