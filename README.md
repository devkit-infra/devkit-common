# common

**English** | [简体中文](README.zh-CN.md)

Shared Go library for all backend services. Import it as a normal module:

```sh
go env -w GOPRIVATE=github.com/devkit-infra      # only if the repository is private
go get github.com/devkit-infra/devkit-common@latest
```

| Package   | Purpose |
|-----------|---------|
| `zlog`    | Company logger on zap: typed fields checked by the compiler, a console format for people (colors, clickable `file:line`) and JSON for log collectors, request-scoped loggers with a `trace_id`; see below |
| `config`  | Load `conf/<APP_ENV>.yaml` with YAML-aware `${VAR}`, `${VAR:-default}` and `${VAR:?message}` scalar expansion; `Dir`/`LoadDefault` find the conf directory; `Duration` for `3s`-style values |
| `kitexx`  | the Runtime of a service: what the configuration enables opened before it registers (`rt.DB`, `rt.Redis`, `rt.Kafka`, `rt.Centrifugo`, `rt.S3`, `rt.Delay`, `rt.ID`, `rt.Report`, `rt.Provider(name)`), Kitex server/client options (Nacos registration and discovery, tracing, metrics, request log, validation, idempotency, `limits:`), graceful stop, `--job`, `--verify`, `--dlq`; see below |
| `hertzx`  | the same for API (HTTP) services on Hertz: one configuration with `kitexx`, request log with a `trace_id` that travels on to the RPC services, recovery, CORS, the guard (`guard:` body size, deadline, rate limits), the client's device and IP (`client:`, `X-Device-Type`), `RequireLogin` / `RequirePermission` / `Audit` from the IDL's annotations, `Bind` validation, `OK` / `Fail` / `FailCode` adding the `{code, msg, data}` envelope, `/docs`; see below |
| `devroute` | taking a dev service over from a developer's machine: `X-Dev-Tag` travels as the `DEV_TAG` metainfo value, the balancer sends tagged requests to the same-tag takeover instance (Nacos group `DEV_TAKEOVER`), tagged requests get the debug timeout; on in `APP_ENV=dev` only. `devkit takeover` is the tool; see below |
| `pagex`   | paging: `Normalize(req.Page)` returns page, size and offset with the defaults (1, 20, max 100) applied once; see below |
| `cmd/apidoc`, `cmd/errgen` | generators `make gen` runs for a gateway and for every service: the OpenAPI document from the IDL directory (envelope, required, x-error-codes), and `Message` / `Err` / `Errf` from the comments of `idl/errors/*.thrift`; see below |
| `otelx`   | tracing (OpenTelemetry): set up from the `otel:` section by `kitexx`/`hertzx`, every RPC, HTTP call, SQL, Redis command and Kafka message is a span; nothing to call directly |
| `nacosx`  | Nacos: registration and discovery, configuration that refreshes itself while the program runs, everything logged through zlog; see below |
| `kafkax`  | the event bus (Redpanda): `Publish` wraps the envelope and carries the trace, `Subscribe` handlers are run by the framework once the server is up, failures retried then parked in `<topic>.dlq`; see below |
| `centrifugox` | push (Centrifugo): `Publish` to a channel, `ConnectionToken` / `ConnectionTokenChannels` sign the client's JWT; see below |
| `authx`   | the login state: one authentication service issues access (JWT, 15m) and refresh (30d, rotated, replay detected) tokens per realm (member, admin, agent, or one a project adds) with sessions in Redis; every gateway verifies its realm's tokens locally plus one Redis read and puts the identity into the context (`kitexx.UID(ctx)`, carried over RPC); `hertzx.RequireLogin` protects every endpoint not marked `// @public` in the IDL; see below |
| `s3x`     | object storage (SeaweedFS on dev, any S3 later) from the `s3:` section: `rt.S3.Put/Get/Stat/List/Delete`, presigned download and upload URLs, a public bucket (`rt.S3.Public()`, plain `URL(key)` per object), every file under the service's own prefix; the database stores keys, never URLs; source static or the deployment's datasource row; every call a span and a metric; see below |
| `httpx`   | calls to external HTTP APIs (resty + otelhttp): providers listed under `providers:` with base URL, timeout, retries and headers from the environment; `rt.Provider("odds-feed").GetJSON(ctx, path, &out)`; trace carried on, one log record per call without secrets, metrics; a service with providers must run in the provider namespace; see below |
| `webhookx` | the callbacks a provider sends us (payment results, settlements), on a Hertz service in the provider namespace: `webhookx.Handle(rt, h, "pay", "/callbacks/pay/paid", onPaid)`; source-address check, signature check (hmac-sha256, basic, or the vendor's own Verifier), raw copy to Kafka for disputes, event-id dedupe through Redis, 500 on a handler error so the provider retries, metrics; see below |
| `metricsx` | Prometheus metrics on a port of their own (`metrics.enabled`, default port 9091): requests by method and result code with latency histograms for Kitex and Hertz, calls made to other services, Go runtime, MySQL pool, Redis commands, Kafka events; the deployment scrapes it; see below |
| `jobx`    | scheduled jobs: a service lists them in `app/jobs.go` (name, cron schedule, timeout, function), the framework runs one per `--job=<name>` with a root span, a run id in the log, a lock, a timeout and an exit code, and `--list-jobs` is what the deployment turns into CronJobs; see below |
| `redisx`  | Redis / Valkey from the `redis:` section, the rules of `mysqlx` (enabled, source static or platform), every command a span; `WithLock` (a lock across replicas) and `Cache[T]` (read-through cache); the idempotency middleware uses it; see below |
| `mysqlx`  | MySQL (GORM) from the `mysql:` section: pool, every query a span and a record with the trace_id, slow-query warnings; the address from the configuration or from the platform's datasource table; see below |
| `starrocksx` | the report database (StarRocks, a CDC copy of the business tables): `rt.Report.Query` / `QueryRow` with a required `:tenant`, read only, for the report service alone; see below |
| `delayx`  | run a function once at a chosen time (cancel an unpaid order, close bets at kick-off): `rt.Delay.Schedule` in the business transaction, `rt.Delay.Handle` in app.Setup; at least once with backoff, a failed state and metrics; see below |
| `idx`     | the unique numbers of the business (`rt.ID.Next()`): 53-bit, time-ordered, unique across replicas (instance leased in Redis), exact as a JSON number; see below |
| `moneyx`  | money as a decimal amount plus a currency code on shopspring/decimal, with rounding modes, splits and the `common.Money` wire form; see below |
| `verifyx` | post-deploy verification: the framework's checks plus `app/verify.go`, run by `--verify` as a PostSync Job; see below |
| `testx`   | the test Runtime (in-process Redis and Kafka, a recording Centrifugo, a database from the migrations), identity contexts and gateway JSON helpers; see below |

A minimal service `main`:

```go
var cfg struct{ kitexx.Config `yaml:",inline"` }
if err := config.LoadDefault(&cfg); err != nil { /* print and exit 1 */ }
rt, err := kitexx.NewRuntime(cfg.Config)   // logger, tracing, and what the configuration enables (MySQL, ...)
opts, err := rt.Options()
svr := orderservice.NewServer(handler.New(repo.New(rt)), opts...)   // rt.DB goes to the repo
kitexx.OnShutdown("cache", cache.Close)    // runs after the last request finished
kitexx.Run(svr, cfg.Config)
```

### What `kitexx` gives a service

- **Graceful stop.** On SIGINT/SIGTERM (and SIGHUP unless ignored) the service
  makes `/readyz` return 503, leaves Nacos, keeps serving for
  `shutdown.deregister_wait` (default 3s, also without Nacos) so
  callers can refresh their instance lists, closes the listener, gives
  in-flight requests up to `shutdown.drain_timeout` (default 15s), and runs
  teardown in stages (ingress listeners → background workers such as Kafka
  consumers, delayed tasks and outbox relay → service `OnShutdown` hooks →
  framework infrastructure and tracing flush) with per-hook and total timeout
  budgets. Keep `deregister_wait + drain_timeout` plus teardown room below the
  platform's kill timeout (`terminationGracePeriodSeconds`, 30s by default).
- **One log format.** Kitex's internal logs go through zlog like yours
  (`logger=kitex`, with the line of Kitex that logged as `caller`), and a
  handler panic is one record with the stack in a `stack` field, so JSON log
  collection keeps working.
- **A `trace_id` that follows the request.** The server middleware takes the
  `trace_id` the caller sent or makes one, logs it on every record of the
  request (`zlog.Ctx(ctx)`), and `ClientOptions` (TTHeader transport) passes it
  on to the services this one calls, so a collector shows the whole chain
  under one id. The request log also says who called (`from`).
- **Tracing (OpenTelemetry).** With `otel.endpoint` set (an OTLP gRPC
  collector, such as Tempo on port 4317) every RPC is a server span, every
  call this service makes is a client span, and the W3C `traceparent` travels
  in the TTHeader to the service called, so Grafana shows the whole chain as a
  waterfall. The `trace_id` in the log then *is* the trace id of the span: Loki
  and Tempo link to each other by it. A caller that sends only a `trace_id`
  and no `traceparent` still lands in the same trace. With `endpoint` empty
  (usually `"${OTEL_EXPORTER_OTLP_ENDPOINT}"` not set) nothing changes: no span
  is recorded and the `trace_id` is made and passed on as before. Spans not
  yet exported are flushed when the server stops.
- **Log level at run time.** With `log_level_data_id` set, the level follows a
  Nacos configuration whose content is `debug`, `info`, `warn` or `error`.
- **Config that does not depend on the start directory.** `config.LoadDefault`
  looks at `$CONF_DIR`, `./conf`, then next to the executable, and reports
  missing files in plain words instead of panicking.
- **A clear message when Nacos cannot be reached.** Before creating the Nacos
  client the service checks the configured servers on both ports a Nacos 2.x
  client needs (the main port and main port + 1000 for gRPC) and stops with
  the address, the reason and the setting to look at, instead of the SDK's
  `client not connected, current status:STARTING`.
- **One Nacos client per process**, shared by registration, every downstream
  client and the configuration (`kitexx.Nacos(cfg)`, `nacosx.Shared`).
- **Configuration that refreshes itself**: `kitexx.WatchConfig[T](cfg)`, see
  `nacosx` below.
- Request logging middleware (method, caller, latency, outcome), and handler
  panics turned into errors (the latter by Kitex itself). One `rpc` record
  per RPC, its level set by the outcome: a success is INFO; a call answered
  with a business code is INFO with the code in `code`, WARN for 5000-5999
  (the service could not do the work: the framework's 5001 a dependency
  failed, 5002 the idempotency store is down, 5003 busy); any other failure
  is ERROR with `err`. The business message is not logged: a validation
  message quotes the value it refused (thrift-gen-validator writes
  `current value: <value>` for a pattern rule), a password among them.
  Since v0.74.1 `FriendlyValidation` also drops that value from the message
  the client gets for the rules that echo the field's text (pattern, prefix,
  in, ...); sizes and numbers keep theirs.
  Before v0.74.0 a business answer was the INFO record of a
  success, without a code: Kitex keeps a business error in the RPCInfo and
  hands the middlewares nil, and the framework now reads it there.

```yaml
shutdown:
  deregister_wait: 3s     # 0s disables the wait
  drain_timeout: 15s
otel:
  endpoint: "${OTEL_EXPORTER_OTLP_ENDPOINT}"   # OTLP gRPC collector, e.g. tempo.monitoring:4317; empty = off
  sample_ratio: 1.0       # share of new traces recorded; a caller's decision is kept
  insecure: true          # no TLS inside the cluster
```

### What `hertzx` gives an API service

An API service (`devkit nas`) is started like an RPC service, and
`hertzx.Config` *is* `kitexx.Config`: the same `conf/*.yaml`, the same rules.

```go
rt, err := kitexx.NewRuntime(cfg.Config)   // logger, tracing, and what the configuration enables
h, err := hertzx.New(rt)           // listener, request log, recovery, the checks on Nacos
app.Setup(&cfg, rt, h)             // the service: RPC clients, middleware
router.GeneratedRegister(h)        // the routes hz generated from the IDL
err = hertzx.Run(h, cfg.Config)    // serve, then stop gracefully
```

- **One record per request**, `http`, with `method`, `path`, `status`, `latency`,
  `client`; 5xx is an error, 4xx a warning. What a handler logs with
  `zlog.Ctx(ctx)` carries the same `trace_id`, `method` and `path`.
- **One `trace_id` from the HTTP request to the last RPC service.** With
  tracing on, every request is a server span (named like `GET /user/:id`,
  method and route); a W3C `traceparent` header makes it a child of the
  caller's span, and an `X-Trace-Id` alone that is 32 hex characters is the id
  of the trace. With tracing off, the `X-Trace-Id` is kept when it looks like
  an id (8 to 64 letters, digits, `-`, `_`; anything else never reaches the
  log), otherwise a new one is made. Either way the final `trace_id` is set on
  the response and is in the context the way `kitexx` puts it there, so a
  client made with `kitexx.ClientOptions` passes it on (with the parent-child
  relation of the spans when tracing is on).
- **A panic in a handler** is one error record with the stack, and a 500.
- **The same lifecycle and stop as an RPC service**: `hertzx.Run` (or
  `hertzx.Serve(h, rt)`) starts `rt.OnStart` components and Kafka consumers
  before taking traffic, registers through `nacosx` (with `protocol=http`) once
  the port accepts connections, and on stop leaves Nacos, keeps serving for
  `shutdown.deregister_wait`, closes the listener, gives requests in progress
  `shutdown.drain_timeout` (warning if requests outlive the drain deadline),
  and runs staged shutdown hooks and `nacosx.CloseShared`.
- **A port that is taken is a sentence**, naming the port and `service.addr`;
  Hertz itself panics with a goroutine dump.
- Hertz's own records go through zlog, `logger=hertz`.

### Nacos with `nacosx`

```go
type Dynamic struct {                       // only what may change while the service runs
    Battle struct {
        MaxLevel int `yaml:"max_level"`
    } `yaml:"battle"`
}

dyn, err := kitexx.WatchConfig[Dynamic](cfg.Config)  // data id: config_data_id, default "<service.name>.yaml"
...
if level > dyn.Get().Battle.MaxLevel {               // always the version in effect; one atomic load
```

Outside Kitex the same is `nc, err := nacosx.New(cfg.Nacos)` and
`nacosx.Watch[Dynamic](nc, "gateway.yaml")`.

- **A change in the Nacos console is in effect a moment later**, without a
  restart. Every change is a new `T`; what `Get` returned before is never
  written to, so there is nothing to lock. `dyn.OnChange(func(old, cur *Dynamic))`
  is for what has to be rebuilt rather than read (a rate limiter, a pool).
- **A bad change cannot take the service down.** Content that does not parse,
  or that `Validate() error` (optional, on `*T`) refuses, is rejected with an
  ERROR record and the version before it stays in effect; so does the last
  version when the configuration is deleted. At start the same problems stop
  the service instead: it should not start on half a configuration, nor on a
  snapshot of unknown age when Nacos does not answer.
- **The log says what changed**, key by key, with the values of keys that look
  like secrets (`password`, `secret`, `token`, `*_key`, ...) hidden, and points
  out keys the program has no field for, which is what a typo looks like:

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

  In JSON `changes` is an array of `{op, key, from, to}`.
- **Registration and discovery** for programs that are not Kitex services:
  `deregister, err := nc.Register(nacosx.Registration{Service: "gateway", Addr: ":8080"})`,
  `nc.Instances("order")`, `nc.Pick("order")` (weighted random),
  `nc.Subscribe("order", fn)`. Kitex services get both from `kitexx.Options`
  and `kitexx.ClientOptions`. Either way the log shows `registered in Nacos`,
  `service discovered` and `instances changed` with a line per instance
  (`+ 10.0.0.7:8888  weight=10`, `- 10.0.0.6:8888`).
- **An outage of Nacos is three records, not three hundred.** `nacos
  connection lost` with the SDK's first complaint as `cause`, `nacos is still
  unreachable` every 30 s, and `nacos connection restored down_for=48.7s
  sdk_records_hidden=194`. Meanwhile the service keeps the instance lists and
  configurations it has, and afterwards the SDK registers and subscribes again
  by itself.
- **The Nacos SDK logs through zlog** (`logger=nacos-sdk`) instead of into
  `nacos-sdk.log`, from `nacos.sdk_log_level` up (default `warn`; at `info`
  the SDK prints the content of every configuration, passwords included).
- **Every service says which services are alive.** At start one record,
  `services alive`, lists every service with its number of instances and their
  addresses. After that, `service online`, `service offline` and `service
  instances changed` say what came or went and, again, everything that is alive,
  so the last of these records always tells how things are:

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

  `+` came (green), `-` went (red; a service of which nothing is left keeps a row with N = 0),
  `~` is not what it was (yellow). In JSON the same is `overview: {service, changed, alive}`.

  Instances of a known service are pushed by Nacos (under a second); a service
  name that is new is found by asking for the list every 3 seconds. The watch
  has a Nacos client of its own, because the one that calls go through never
  hears that the LAST instance of a service has gone: the SDK keeps the last
  list when Nacos pushes an empty one, to protect callers from a Nacos that lost
  its data. That protection stays; only the records see through it. With the
  watch on, the calling path's own `service discovered` / `instances changed`
  go to debug. `nacos.watch_services: false` turns it off;
  `nc.WatchServices(every)` is the call for programs that are not Kitex services.
- **A laptop never ends up in a Nacos that other people use.** With
  `nacos.register: false` a service finds the others and reads its
  configuration, and is not announced: that is how a developer's machine works
  against the Nacos of the development server. Without it, the local
  environment (no `APP_ENV`) registers in a Nacos on the same machine only;
  anything else is refused at start, with the address and the way out, because
  everybody who uses that Nacos would have requests sent to the laptop.
- **What gets registered is an address callers can reach.** An empty host
  becomes the address this machine reaches Nacos from: the right one on a
  machine with a VPN or Docker networks, and 127.0.0.1 with a Nacos on the same
  machine, which survives a change of the Wi-Fi address. A container that is
  reached through the host and a mapped port sets `service.advertise`
  (`"host"` or `"host:port"`, usually `"${ADVERTISE_ADDR}"`).
- **Without Nacos** (`registry_disabled: true`, for tests and for working
  offline) configurations are files, `conf/nacos/<data id>`, and
  saving the file is a change like one in the console. Nothing is registered
  and no service is looked up: `client.WithHostPorts` says where one is.
- Lower level: `nc.Get(dataID)`, `nc.OnChange(dataID, func(content string))`,
  `nacosx.Group("other")` for a configuration in another group,
  `nacosx.Static(&Dynamic{...})` for tests, `nacosx.NewFrom` to put fake SDK
  clients underneath. `go run ./examples/nacosx` shows all of the above.

```yaml
nacos:
  addrs: ["nacos:8848"]
  namespace: ""            # namespace id; one per environment
  group: DEFAULT_GROUP     # of services and of configurations
  sdk_log_level: warn      # debug | info | warn | error
config_data_id: order.yaml # kitexx.WatchConfig; default "<service.name>.yaml"
```

### MySQL with `mysqlx`

**One framework for every service; whether MySQL is used is configuration.**
Every service's configuration has a `mysql:` section, `enabled: false` by
default. Enabled, `kitexx.NewRuntime` connects and pings *before* the service
registers in Nacos (a service whose database is not there does not start, and
says why) and hands the handle over as `rt.DB` (`*gorm.DB`). The service never
opens a connection; its repo uses the one it is given:

```go
// repo/member.go
func (r *Repo) GetMember(ctx context.Context, uid int64) (*Member, error) {
	var m Member
	err := r.db.WithContext(ctx).Where("uid = ?", uid).First(&m).Error   // WithContext: the query is a span of the request's trace
	return &m, err
}
```

Where the database is, `mysql.source` decides:

```yaml
# conf/dev.yaml, uat, prod: the deployment only says which tenant it serves
# (environment variable TENANT_CODE); the address comes from the platform
# database's datasource table, the platform database's own address from
# infra.yaml in Nacos, and every password from an environment variable
mysql:
  enabled: true
  source: platform
  role: tenant            # tenant: this tenant's database; platform: the platform database itself

# conf/local.yaml: the developer's own database
mysql:
  enabled: true
  source: static
  addr: "${MYSQL_ADDR}"   # empty: 127.0.0.1:3306
  db: tenant_a
  user: tenant_a
  password: "${MYSQL_PASSWORD}"
  max_open: 20            # pool, defaults 20 / 5 / 30m
  max_idle: 5
  conn_max_lifetime: 30m
  slow_query: 200ms       # slower than this is a warn record "mysql slow query"
  # log_values: true      # SQL records with the bound values; local only, ignored (with a warning) anywhere else
```

- **Every query is one record**, with the request's `trace_id`: debug when
  fine, warn when slow, error when it failed (a row that is not there is not
  a failure); and one span of the request's trace (the statement, without
  the values).
- **No SQL record carries a bound value** (v0.82.0): the `sql` field keeps
  its placeholders (`WHERE phone = ?`) at every level and in every
  environment, and the error text of a failed statement loses the value
  MySQL quotes in it (`Duplicate entry '?' for key 'member.uk_phone'`; the
  key and the column stay). Bound values are personal data and secrets (a
  phone number, a provider's signed callback body, an authenticator seed),
  and a failed statement is logged at error everywhere. The error a handler
  gets back is untouched: `errors.As` to the driver's error and matching on
  its text work as before. To see the values while debugging a statement,
  set `mysql.log_values: true` in `conf/local.yaml`: it is honoured on a
  developer's own machine only (`APP_ENV` local and not in takeover mode,
  whose data is the shared database's) and ignored with a warning anywhere
  else. The span of a failed statement has the same text, without the value.
  What the framework cannot cover: a handler that logs an error itself
  (`mysqlx.MaskValues(err.Error())` is the text without the value), and
  values concatenated into the statement's text instead of bound.
- **A laptop on a database that is not on it gets a WARN** (source static,
  an address that is not loopback, `APP_ENV` not set), the same kind of
  reminder as "a laptop does not register in the shared Nacos".
- **GORM, with rules**: no `AutoMigrate` (the schema comes from the
  migrations only); no associations and no `Preload` (join explicitly);
  transactions passed explicitly (`repo.WithTx(tx)`), the writes of a money
  path in one explicit transaction; `SkipDefaultTransaction` is on, one
  statement is one statement.
- **`mysqlx.Tx(ctx, r.db, func(tx *gorm.DB) error {...})`** (v0.83.0) is
  `db.Transaction` that runs the whole transaction again when MySQL rolled it
  back as the victim of a deadlock (1213), three times at most, with a WARN
  and a few random milliseconds in between. Use it where transactions that run
  at the same time write neighbouring rows: several replicas saving into one
  table, "check that it is not there, then insert". The function may run more
  than once, so everything in it goes through `tx` (no RPC, no HTTP, no Redis
  write), it assigns the outer variables anew on every run, and it returns the
  error of a failed statement (wrapped with `%w` is fine): turned into a
  business error, the deadlock is no longer recognised. A lock wait timeout
  (1205) is not retried. Inside another transaction it runs once, because the
  deadlock ended the outer one too.
- `rt` belongs to the framework: a service takes from it, never adds to it.

### Read replica: `rt.ReadDB`

Use `rt.ReadDB` for reports, large lists and exports that tolerate replication
lag. Writes, transactions and reads that must see the latest data use `rt.DB`.

```yaml
mysql:
  enabled: true
  read_addr: "${MYSQL_READ_ADDR:-}"
  read_max_open: 20
  read_max_idle: 5
  read_conn_max_lifetime: 30m
```

`read_addr` works with every `mysql.source`. The replica uses the database,
account and parameters resolved for the primary, in a separate pool whose size
does not depend on the primary pool. When `read_addr` is empty, `rt.ReadDB` is
the same handle as `rt.DB`. When it is set, every replica connection is
read-only (`transaction_read_only`), and writes through `rt.ReadDB` return an
error. If the replica is unavailable at start-up, the service does not start;
if it fails later, queries return an error and are not sent to the primary.
Both pools close on shutdown, and a shared handle closes once. For a stronger
guarantee, give the replica an account that only has read privileges.

### Schema from the models: `rt.AutoMigrate`

**The table structure lives in the project's `lib/model/mysql`, one Go struct
per table; the service that owns a table brings it up to date at start-up.**
By default, business tables need no SQL migration files and a repo has no `CREATE TABLE`
(for changes that need hand-written SQL, see [Explicit SQL migrations](#explicit-sql-migrations---migrate)):

```go
// app/app.go
func Setup(cfg *Config, rt *kitexx.Runtime) (*handler.Impl, error) {
	if err := rt.AutoMigrate(mysql.Bet{}, mysql.ExportTask{}); err != nil {   // the tables this service owns
		return nil, err
	}
	...
}
```

```go
// lib/model/mysql/bet.go: every field says its column AND its type
type Bet struct {
	ID          int64  `gorm:"column:id;type:bigint;primaryKey;autoIncrement"`
	BetNo       int64  `gorm:"column:bet_no;type:bigint;not null;uniqueIndex:uk_bet_no"`
	StakeAmount string `gorm:"column:stake_amount;type:decimal(24,3);not null"`
	SettleTime  int64  `gorm:"column:settle_time;type:bigint;not null;default:0;index:idx_bet_settle_time"`
}
func (Bet) TableName() string { return "bet" }
```

What `rt.AutoMigrate` does: creates a table that is missing; adds the columns
and indexes a table lacks; alters a column whose type, nullability or default
differs from the model (a wider varchar, a bigger integer, a new default; since v0.75.0 also a `COLLATE <name>` written in the `type:` tag, applied by AutoMigrate itself because GORM's migrator ignores collations — only towards a `*_bin` collation, the looser direction is refused like a narrowing: under it distinct keys become equal and a unique index may hold duplicates);
logs each difference it fixed (`auto migrate: bet: columns added
[settle_time]; columns altered [remark: varchar(64) -> varchar(255)]`) or that
there was nothing to do. It reads the tables in one snapshot (two
`information_schema` queries, whatever the number of tables), compares in
memory, and returns at once when nothing differs; only when something does
it takes the Redis lock (`lock:<service>:auto-migrate`, so replicas and
services starting together take turns), plans again inside it and hands
**only the tables that differ** to GORM, which compares each column itself
before altering anything. A field without an explicit `type:` is refused
before anything is touched: GORM's default types (`longtext` for a string,
`double` for a float) are not what an amount column should be.

What it deliberately does **not** do, and a person must: drop or rename a
column (GORM only adds; a rename becomes a new column next to the old one);
narrow a type (a shorter varchar, a smaller integer or a signed one made
unsigned, fewer decimal digits, text to varchar: the service refuses to start
and names the column, because the ALTER could truncate or reject rows); any
change that needs data backfilled. Those go through a hand-written migration
agreed with whoever runs the database, executed with `--migrate`.

Where it is allowed: on in `local` and `dev`, where the schema follows the
code; off in `uat` and `prod`, where it only logs what differs and the
release process runs the migration as its own step. `mysql.auto_migrate:
true|false` overrides. Under `--verify` it does nothing. In takeover mode (`devkit takeover`) it never alters the database, whatever the setting: the local instance runs on the shared dev database and its models may hold changes nobody has pushed, so it only logs what differs (push the model and deploy the service, and dev follows). A table is migrated
by one service, the one whose domain it is; the others only read it.

The framework's own tables (`outbox` for PublishTx, `delayed_task` for
delay) are created by the framework too, when the feature is on, under the
same rule (`EnsureFrameworkTables`, called by `NewRuntime`): no project
declares them.

Tests: `testx.New(t, "ser-bet", testx.WithMySQL(""), testx.WithModels(mysql.Bet{}))`
gives an empty database with the framework tables and the service's tables
from the models; no SQL migrations anywhere.

### Explicit SQL migrations: `--migrate`

`--migrate` applies versioned SQL files before a release and exits. Normal
service start-up never runs these files. The command runs before
`kitexx.NewRuntime` and `app.Setup`; it opens only the service's MySQL database.
It resolves `mysql.source` `static`, `platform` and `service` as the runtime does:
`platform` and `service` also read `infra.yaml` from Nacos, and `platform` reads
the platform's datasource table.

If `mysql.source` is `service` and the service's own database is not configured,
`--migrate`, `--migrate-baseline` and `--migrate-resolve` refuse to run before
connecting to a database. Configure the service's own database, or, if the
service needs to migrate the shared tenant database, explicitly set:

```yaml
mysql:
  source: platform
```

Normal service start-up still falls back to the shared tenant database during
the transition.

```sh
./order --migrate
./order --migrate --migrate-dir=/app/migrations
./order --migrate --migrate-lock-timeout=2m
./order --migrate-baseline=3
./order --migrate-resolve=4:applied
./order --migrate-resolve=4:retry
```

| Flag | Meaning |
|------|---------|
| `--migrate` | apply every pending migration and exit |
| `--migrate-dir=<dir>` | directory of migration files; default `./migrations`, then `migrations` next to the executable, then `../migrations` relative to the executable |
| `--migrate-lock-timeout=<duration>` | how long to wait for another migration of the same database; default `60s` |
| `--migrate-baseline=<version>` | record every migration up to this version as already applied, without executing SQL, and exit |
| `--migrate-resolve=<version>:applied` | after inspecting and completing a dirty migration by hand, mark it applied and exit |
| `--migrate-resolve=<version>:retry` | after undoing the partial changes of a dirty migration by hand, mark it pending and exit |

Files are named `<version>_<description>.up.sql`, for example
`000001_init.up.sql`, the same files `testx.WithMySQL(dir)` reads. Versions are
positive integers and run in numeric order; gaps are allowed. A file may contain
several statements separated by semicolons. The MySQL client's `DELIMITER`
command is not supported. When loading files, before connecting to a database,
the executor rejects files that are empty or contain only comments, files
that use `DELIMITER`, and files with unterminated quoted strings or identifiers. MySQL executable comments such as `/*!40101 ... */` are
preserved and sent to MySQL. Comments and `DELIMITER` text inside strings and
quoted identifiers are treated as part of those values. `*.down.sql` files are
never executed. Do not edit or
remove a migration after it was applied: the executor compares SHA-256 checksums
and refuses changed, missing or out-of-order files.

`testx.WithMySQL(dir)` also runs numbered files in numeric version order. It
continues to accept legacy test file names without a numeric version.

If the migration directory is missing or contains no `*.up.sql` files, every
migration command, including baseline and resolve, exits with an error before
connecting to a database. Normal service start-up does not read this directory.

The executor holds a MySQL `GET_LOCK`, one per database, on a single dedicated
connection for the whole command. `schema_migrations` keeps the compatible
`version` and `dirty` columns that `--verify` reads. The separate
`schema_migrations_audit` table records each attempt's version, file, SHA-256
`checksum`, `duration_ms`, `executor`, status and error. The executor defaults to
the OS user and host; set `MIGRATION_EXECUTOR` to name a pipeline or release.
The migration account needs permission to create and change the service's tables,
including these two.

If the database already has records from another migration tool
(`schema_migrations`, `flyway_schema_history`, `goose_db_version` or Liquibase's
`DATABASECHANGELOG`), the executor stops without changing anything. Check which
files that database already contains, then run `--migrate-baseline=<version>`.
When `schema_migrations` has a record, the baseline must equal its version.
A database whose tables were created by `rt.AutoMigrate` can be baselined the
same way.

MySQL commits DDL implicitly. Before each file the executor marks it dirty; if
the file fails or the process stops, the database stays dirty and later runs
refuse to continue. Inspect the database and choose one `--migrate-resolve`
action. Resolution itself executes no migration file. If the failure cannot be
recorded in `schema_migrations_audit`, the executor logs a warning; the database
remains dirty.

Every migration command is refused in takeover mode. After the migration, the
service starts as usual: in `uat` and `prod`, `rt.AutoMigrate` remains a read-only
drift check, and `--verify` checks that `schema_migrations` is not dirty.

Go programs use `mysqlx.Migrate(ctx, target, mysqlx.MigrationOptions{Dir: "migrations"})`;
the service templates call `kitexx.MigrateFlag()` and `kitexx.RunMigrate(cfg)`.

### Redis with `redisx`, and idempotent requests

The `redis:` section works like `mysql:`: `enabled`, `source: static`
(`addr`, `password`, `db`) or `source: platform` (the datasource row of kind
valkey; `db_name` is the database index), opened by the framework at start-up,
the client in `rt.Redis`.

**Idempotent requests**: the API conventions ask money and state-changing
requests to carry a `request_id`. Give the Req struct in the IDL a
`request_id` field and the method is idempotent, by the middleware
`rt.Options()` installs:

- the first call runs under a short renewed lease (self-healing in ~1 minute
  if the process crashes) and its result (pointer, slice, map, scalar, or void)
  is kept for 24 hours alongside a fingerprint of the request parameters (`request_id` max 256 bytes)
- the same id and parameters again get the kept result back without re-running
  the handler (log record `replayed`); reusing the same id with different
  parameters is refused with business code 1001
- the same id while the first call is still running: business code 1002
- an empty `request_id`: 1003
- an error from the handler drops the id, so the caller can retry; a
  business error (`errcode.Err`, a BizStatusError) too: Kitex hands it to the
  client through the RPCInfo and returns nil to the middlewares, and before
  v0.73.1 that was kept as an empty success, so a retry with the same id got
  an empty response and no error without the handler running
- `redis.enabled` false: the service refuses to start and names those
  methods (since v0.52.3); should one run anyway, every such request is
  refused with 5002; running a transfer twice is worse than refusing it

Methods without the field are untouched.

**Passing `request_id` downstream** (since v0.53.0): a handler serving a
request with a `request_id` that calls another service's write method passes
that id, or one derived from it, so a retry of the request repeats the same
downstream ids. The framework puts the incoming id into ctx (the idempotency
middleware for an RPC, `hertzx.RequestID()` from the body for a gateway,
installed by `hertzx.New`):

- `kitexx.RequestID(ctx)`: the id of the request being handled; pass it on
- `kitexx.SubRequestID(ctx, "fee")`: one id per call when one request calls
  the same method more than once (`<id>:fee`, `<id>:stake`); the part names
  the call, it is never an attempt counter
- `kitexx.WithRequestID(ctx, id)`: a job, an event consumer or a delayed
  task has no incoming id and sets one that is the same on every rerun
  (`"settle:"+matchID`, `"event:"+ev.ID`)

The client middleware `ClientRequestID` (in `ClientOptions`) checks every
such call before it is sent and refuses it, with an error and an Error
record, when:

- the id is empty
- inside a request with an id, the id is not derived from it (a fresh UUID,
  a timestamp): a retry would run the call again
- the same method is called twice with the same id in one request: the
  service would only replay the first result
- a failed call may be made again with the same id: that is the retry
  idempotency is for

`devkit lint` rule `request-id-source` catches the same at writing time: a
`RequestId` field takes its value from the request (`req.RequestId`,
`req.GetRequestId()`) or from these functions.

### Locks and caches with `redisx`

**A lock across replicas.** `redisx.WithLock(ctx, rt.Redis, "settle:"+matchID, 30*time.Second, func(ctx context.Context) error {...})` runs the function while holding the lock named in every replica of the service (key `lock:<service>:<name>`): settling one match, one member's balance change, one provider sync. A second caller gets `redisx.ErrLocked` at once, or after `redisx.Wait(2*time.Second)` of retrying. The lock is extended in the background while the function runs, so the TTL is how long a dead process keeps others out, not a limit on the work; if the lock is lost meanwhile (Redis gone, key deleted) the function's ctx is cancelled and WithLock returns `redisx.ErrLockLost`. A `sync.Mutex` in a handler locks one replica only, which is why `devkit lint` (rule `mutex`) flags it in handler and repo code, and why a hand-rolled `SetNX` is flagged too (rule `lock`). Metrics `locks_total{name,result}`, `lock_wait_seconds`.

**A read-through cache.** `members := redisx.NewCache[repo.Member](rt.Redis, "member", 5*time.Minute).Negative(repo.ErrMemberNotFound, 30*time.Second)`, then `m, err := members.Get(ctx, id, func(ctx) (repo.Member, error) { return r.load(ctx, id) })`: the cached copy (key `cache:<service>:member:<id>`, JSON) or the loader, run once per key per process at a time so a hot key does not stampede the database, stored for the TTL ± 10%. `Negative` remembers a not-found for a short while. Writes call `members.Del(ctx, id)` after their transaction commits (deleting before it lets a concurrent read put the old value back). Redis being down turns Get into a plain loader call, warned once a minute: a cache is an optimisation, never the source of truth. With `rt.Redis` nil (redis off) the same. A type that changes shape gets a new cache name. Metric `cache_requests_total{name,result}` (hit, miss, negative, error).

### Statistics buffer: `redisx.StatBuffer`

`rt.NewStatBuffer` aggregates counters in Redis with `HINCRBY` and writes them
to the primary MySQL database in batches. Create it once in `app.Setup`; it
starts immediately and flushes on shutdown.

**StatBuffer is for statistics only** (views, clicks, impressions). Do not use
it for financial ledgers, balances or other records that require the durability
of a direct database transaction.

```go
// app/app.go: mysql.enabled and redis.enabled
views, err := rt.NewStatBuffer(kitexx.StatBufferOptions{
    StatBufferOptions: redisx.StatBufferOptions{
        Name:          "views",
        FlushInterval: 5 * time.Second, // default 5s
        Threshold:     1000,            // default 1000 increments
    },
})
if err != nil {
    return nil, err
}

// handler or repo
err = views.Incr(ctx, "item:42")       // +1
err = views.Add(ctx, "item:42", 3)     // +3; negative values subtract
```

- A flush runs every `FlushInterval`, when `Threshold` increments have been
  recorded, and when the active buffer has `FieldThreshold` distinct keys
  (default 1000). `Flush(ctx)` flushes manually.
- Before extracting a batch, a flush takes a renewable Redis lease shared by all
  replicas of the buffer. Only the holder releases it; if the holder dies, the
  lease expires. A background flush skips when another replica holds the lease.
  `Flush(ctx)` waits for the lease until `ctx` ends and returns an error if it
  cannot acquire it.
- `FlushTimeout` bounds a background flush (default 10s). When a batch with at
  least `FieldThreshold` keys fails, retries double the timeout, up to eight
  times `FlushTimeout`. After a failed background flush, the next attempt waits
  `FlushInterval` (default 5s); consecutive failures double this wait, up to
  one minute or `FlushInterval`, whichever is longer. A successful flush resets
  the wait. `Flush(ctx)` and the final flush on shutdown run without this wait.
- Metrics: `stat_buffer_flush_total{buffer,status}` (`success`, `error`,
  `skipped`), `stat_buffer_flush_duration_seconds{buffer}` and
  `stat_buffer_batch_size{buffer}` (number of keys). `buffer` is the configured
  `Name`; after 100 distinct names, further names are recorded as `other`.
- A Lua script atomically moves the increments into a pending batch with a
  unique id. New increments continue to accumulate separately.
- MySQL records the batch id in `stat_buffer_batches` and adds the increments
  to `stat_counters` (`buffer_name`, `stat_key`, `value`, `updated_at`) in one
  transaction. The pending batch is deleted from Redis only after that commit.
  After a failure or a crash, the same batch is retried and applied once.
- On shutdown the buffer flushes after service cleanup hooks and before Redis
  and MySQL close. `Close` allows time based on `FlushTimeout`; the runtime
  passes its shutdown budget to the buffer. Half of that time is reserved for
  the final flush: a background flush still running is cancelled, and the final
  flush retries its pending batch, waiting for another replica if necessary.
  If that flush fails, the data remains in Redis. `Stop()` cancels an active
  background flush and leaves the increments in Redis.
- `buffer_name` is `<service>:<name>`; `b.Name()` returns it. Keys are 1 to 255
  characters and case-sensitive. With dynamic tenants, include the tenant in
  the key.
- Local and dev create the two tables when the buffer is created. In uat and
  prod, run `kitexx.StatBatchesDDL` and `kitexx.StatCountersDDL` with
  `--migrate` first. New tables index `(buffer_name, created_at)` for cleanup.
  Existing tables keep working; to add this index to a table created with the
  earlier index, run `ALTER TABLE stat_buffer_batches DROP INDEX idx_stat_buffer_batches_created, ADD INDEX idx_stat_buffer_batches_buffer_created (buffer_name, created_at);`
- `--verify` and takeover mode do not start background flushing. In takeover
  mode, recorded increments remain in Redis for the deployed service.
- `stat_buffer_batches` keeps one row per batch. The runtime deletes rows older
  than `kitexx.StatBufferOptions.BatchRetention` (default 30 days) in chunks of
  500, starting one to one and a half minutes after the buffer starts and then hourly. A negative
  `BatchRetention` disables this cleanup. Before deleting, cleanup checks Redis
  and keeps any batch that is still pending; if Redis cannot be read within
  3 seconds, it deletes nothing. The database account needs `DELETE` on `stat_buffer_batches`.
- Redis must persist its data and must not evict these keys for the buffered
  increments to survive a Redis failure.

To write into your own InnoDB tables, set `Write`. It runs in the same
transaction that records the batch id and must use only `tx`:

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

### Sliding window limits: `redisx.SlidingLimiter`

`redisx.SlidingLimiter` limits requests by any combination of dimensions, such
as tenant and user, account name or resource id. Create it once in `app.Setup`
(requires `redis.enabled: true`). It is optional and works in addition to the
existing per-IP fixed-window limits of `hertzx.Guard`.

```go
limiter, err := redisx.NewSlidingLimiter(rt.Redis, redisx.SlidingLimiterOptions{
    Name:          "generate",
    Window:        time.Minute,
    Limit:         10,
    FailurePolicy: redisx.FailClosed, // default; or redisx.FailOpen
})
if err != nil {
    return err
}

// handler or repo
res, err := limiter.Allow(ctx, kitexx.TenantID(ctx), strconv.FormatInt(uid, 10))
if err != nil {
    // Redis failed under fail-closed, or the input or context is invalid.
    return err
}
if !res.Allowed {
    // Retry after res.RetryAfterSeconds seconds.
}
// res.Remaining: requests this key may still make.
```

- Each accepted request is stored in a Redis sorted set. One Lua script reads
  the Redis server's `TIME`, removes entries older than `Window`, and records
  the request if fewer than `Limit` remain. All replicas therefore share one
  clock and one count. Refused requests are not stored.
- `Allow` takes one or more dimensions. They are encoded with their lengths, so
  different combinations remain distinct. Normalize account names (for example
  trim and lowercase) before using them. Include the tenant when the service
  serves several tenants.
- Each call uses one key, `sliding:{<sha256>}`, whose hash tag spreads keys
  across Redis Cluster slots. The key expires after `Window`. The constructor
  accepts `*redis.Client`, `*redis.ClusterClient` and other `redis.Scripter`
  clients.
- `FailurePolicy`: `redisx.FailClosed` (default) returns an error wrapping
  `redisx.ErrSlidingLimiterUnavailable` when Redis fails. `redisx.FailOpen`
  allows the request and returns no error. Both set `res.Degraded`. A nil Redis
  client is treated the same way. Use fail-closed for login, payments and other
  sensitive operations. `Timeout` bounds the Redis call (default 150ms).
  If the caller's context is canceled or reaches its deadline, `Allow` returns
  that context's error under either policy and does not count a degradation.
- All replicas must use the same `Name`, `Window` and `Limit` for one limiter.
  Memory grows with the number of accepted requests per window, so this limiter
  suits moderate limits per user or resource.
- Metrics: `sliding_limit_rejected_total{limiter}` and
  `sliding_limit_degraded_total{limiter,policy}`. `limiter` is the fixed
  `Name`; dimensions never become labels. After 100 distinct limiter names,
  further names are recorded as `other`.

HTTP routes use `hertzx.SlidingLimit`. Attach it to a route, or return it from
`router/*/middleware.go` in a generated service. With `hertzx.SlidingLimitUser`,
the middleware must run after `hertzx.RequireLogin`:

```go
mw, err := hertzx.SlidingLimit(limiter, hertzx.SlidingLimitUser)
if err != nil {
    return err
}
h.POST("/v1/generate", mw, generateHandler)

// A custom dimension, for example a resource id:
resourceMW, err := hertzx.SlidingLimit(limiter, func(ctx context.Context, c *app.RequestContext) ([]string, error) {
    return []string{kitexx.TenantID(ctx), c.Param("id")}, nil
})
```

`hertzx.SlidingLimitUser` uses the verified tenant, realm and user, and answers
401 without a login. With dynamic tenants, a request without a tenant answers
500 and logs an error: the tenant middleware is missing or runs too late.
A key function error or an empty key answers 400. Over the
limit is 429 with code 1008 and `Retry-After`; fail-closed is 503 with code 5001.
Responses carry `X-RateLimit-Limit` and `X-RateLimit-Remaining` when Redis
answered; with chained limiters these headers describe the last limiter that
ran. `hertzx.SlidingLimitResult(c)` returns that decision to the handler.
When the request context is canceled, the middleware stops the request with
status 499; a deadline still answers 503. A 429 rejection logs a warning with
the limiter name, route pattern and `Retry-After`, at most once every ten
seconds per limiter. Every rejection is still counted in the metrics.

### Events with `kafkax`

The `kafka:` section follows the pattern (`enabled`; `source static` with
`brokers`, or `source platform`, the datasource row of kind kafka); the
client is `rt.Kafka`.

**Publish**: `rt.Kafka.Publish(ctx, "events.member", "42", "member.updated",
data)`: topic, key (the entity's id, so its events stay in order), event
type, data. The framework wraps the standard envelope `{id, type, tenant_id,
time, data}`, puts the trace of ctx into the headers and returns once the
cluster has acknowledged.

**Consume**: in `app.Setup`, `rt.Kafka.Subscribe("events.member", func(ctx,
ev *kafkax.Event) error { ... })`; the consumer group is the service's name.
The framework starts the consumers once the server is up (`rt.Run`) and
stops them first on the way out. Every message is a span of the producer's
trace and a record with its trace_id; a handler error is retried 3 times
(`kafka.max_retries`) and then the message goes to `<topic>.dlq` (the error
in a header) and consumption goes on; a panic is treated the same. At least
once: a handler is to be idempotent (deduplicate by `ev.ID`, or be
idempotent by nature).

Event and topic naming is in the idl repository's README.

#### Consumers see each event once

Kafka and the outbox deliver at least once, so the same event can reach a consumer twice (a rebalance, a replay, a relay retry). With Redis the framework skips an event id the service already handled. The key `dedupe:<service>:<topic>:<event id>` has two states (since v0.82.0): while the handler runs it is a claim, `p:<instance>`, that lasts `kafka.dedupe.inflight_ttl` (60s, at least 5s) and is renewed by the consumer that holds it; only after the handler has returned nil it becomes `1`, handled, for `kafka.dedupe.ttl` (24h). A delivery of a handled id is logged, counted (`kafka_events_handled_total{result="duplicate"}`) and committed without running the handler. A handler that fails gives its claim back (and parks the event), so the next delivery or a replay from the dead-letter queue runs it. A consumer that is killed in the middle of a handler (kill -9, out of memory) leaves a claim nobody renews: the redelivered event waits until it has run out and is then handled again. Until v0.82.0 the key was written as handled *before* the handler ran, and such an event was skipped as a duplicate and lost. **So a handler must be able to run again for an event whose first run was cut short.** Two consumers that hold the same event at the same moment (one was thrown out of the group while its handler was still running) do not run it side by side: the second waits for the first to finish (duplicate), to fail or to die (it runs the event), and takes the event over, with a warning, when the claim is still being renewed after twice the in-flight TTL. `kafka.dedupe.enabled: false` turns it off; without Redis there is no dedupe and a warning says so; a Redis error lets the event through. Handlers stay idempotent for the cases this cannot cover (a run cut short, two producers publishing the same business fact under different ids).

#### Events in a transaction: the outbox

An event that belongs with a database change goes through the outbox, not through `Publish`: inside the transaction, `rt.Kafka.PublishTx(ctx, tx, "events.wallet", id, "wallet.debited", data)` writes the event into the service's `outbox` table (the project's migrations create it; `kafkax.OutboxDDL` is the schema). The transaction commits both the change and the event, or neither; a relay in the same process (on automatically when the service has Kafka and MySQL, `kafka.outbox.enabled: false` turns it off) publishes the rows right after, with the same envelope as `Publish` and the trace of the request that queued them. Delivery is at least once with a stable event id, so consumers deduplicate on `ev.ID` as before. A row that fails to publish is retried with backoff (1s, 2s, ... 5 minutes; `attempts`, `last_error`, `next_attempt_at` in the table), one bad topic never blocks the others; replicas share the work (`FOR UPDATE SKIP LOCKED`). Sent rows stay for `kafka.outbox.retention` (7 days) and are then deleted. Metrics: `kafka_outbox_pending`, `kafka_outbox_oldest_age_seconds` (alert on it), `kafka_outbox_published_total{topic,status}`. `devkit lint` (rule `outbox`) refuses a direct `Publish` in code that also runs a transaction.

#### Dead letters and lag

A message whose handler kept failing sits in `<topic>.dlq` with the error in a header. `<binary> --dlq list` shows what is pending in every dead-letter queue of the topics the service subscribes (offset, time, key, event type and id, error); `--dlq show <topic> <offset>` prints one in full; `--dlq replay <topic>` runs the handler registered for the topic on every pending message **in this process**, as the original record (key, value, trace headers) with a `replayed-from` header, with the same dedupe and retries as consumption, and marks the ones that succeed done; one that still fails stays pending (nothing is parked again, nothing is published), the partition's position stops in front of it and the command exits non-zero; `--dlq replay <topic> <offset>` runs one (marked done when it is the first pending message of its partition); `--dlq drop <topic>` marks them done without running them. A replay publishes nothing to the source topic (since v0.72.0): a consumer needs no write permission on it, and the other consumers of the topic are not made to process the message again. When several services park into the same `<topic>.dlq`, `list` marks the others' records `(parked by <service>)` and `replay` runs only this service's own, skipping theirs (each replays in its own pod). "Pending" is what the tool's own consumer group (`<service>-dlq`) has not committed past, so the queue stays append-only. In a deployment it runs inside the service's pod: `kubectl -n <ns> exec deploy/<service> -- /app/<service> --dlq list`; `make dlq ARGS="list"` on a developer's machine. Deploy the fix before replaying. The consumers also publish `kafka_consumer_lag{topic}` (records behind the end of the topic after each poll) and `kafka_events_handled_total{result="dlq"}` counts what was parked; the deployment alerts on both.

### Run something once at a time: `delayx`

A function that must run at a chosen moment (cancel an order still unpaid in 15 minutes, close betting at kick-off, retry a payout in an hour) is a delayed task, not a `time.AfterFunc` (lost when the process restarts) and not a cron sweep (a minute of lag and a full scan). Inside the transaction of the change that needs it, `rt.Delay.Schedule(ctx, tx, "order.cancel-unpaid", orderNo, time.Now().Add(15*time.Minute), payload)` writes a row into the service's `delayed_task` table (the project's migrations create it; `delayx.DDL` is the schema): the order and its cancellation task exist together or not at all. `app.Setup` registers the function of each kind once, `rt.Delay.Handle("order.cancel-unpaid", func(ctx, t *delayx.Task) error {...})`; the scheduler in the same process (on automatically when the service has MySQL and registered a handler, `delay.enabled: false` turns it off) claims due rows (`FOR UPDATE SKIP LOCKED`, replicas share the work) and runs them, within one poll interval (1s) of their time. `rt.Delay.Cancel(ctx, tx, kind, key)` drops a pending task (the order was paid). Delivery is at least once (a crash mid-run reruns the task), so a handler is idempotent: it re-reads the state first ("is the order still unpaid?") and returns nil when there is nothing left to do. A handler that returns an error is retried with backoff (1m, 2m, 4m ... 1h) up to `delay.max_attempts` (5), then the task is `failed` with `last_error` and counted in `delay_tasks_failed` (alert on it); `delay_tasks_overdue_seconds` is how late the oldest due task is, `delay_tasks_run_total{kind,result}` the outcomes. Done rows are kept `delay.retention` (7 days). The post-deploy check `delay` fails when a task is more than two minutes overdue or failed for good. `devkit lint` (rule `delay`) refuses `time.AfterFunc` / `time.NewTimer` in service code. Repeating work (a nightly report) is a job (`jobx`), not a delayed task.

Work that takes minutes (exporting a table of a few hundred thousand rows, a reconciliation round) is a delayed task too, registered with options: `rt.Delay.Handle("export.run", h.OnExportRun, delayx.Long(), delayx.Timeout(30*time.Minute))`. A `Long()` kind runs in the long-task pool (`delay.long_workers` at once per replica, default 1) instead of the poller, so the short tasks of the service never wait behind it; when the pool is full the rest stay pending and a replica with room claims them. `Timeout(d)` replaces `delay.timeout` (60s) for that kind: ctx ends at d, and what the handler returns still decides whether there is a retry (an export that should count a timeout as final marks its own row failed and returns nil). Every running task refreshes `locked_at` on its row every `delay.heartbeat` (30s); only a row without a heartbeat for three intervals (the process died) is claimed again, so a long run is never rerun by another replica for taking long. `rt.Delay.Abort(ctx, tx, kind, key)` stops a task: a pending one is cancelled, a running one has its ctx ended at once in this process and at the next heartbeat on another replica; the handler tells an abort from a timeout with `context.Cause(ctx) == delayx.ErrAborted`. When the service stops, the ctx of a run in progress ends (cause `delayx.ErrShutdown`) and the task goes back to pending with `run_at` now, without counting an attempt, so the new replica picks it up at once; a handler that works in chunks and checks `ctx.Err()` between them loses little. In tests `rt.RunDue()` returns after the long tasks have finished too.

### Unique ids with `idx`

A bet number, an order or statement number is `rt.ID.Next()`: a 53-bit integer, unique across every replica of the service, ordered by time to the millisecond, and no count anyone can read off. 53 bits so that the id is exact everywhere it travels: a JSON number, a JavaScript Number (whose integers end at 2^53), a Go int64, a BIGINT column; the 64-bit snowflake has to be carried as a string past the gateway and breaks wherever someone forgets, and at our scale the extra bits buy nothing. The high 41 bits are milliseconds since 2026-01-01 (good until 2095); the low 12 are split by `id.instance_bits` between replicas and ids per millisecond (default 5 + 7: 32 replicas of a service, 128 ids a millisecond each, 128k a second; a project with few replicas and many ids sets 3 + 9; the split can change later, the time bits keep old and new ids apart). The instance number is leased in Redis (`idx:<service>:<n>`, renewed in the background, released at shutdown) so replicas never share one; without Redis it is `INSTANCE_ID`; without either, only a local run falls back to a hostname hash (with a warning), a deployment gets `idx.ErrNoInstance` from `Next` (a panic the recovery middleware turns into a failed request) rather than a possible duplicate. The same goes for a lease that is no longer certain: when Redis has not answered for 80 seconds, `Next` refuses (`idx.ErrLeaseLost`) until it does. A number nobody gave back (the first start of a service in an environment, or a Redis that lost its data) may still be used by a replica that does not know yet, so the start then waits ten seconds before the first id; a normal release does not wait. `rt.ID.NextContext(ctx)` returns the reason as an error instead of panicking. Gateway IDLs write `i64 bet_no` like RPC IDLs. `idx.Time(id)` is when it was made. Ids are not secrets: a handler that reads a bet checks it belongs to the login's uid. Auto-increment stays for rows nobody quotes (members, roles); the generator is for numbers that leave the system.

### Reports with `starrocksx`

`report.enabled` opens the StarRocks database `report` as `rt.Report`: the CDC copy of the business tables (MySQL binlog → Canal → Redpanda → Routine Load), a few seconds behind, for reports, statistics, back-office lists over large ranges and exports. Only the report service turns it on (`devkit lint`, rule `report-only`, with `report_service` in devkit.yaml): it is a copy, so nothing that decides anything reads it; that reads MySQL through the service owning the table. The handle is query only: `rt.Report.Query(ctx, &rows, "SELECT status, COUNT(*) AS n FROM member WHERE tenant_id = :tenant GROUP BY status")` scans into a slice of structs (columns by `db` tag or snake_case field name) or scalars, `QueryRow` one row (`sql.ErrNoRows` when none). Every query names the tenant with `:tenant`, which the handle fills with this deployment's tenant and refuses to run without; a query has `report.timeout` (30s) and `report.max_rows` (10000; page or aggregate beyond). Source platform reads the `starrocks` section of infra.yaml in Nacos (the read-only `report` account's password comes from the environment variable named there). StarRocks speaks the MySQL protocol, so the MySQL driver and a MySQL server stand in for tests. Metrics `report_queries_total{status}`, `report_query_duration_seconds`.

### Push with `centrifugox`

The `centrifugo:` section: `enabled`; `source static` with `api_addr`,
`api_key`, `token_secret`, or `source platform`, the address from
`infra.yaml` in Nacos and the secrets from the environment variables it
names. The client is `rt.Centrifugo`.

- `rt.Centrifugo.UserChannel(uid)` is the channel of one member (`user:<uid>`); use it instead of formatting the string
- `rt.Centrifugo.Publish(ctx, "user:42", data)`: to the clients subscribed
  to that channel; a span of the trace
- `rt.Centrifugo.ConnectionToken("42")`: the JWT a logged-in member connects
  with (HS256, `token_ttl` default 24h), returned by the gateway with the
  login; Centrifugo then knows who the connection is, and a service can push
  to `user:<id>`. The token always carries `user:<uid>` first, then the extra
  channels given (`ConnectionToken("42", "content:"+tenant)` also gets the
  member the broadcasts)
- `rt.Centrifugo.ConnectionTokenChannels(subject, channels...)`: a token with
  exactly the channels listed, no `user:` added. For connections that are not
  members, such as agents: an agent's numeric id may collide with a member's,
  and `ConnectionToken` would subscribe the agent to the member's `user:`
  channel. Centrifugo treats the subject as the user everywhere (presence,
  disconnecting a user, per-user connection limits), so give a non-member a
  subject that cannot be a member's, `agent:42` rather than the bare id:
  `ConnectionTokenChannels("agent:"+uid, "agent:"+uid, "agent_content:"+tenant)`
- `History(ctx, channel, n)`: the last messages of a channel (when the
  namespace keeps history), for tests and reconnecting clients

### Files with `s3x`

```yaml
s3:
  enabled: true
  source: platform      # dev / uat / prod: the datasource row of kind s3 (endpoint, buckets, public address, key variables)
  # source: static      # a laptop: the project's local stack (local/local.sh up --full: SeaweedFS on 8333 with both buckets)
  # endpoint: "http://127.0.0.1:8333"
  # bucket: sportsbook-local-assets          # private: documents, exports; out through PresignGet
  # public_bucket: sportsbook-local-public   # anyone may read: avatars, banners, logos; out as plain URLs
  # public_endpoint: "http://127.0.0.1:8333" # the S3 address browsers reach (default: endpoint)
  # public_url: ""                           # a CDN in front of the public bucket, instead of <public_endpoint>/<public_bucket>
  # prefix: ser-user    # default: the service name; every key lives under it, in both buckets
```

```go
// Private files (rt.S3): the service and the owner see them; a client gets a URL with a lifetime.
err  := rt.S3.Put(ctx, "kyc/42/front.jpg", file, "image/jpeg")
data, err := rt.S3.GetBytes(ctx, "kyc/42/front.jpg")                    // Get streams, Stat gives size and type, PutBytes takes []byte
url, err  := rt.S3.PresignGet(ctx, "exports/2026-10.xlsx", 10*time.Minute)   // the client downloads directly
url, err  := rt.S3.PresignPut(ctx, "kyc/42/front.jpg", "image/jpeg", 5*time.Minute) // the client uploads directly, then sends the key
objs, err := rt.S3.List(ctx, "kyc/42", 100)
err  = rt.S3.Delete(ctx, "kyc/42/front.jpg")
// Public files (rt.S3.Public(), nil without a public bucket): what a browser shows.
pub := rt.S3.Public()
url, err  := pub.PresignPut(ctx, "avatars/42.png", "image/png", 5*time.Minute)   // the upload link; the client PUTs, then sends the key
resp.AvatarUrl = pub.URL(row.AvatarKey)                                  // "http://s3.example.com/sportsbook-dev-public/ser-member/avatars/42.png"
```

Two buckets per deployment, one prefix per service (default the service
name) in both, so services never touch each other's files; keys are paths
like "avatars/42.png". **The database stores the key, never a URL**
(`avatar_key`, not `avatar_url`): the URL is built when the response is
written, from the configuration, so a new domain, bucket or CDN changes no
row. A response carries `<name>_url` (`URL` for a public file, `PresignGet`
for a private one), a write request carries `<name>_key`. Uploads never go
through a gateway (its body limit is 1 MiB): `PresignPut` gives the client
a link to PUT to. A missing object is `s3x.ErrNotFound`. `rt.S3.Raw()` is
the AWS SDK client for the rest. Every call is a client span (`s3.<op>`), a debug record and
`s3_requests_total{op, status}` / `s3_request_duration_seconds`. `Get` bounds
both response headers and per-read idle time by `s3.timeout` and `ctx`,
`GetBytes` bounds the whole download, and `List(ctx, "", limit)` lists from the
service's root prefix and paginates automatically up to `limit` (default 1000). The dev
credentials are the SeaweedFS admin identity in `app-datasources`
(S3_ACCESS_KEY_ID / S3_SECRET_ACCESS_KEY); production gets an identity of
its own with access to that bucket only.

#### Multipart uploads, object headers and ranges

```go
opts := []s3x.PutOption{
    s3x.WithCacheControl("public, max-age=31536000, immutable"),
    s3x.WithContentDisposition(`attachment; filename="video.mp4"`),
    s3x.WithMetadata(map[string]string{"owner": "42"}),
}
err := rt.S3.PutBytes(ctx, "video/42/cover.jpg", data, "image/jpeg", opts...)
// Put and PresignPut take the same optional arguments.
// With PutOption values, use PresignPutRequest: it returns the signed headers
// the client must send. PresignPut returns only the URL.
upload, err := rt.S3.PresignPutRequest(ctx, "video/42/cover.jpg", "image/jpeg", 5*time.Minute, opts...)

id, err := rt.S3.InitMultipart(ctx, "video/42/file.mp4", "video/mp4", opts...)
partURL, err := rt.S3.PresignUploadPart(ctx, "video/42/file.mp4", id, 1, 15*time.Minute)
// The client PUTs the part and keeps the response's ETag.
// To resume, list the parts already uploaded.
parts, err := rt.S3.ListParts(ctx, "video/42/file.mp4", id)
obj, err := rt.S3.CompleteMultipart(ctx, "video/42/file.mp4", id, parts)
// Or discard an unfinished upload:
err = rt.S3.AbortMultipart(ctx, "video/42/file.mp4", id)

body, info, err := rt.S3.RangeGet(ctx, "video/42/file.mp4", 0, 1023) // inclusive; end -1 reads to the end
```

Part numbers are 1 to 10000. On Amazon S3 every part except the last must be
at least 5 MiB. Store the upload id on the server together with the key and the
user, and check that record before signing, listing, completing or aborting.
For browser uploads, the bucket's CORS rules must allow PUT and expose the
`ETag` header. Configure a bucket lifecycle rule to remove abandoned uploads.
`AbortMultipart` succeeds when the upload no longer exists. The object returned
by `CompleteMultipart` contains the key and ETag; use `Stat` for its size.

`Get`, `RangeGet` and `Stat` return the stored headers and metadata. Keys with
`.` or `..` segments are refused by every operation. SeaweedFS 3.80 does not
retain `Cache-Control` and `Content-Disposition` set on multipart uploads;
single uploads retain them.

#### Signed CDN lines

```yaml
s3:
  cdn:
    lines:
      - name: main
        base_url: https://cdn.example.com
        mode: path                 # path (default) or query
        secret_env: CDN_SIGNING_SECRET
        weight: 3                  # default 1; 0 disables the line
        regions: [cn]              # empty: every region
      - name: backup
        base_url: https://cdn-backup.example.com
        mode: query
        secret_env: CDN_BACKUP_SIGNING_SECRET
        backup: true
```

```go
u, err := rt.S3.SignedURL("video/42/master.m3u8", "cn", 10*time.Minute)
// u.URL, u.Line
all, err := rt.S3.SignedURLs("video/42/master.m3u8", "cn", 10*time.Minute) // selected line, then alternatives
key, err := rt.S3.CDN().Verify(r.URL.RequestURI())                              // at the origin: full key
```

`s3.cdn` works with both `static` and `platform` sources. Lines serve the
private bucket; set `public: true` on a line in front of the public bucket and
use `rt.S3.Public()`. The secret (at least 16 bytes) comes from `secret_env` or
`secret`. Every line must point to the same bucket: the URL contains the
service prefix and the key.
The HMAC signature covers neither the host nor the base path. Primary and
backup lines that serve the same content may share a secret; lines that serve
different content must use different secrets.

`CDN.Sign` returns the first successful URL of `CDN.SignAll`, trying the next
eligible line when a line cannot sign the request.

Lines are ordered as: region-specific primary lines, then global primary lines,
then region-specific backup lines, then global backup lines. Within each group
a line is selected by weight. Setting `force_backup: true` promotes backup
lines ahead of primary lines (`backupSpecific → backupGlobal → primarySpecific → primaryGlobal`).
The server does not probe CDN health; `SignedURLs` gives the client
alternatives for failover.

For a provider's own scheme, implement `s3x.LineSigner` and assign custom mode
builders to `cfg.S3.CDN.Factories` (`yaml:"-"`) **before calling `kitexx.NewRuntime`**
so `Config.Validate` and `Open` recognize the custom `mode` at startup (also
accepted by `CDNConfig.Build`), or call `rt.S3.SignWith` / `s3x.NewCDNWithConfig`.
At runtime, `rt.S3.SetCDN(cdn)` and `rt.S3.SetCDNs(privateCDN, publicCDN)` swap
the active CDN lines atomically.

A path-signed URL is
`<base_url>/_signed/<expires>.<depth>.<hmac>/<prefix>/<directory>/<file>`.
It authorizes the directory containing the object, so relative HLS playlists
and segments inherit the token. `s3x.WithDirectory("video/42")` chooses an
ancestor directory. Path signing refuses to authorize the whole service prefix;
use query signing for an object directly under it. A query-signed URL
authorizes exactly one object.

The CDN edge or the origin must verify the signature before serving content,
and the edge must remove `/_signed/<token>` when fetching from the origin.
`s3x.VerifyPathSignature` and `s3x.VerifyQuerySignature` verify with an
`s3x.HMACConfig`. The HMAC-SHA256 input is the sequence
`devkit-s3x-v1`, mode (`path` or `query`), service prefix, scope, expiry, each
encoded as `<byte length>:<value>`; the scope is the full directory without a
trailing slash for path signing and the full object key for query signing, and
the expiry is Unix seconds. Verification refuses query parameters that are not
part of the signature. Path signatures refuse every query parameter by default;
`s3x.HMACConfig.AllowedPathQuery` lists harmless parameter names to accept.
Configure the CDN not to serve cached private
content before verifying the token. For a provider's own scheme, implement
`s3x.LineSigner` and call `rt.S3.SignWith`, or build `s3x.NewCDN`.

### External APIs with `httpx`

```yaml
providers:
  odds-feed:
    base_url: "https://api.vendor.com"
    timeout: 3s                       # one attempt; default 5s
    retries: 2                        # default 2; GET/HEAD/OPTIONS/PUT/DELETE only, on network errors, 429 and 5xx
    headers:
      X-Api-Key: "${ODDS_FEED_API_KEY}"   # the secret is in the environment, never in the file
```

```go
odds := rt.Provider("odds-feed")        // in app.Setup; a name that is not configured panics there
var out OddsResp
err := odds.GetJSON(ctx, "/v1/odds?match=123", &out)
err  = odds.PostJSON(ctx, "/v1/payout", req, &resp)   // a POST is never retried by the framework
odds.R().SetContext(ctx).SetQueryParam(...)           // anything else: it is a *resty.Client
```

Authentication is configuration too, `auth:` under the provider:

```yaml
    auth: {type: bearer, token: "${ODDS_FEED_TOKEN}"}
    auth: {type: basic, username: "${PAY_USER}", password: "${PAY_PASS}"}
    auth: {type: oauth2, token_url: "https://id.vendor.com/token", client_id: "${PAY_CLIENT_ID}", client_secret: "${PAY_CLIENT_SECRET}"}
    auth: {type: hmac-sha256, secret: "${PAY_HMAC_SECRET}", header: X-Signature, payload: "{method}\n{path}\n{timestamp}\n{body}"}
    auth: {type: custom}        # the vendor's own scheme: a Signer the integration sets
```

oauth2 is the client-credentials flow with the token cached and refreshed.
hmac-sha256 signs a payload template ({method} {path} {query} {timestamp}
{body}) and sends the timestamp in `timestamp_header` (default
X-Timestamp); `encoding` hex or base64. For a scheme none of these fit,
`type: custom` and in app.Setup `rt.Provider("pay").UseSigner(paysig.Sign)`,
where `Sign(req *http.Request, body []byte) error` is a plain function in
the integration's package that sets the vendor's headers; it runs on every
attempt, with the body already read for it. Secrets come from the
environment in every case: the deployment injects the `provider-secrets`
Secret into every service, one variable per secret, named
`<PROVIDER>_<FIELD>` (ODDS_FEED_API_KEY); the integration says which names
it needs, the operator fills them in.

Two guards sit under every call, raw `R()` calls included. `max_concurrent`
(default 64) caps the calls in flight to one provider; the rest wait within
their timeout. A circuit breaker opens after `breaker_failures` consecutive
failed attempts (network error, 429, 5xx; default 5) and for
`breaker_open_for` (default 30s) every call fails at once with
`httpx.ErrCircuitOpen` instead of waiting out its timeouts; then one probe
is let through and the circuit closes on success. State changes are logged
and `http_client_breaker_state` / `http_client_rejected_total` count them.
The connection pool keeps 100 idle connections per host (Go's default of 2
would mean a TLS handshake for most calls to a vendor polled often).
`deny_private_hosts: true` (v0.80.0, off by default) refuses, at the dialer,
a connection to a loopback, private (100.64/10 included), link-local (the
cloud metadata address included), multicast or unspecified address
(`httpx.ErrPrivateHost`, nothing sent). Turn it on for a provider whose
request URL comes from data (a payment channel's gateway address entered in
the back office, a venue's api_url): otherwise whoever can edit that address
can make the service call, signed, anything it can reach. The address judged
is the one DNS resolved, so a name pointing into the cluster is refused too;
when `deny_private_hosts` is on, environment proxies (`HTTP_PROXY` /
`HTTPS_PROXY`) are disabled for that provider so the target host itself is
always resolved and checked. `max_response_bytes` caps buffered responses at
10 MiB by default (`< 0` disables the cap, `httpx.ErrResponseTooLarge` when
exceeded); non-`GET`/`HEAD` requests do not follow redirects, `GET`/`HEAD`
strip credentials and static headers on cross-host or `https -> http` hops,
`auth:` signs only the provider's own `scheme + host`, cookie jars are disabled
by default, and `c.Redact(err)` masks query parameters and registered secrets
on raw `R()` errors.

The worst case of one call is (retries + 1) attempts of up to `timeout`
each plus the waits between them, about 16s with the defaults; a handler
that cannot wait that long gives its ctx a deadline. `debug: true` logs
every request and response with headers and bodies, on a developer's
machine only (APP_ENV local); a deployment ignores it with a warning.

Every call carries the trace (a client span `GET odds-feed /v1/odds`, the
W3C traceparent in the request), writes one record with the trace_id
(provider, method, path without the query string, status, latency,
attempt; never headers or bodies; query parameter values in error text are masked as `***`, since vendors keep API keys there, and the error handed back to the caller is masked the same way; a secret the vendor wants elsewhere in the URL is registered once with `c.Secret(token)` and masked wherever the query values are, in the span's URL too), and counts
`http_client_requests_total{provider, http_method, status}` /
`http_client_duration_seconds`. A non-2xx answer is a `*httpx.StatusError`
with the status and the first bytes of the body. Only the business
namespaces are cut off from the internet, so a service with `providers:`
must be deployed to the `-provider` namespace: `NewRuntime` refuses to start
otherwise (it reads `POD_NAMESPACE`) and says where to move it.

### Callbacks with `webhookx`

The other direction: the provider calls us. The rules go under the
provider's `callback:` entry, the handler is a function, and the route is
registered in `app.Setup` of a Hertz service in the provider namespace
(callback paths are the vendor's, so they are not in the IDL):

```yaml
providers:
  payment-x:
    base_url: "https://pay.vendor.com"
    callback:
      verify: {type: hmac-sha256, secret: "${PAYMENT_X_CALLBACK_SECRET}", header: X-Signature, payload: "{timestamp}.{body}", timestamp_header: X-Timestamp, max_skew: 5m}
      allow_cidrs: ["203.0.113.0/24"]          # optional, the vendor's published addresses
      event_id: {json: "data.id"}               # or {header: X-Event-Id}; what makes a redelivery a no-op
      dedupe_ttl: 168h                          # default 7 days
      archive_topic: callbacks.payment-x        # default; "-" switches the raw copy off
```

```go
webhookx.Handle(rt, h, "payment-x", "/callbacks/payment-x/paid", func(ctx context.Context, ev *webhookx.Event) error {
	var n PaidNotice
	if err := ev.Decode(&n); err != nil { return err }
	return wallet.Credit(ctx, n.OrderID, n.Amount)   // idempotent by order id
}, webhookx.WithReply(200, "application/json", `{"code":"SUCCESS"}`))
```

On a Kitex service (the one that integrates vendors), the HTTP listener for
callbacks is the framework's: `callbacks: {enabled: true, addr: 8081}` in
the configuration, `webhookx.Server(rt)` in `app.Setup` returns the engine
(tracing, metrics, request log, recovery already on it), `rt.Run` starts it
right before the RPC server and stops it with it. The deployment exposes
only that port to the internet, under `/callbacks/`. Set
`callbacks.max_body_bytes` (v0.82.0): it is the largest body the listener
reads, for every route on it, the ones mounted on the engine directly
included; a larger request is answered 413 before its body is read (no
route, no request log, no `callbacks_received_total`). Hertz allocates a
body by its Content-Length and reads it before any route runs, so a
provider's `callback.max_body` is checked after the memory is already
taken; only the listener's limit keeps a large body out. Unset, the
listener reads up to Hertz's 4 MiB as before and warns at start (the
default is not tightened because the framework cannot know the largest
legitimate body of the routes a service mounts itself). A provider whose
`callback.max_body` is larger than `callbacks.max_body_bytes` is refused at
start. `callbacks.read_timeout` (default Hertz's 3 minutes) is how long one
read waits for data: it closes a connection that sends its headers and
then nothing, it does not bound a body that trickles in.

```go
cb := webhookx.Server(rt)
webhookx.Handle(rt, cb, "payment-x", "/callbacks/payment-x/paid", callbacks.OnPaid)
```

The listener judges where a callback comes from by the service's `client:`
section (`trusted_proxies`, `edges`), the same rule as a gateway.
`webhookx.UseClientRule(h, cfg.Client)` (v0.82.0) is that rule as one call,
and `Server` itself installs it. A test that mounts callback routes on an
engine of its own (`server.New()` + `ut.PerformRequest`) calls it before
`Handle`: without it the test runs Hertz's default, which believes the
leftmost `X-Forwarded-For` entry, the one the caller writes, so a source
whitelist that production would refuse passes in the test.

```go
h := server.New(server.WithDisablePrintRoute(true))
if err := webhookx.UseClientRule(h, cfg.Client); err != nil { t.Fatal(err) }   // the conf file's own client: section
webhookx.Handle(rt, h, "payment-x", "/callbacks/payment-x/paid", callbacks.OnPaid)
```

What happens to every callback, in order: source address against
`allow_cidrs` (403), body limit (413, default 1 MiB), signature (401;
`verify.type` hmac-sha256 over a payload template with a timestamp window,
basic, or `custom` with `webhookx.WithVerifier(fn)` for the vendor's own
scheme; the `Event` passed to fn carries `ClientIP`, the source address the
listener resolved through its trusted-proxy rule, the same value
`allow_cidrs` judges, for a provider whose allowed sources are data kept in
the back office rather than configuration, v0.80.0; a fn that cannot judge
the request, because the data it judges by is not readable right now,
returns `webhookx.ErrUnavailable`, as it is or wrapped with `%w`: that is
answered 503, which the provider retries, counted as `verify_unavailable`
instead of `bad_signature`, and the request is neither archived nor
handled, v0.82.0; every other error of fn stays the 401 that says "not the
provider"), the raw request copied
to the Kafka archive topic (`Authorization`, `Proxy-Authorization`, `Cookie`
and `Set-Cookie` redacted; a failure there
is a 500: the provider retries, we never handle what we could not keep),
the event id (64-bit integer JSON IDs preserved verbatim) claimed in Redis via
a short renewed two-phase lease (a concurrent redelivery while in flight gets
503 to retry later; a completed id is acknowledged without running the handler), then the handler: nil answers the route's reply (200 "ok"
unless `WithReply`), an error or a panic answers 500 and forgets the event
id, so the provider's retry runs the handler again. One log record per
callback with provider and event_id, and
`callbacks_received_total{provider, http_route, result}`, whose result
series all exist at 0 from the moment the route is registered (v0.82.0), so
that an alert on `increase(...{result="bad_signature"})` sees the first
refusal too. Handlers stay
idempotent anyway: a provider may send the same notification under two ids.

### Calls between services: timeout, retry, breaker

`ClientOptions` protects every call this service makes to another service,
with defaults a cluster wants and an `rpc_client:` section only to change
them: a 3s timeout per call (`timeout`), 1s to connect (`connect_timeout`),
one retry (`retries`) only when the request was never sent (no instance, no
connection; a timeout or an error from the handler is not retried, because
the call may have run), and a circuit breaker per service and method
(`breaker: false` to switch off): over 50% errors in at least 200 calls and
the calls fail at once with `kerrors.ErrCircuitBreak` until the downstream
recovers. A caller that must retry a write does it itself with the same
request_id; the idempotency middleware replays the result. A call answered
with a business code (1002 in progress, 5003 busy, ...) may be made again
with the same request_id too: the service dropped the id (since the next
version the client middleware no longer refuses that retry as "called a
second time").

The breakers are every client's own (v0.74.0): `ClientOptions` given
to several clients (a gateway's deps) gives each its own when it is made.
Before, one suite served the whole process, and Kitex closes a client's
breakers when the client is closed or collected (its finalizer): the
windows of the clients still in use stopped moving, and clients made and
dropped again and again (`app.Setup` in every handler test, the post-deploy
checks) were a data race (`go test -race` reported it).

### Overload protection of an RPC service (`limits:`)

One instance of a Kitex service refuses what is beyond it, so an overload degrades into quick "busy" answers instead of a pile of slow ones: at most `limits.max_in_flight` requests at the same time (1000 by default), at most `limits.max_qps` a second (off until the service knows its capacity; counted in 100ms windows), at most `limits.max_connections` open connections (10000). A refused request is not executed and gets business code 5003 (`kitexx.CodeBusy`), which the gateway passes through like any code, so the caller may retry a moment later; the metric is `rpc_server_rejected_total{rpc_method,reason}` and a warning is logged once a minute. Kitex's own limiter is used for connections only: for QPS it closes the connection, which a client cannot tell from a crash (`devkit lint` flags `server.WithLimit`). The middleware runs first in the chain, so a refusal costs nothing else.

### The gateway's guard (`guard:`)

An API service refuses some requests before any handler runs, with defaults that apply without configuration: a request body over `guard.max_body_bytes` (1 MiB) is 413 with code 1001; the few routes that take a big batch say `// @maxbody 384k` in the IDL method comment (apidoc writes x-max-body; k, m or bytes) and get that instead, every other route keeps `guard.max_body_bytes`; the server refuses a body above the largest of them before reading it (`hertzx.SetSpec` raises the server's limit to the largest @maxbody before the start), so the default can be small; a request gets a deadline of `guard.timeout` (10s) through its ctx, so the RPC calls it makes give up in time, and one that produced nothing by then is answered 504 with code 1010; one client IP may make `guard.rate.per_ip` requests to the service in a window ("600/m" by default, "20/s", "5000/h" or "off"), and a route carrying `// @limit 10/m` in the IDL (apidoc writes it as x-rate-limit) has that limit per IP on top: the login, registration, password and code endpoints, which `devkit lint` (rule `limit`) insists on. Over a limit is 429 with code 1008 and a Retry-After header. Counting is a fixed window per key in Redis when the service has it (shared by the replicas), in memory otherwise. The limits run before the login check on purpose, so guessing passwords is limited too; `/ping` and `/docs` are never limited. Metric `http_requests_rejected_total{reason}` (rate_limit, timeout). Behind a proxy the client IP is what a trusted proxy forwards (see `client.trusted_proxies` below).

### The client's device and IP (`client:`)

What a request says about its client is a property of the caller, not of any one operation, so it travels in headers and in the context, never in a request body: `hertzx.Client` (installed by `New`, after the rate limit) takes the IP from `c.ClientIP()`: the connection's address when it is not a trusted proxy, otherwise the rightmost `X-Forwarded-For` entry that is not a trusted proxy (what a client sends itself only lands to the left; `X-Real-IP` is not read). Trusted proxies are the private networks (10/8, 172.16/12, 192.168/16, fc00::/7) and loopback, plus `client.trusted_proxies`: list a CDN's ranges (Cloudflare) when the service sits behind one, or the client IP is the CDN's node. Hertz's default trusts everything and takes the leftmost entry, which a client chooses (v0.61.0 changed it); the webhookx callback listener uses the same rule, the device type from `X-Device-Type` and the device id from `X-Device-Id`, and puts them into the context as persistent metainfo values (`CLIENT_IP`, `DEVICE`, `DEVICE_ID`), which cross every RPC hop like the uid. Any handler, in the gateway or in an RPC service, reads `kitexx.ClientIP(ctx)`, `kitexx.Device(ctx)`, `kitexx.DeviceID(ctx)` (or `kitexx.ClientOf(ctx)`); a request body must not carry an IP or a device field.

Behind a CDN, do not list its ranges in `trusted_proxies`; use `client.edges` (v0.77.0; header names `X-CDN-*` since v0.77.1: CloudFront refuses to set a custom origin header named `X-Edge-*`, `X-Amz-*` or `X-Real-Ip`, and `EdgeSet` now refuses such a name at start). The verify Job (v0.77.2) presents the first edge's key itself (`EdgeSet.SelfHeaders`, set as `verifyx` default headers by `NewRuntime`), because it calls the gateway inside the deployment with no CDN in front. Each CDN (edge) sets two request headers when it forwards to the origin, with "set" semantics so that whatever the client sent under those names is replaced: the key header `X-CDN-Key` (a secret only that edge and we know, from an environment variable) and the client IP header `X-CDN-Client-IP` (the address it accepted the connection from; `key_header` / `ip_header` rename them, and an edge that cannot write a variable into a header of our name sets `ip_header` in its own entry, such as CloudFront's `CloudFront-Viewer-Address`; `ip:port` is accepted). The key says which edge forwarded the request and the client IP is read from that edge's IP header; the connection plays no part. A request whose key matches no edge is judged by the connection rule above, which cannot be forged either. The source address never decides who is trusted, so any number of CDNs and domains need no ranges kept up to date. With `client.edges.required: true` (always on in production) a business request no edge vouches for is HTTP 403 with code 1011, and so is one with a valid key but a missing, repeated or unparseable IP header: the IP drives the region restrictions, a wrong IP is worse than an outage, and a CDN whose configuration lost the headers must fail loudly instead of quietly becoming its node's address; `/ping` and `/docs` are never refused; leave it off where requests come in without a CDN on purpose (a laptop, the API tester). Each edge may list two `keys` (the new one first) for a rotation; an empty value is ignored, so the previous key's variable may be unset; a key is at least 16 bytes and belongs to one edge. Optional `peer_cidrs` are the ranges the CDN publishes for its origin connections: **not a condition**. A valid key from a connection (the hop the connection rule finds) outside them is served, counted in `http_edge_requests_total{edge,result="peer_outside"}` and warned about, which is how a leaked key or a stale list shows up without anything breaking. The middleware `hertzx.Edge` runs after the request log and before the guard (a refusal is a record; a request through an edge is rate limited by its real address), removes the key header before anything downstream (handlers, callback archives, logs) can see it, adds an `edge` field to the request log, and `kitexx.Edge(ctx)` / `ClientOf(ctx).Edge` tell every hop which CDN it was. Metric `http_edge_requests_total{edge,result}` with result ok, peer_outside, bad_ip, bad_key, none; refusals count in `http_requests_rejected_total{reason="not_via_edge"}`. Acceptance for a new CDN, run on dev per CDN: forged headers, duplicates and case variants sent by the client arrive at the origin replaced by the CDN's single values; the visit check through it returns the probe's own egress address (IPv4 and IPv6); a direct request without a key is refused under required; removing its origin headers alerts within a minute; a key rotation does not interrupt the probe. In a chain of CDNs (DDoS protection in front) only the outermost writes the headers and the inner ones pass them through.

```yaml
client:
  device:
    required: true                               # a request without a valid X-Device-Type is refused with code 1001
    types: [PC, H5, Android, iOS, Telegram]      # the accepted values, matched ignoring case, stored as spelled here
```

Without `types` the header is not read at all (a back-office gateway); with them a value that is not listed is refused with code 1001 (`X-Device-Type: 不合要求`) whether or not it is required, and with `required` a missing one too (`X-Device-Type: 必填`). `/ping`, `/docs` and `/openapi.*` are never refused. `X-Device-Id` is optional, 1 to 128 of `[A-Za-z0-9._:-]`, anything else is refused. The request log and every RPC record of the request carry `device`. `ServeDocs` documents both headers in the served OpenAPI document (a parameter component referenced by every operation, the types as enum), so the front end's generator sees them, and the `/docs` page sends the first type by default. Tests: `testx.Device("iOS")` / `testx.DeviceID(id)` are the headers for gateway tests, `kitexx.WithClient(ctx, kitexx.Client{Device: "iOS", IP: ...})` plays a request from a device in an RPC handler test; `verifyx.Gateway.Headers` is where a post-deploy check puts `X-Device-Type`.

### API documentation (`cmd/apidoc`, `hertzx.ServeDocs`)

An API service documents itself from its IDL. `make gen` runs
`go run github.com/devkit-infra/devkit-common/cmd/apidoc -dir <idl>/<service>/` on
the service's IDL directory: every file that declares a `service` (one per
domain) is run through thriftgo with CloudWeGo's `thrift-gen-http-swagger`
plugin after `api.body` has been added to every bare struct field (the
convention is POST + JSON); the documents are merged (schemas get a
`<namespace>.` prefix so two domains may both have a `ListReq`; the same route
in two files is an error) and written to `cmd/<service>/openapi.yaml`, which
`main.go` embeds. `-idl <file>` still documents a single file. With
`docs.enabled` the service serves `/openapi.yaml`, `/openapi.json` and `/docs`
(Scalar API Reference, "Send request" against the service itself).

The IDL return type of a method is its data struct; apidoc wraps every response
in the `{code, msg, data}` envelope the gateway adds (see below), synthesizes a
200 for methods returning `common.Empty`, marks every non-`optional` field of a response struct as `required` (Go
always serializes them); in a request struct (every schema reachable from a
requestBody) only the fields the gateway really refuses to go without are
`required`: those the Thrift declares `required`, and those whose `api.vd`
rule rejects the zero value (apidoc evaluates the expression with `$` empty:
`len($)>0` and `$>=1 && $<=2` require, `len($)<=64` and `$>=0` do not); every
other request field is `nullable: true`, since Hertz binds a missing or null
member to the zero value and treats it as not sent. An expression it cannot
read counts as required and is reported on stderr. The convention is appended
to the document's info.description for whoever tests against it, writes `// @limit` as `x-rate-limit`, `// @maxbody` as `x-max-body`, `// @sensitive` as `x-sensitive` (the response shows personal data in clear: the audit log keeps the request, not the response), and writes the code table
of `idl/errors/*.thrift` as `x-error-codes` (code, name, message, domain) for
the front-end generators. Comments on methods and fields in the IDL become the
descriptions: the first sentence of a method's comment is its title, the rest
its description. A field's comment is the `// ...` at the end of its line, else
the `//` lines right above it; it reaches the document for struct-typed fields
too (`common.Money`, `common.PageInfo`, `list<Item>`), which the plugin leaves
bare (the `$ref` is wrapped in `allOf` to carry it). A field without a comment
has no description, so write one on every field a client sees. Structs are
looked up in the gateway's own directory first, then in the rest of the IDL
repository (common/), so another gateway with the same namespace and struct
name does not change this gateway's `required`. The `// @docs` lines (`// @docs title: ...`,
`// @docs description: ...`, `// @docs tag member: 会员`) live in a file with no
`service`, by convention `docs.thrift`; `@public`, `@perm`, `@audit` and
`@limit` are read from all files. Operations are grouped by the second segment
of their path, `/v1/<domain>/...`; `/ping` goes under 系统. A domain with many
operations takes a second level: a `// @docs group: <name>` line in a method's
comment puts that method under `<domain> › <name>` (a child tag
`<domain>/<name>` with `parent` and `x-displayName`); groups follow the order
the domain file first names them, a method without the line stays directly
under the domain. In the left column the domain is a row that opens and
closes with its groups nested inside (Scalar draws a domain whose methods are
all grouped as a fixed heading with the groups level with other domains;
`hertzx` cuts that one statement from the `/docs/scalar.js` it serves, the
embedded file is untouched, and the page requests it with a content-hash
`?v=` so a day-old browser or CDN copy is not reused; the left column starts
closed, the first domain included, and a link to an operation still opens its
domain and group), and neither paths nor types change (`PermissionPoints` keeps
the domain as its Tag). On for local and
dev, off in production.

#### Filtered exports per gateway and audience

Mark each gateway method with the clients that may receive its contract, and
list the error codes that method returns:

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

`-client` is an alias of `-audience`; `// @client` is an alias of `// @audience`.
`// @audience *` includes a method for every audience. A method without an
audience is excluded from every audience-specific export. With only `-gateway`,
the export contains all operations of that gateway.

`-export-dir` writes `<dir>/<gateway>/<audience>/openapi.yaml` (or `openapi.json`
with `-format json`) into an empty directory. Without `-gateway` it discovers
gateways under `-idl-root`; without `-audience` it exports every declared
audience. Comma-separated `-gateway` and `-audience` values select several.

Filtered documents first remove response links to operations that are not
exported, including references to reusable links, and then keep only the
components, tags and security schemes reachable from the exported operations. Only error codes named by `// @errors` on those
operations are included, including framework codes. An unknown error code or an
unresolved reference fails the export. This filtering controls exported
documents; the gateway still enforces authorization at runtime.

### Response envelope and paging (`hertzx.OK`, `pagex`)

A gateway method's IDL return type is its data struct (`common.Empty` when
there is none); the handler ends with `hertzx.OK(c, &data)`
(`hertzx.OK(c, &common.Empty{})` answers without `data`) or
`hertzx.Fail(ctx, c, err)`: a `kerrors.BizStatusError` becomes its code and
msg, anything else is logged with the trace and answered as 5001.
`hertzx.FailCode(c, code, msg)` answers a code the gateway decides itself;
`hertzx.CodeOf(ctx, err) (int32, string)` is the mapping `Fail` uses, for a
handler that needs the code without answering. The envelope `{code, msg, data}`
is added there, once; the IDL never spells it out and `devkit lint`
(`no-envelope`, `envelope-write`) keeps it that way. A business failure is
HTTP 200 and the client reads code, except the codes the framework's middleware answers with a status: `Fail` /
`FailCode` answer 1004 and 1005 as HTTP 401 and 1007 as HTTP 403, like
`RequireLogin` / `RequirePermission` do (a relayed callers.rules refusal,
`CheckMemberUID` or `RequireRealm` 1007 too), also
when an RPC relays them (ser-auth's Refresh of a revoked session), and 1005
carries `data.reason` from the error's extra `reason`
(`kerrors.NewBizStatusErrorWithExtra(code, errcode.Message(code),
map[string]string{"reason": authx.RevokeReason(err)})`), "" when absent.

A list request carries `common.PageReq {page, page_size}` and answers
`common.PageInfo {page, page_size, total}` next to `items`
(`idl/common/common.thrift`); `page, size, offset := pagex.Normalize(req.Page)`
applies the defaults once (page 1, size 20, at most 100) and is the only place
they live. Lint rule `paging` refuses bare `page` / `page_size` / `total` fields.

### Error codes and messages (`cmd/errgen`)

Codes are declared once, in the IDL repository: `idl/errors/<domain>.thrift`
(`namespace go errcode`, a one-line comment above each `const i32 Name = code`).
`make gen` compiles them with thriftgo into `kitex_gen/errcode` and then runs
`go run github.com/devkit-infra/devkit-common/cmd/errgen -dir <idl>/errors -out kitex_gen/errcode`,
which writes `zz_messages.go` with `Message(code) string`, `Err(code) error`
and `Errf(code, detail string) error` (a `BizStatusError` whose message is the
comment, with the detail appended after a colon; not printf-style, format the
detail yourself). A service writes
`return nil, errcode.Err(errcode.MemberNotFound)` and never a message string
(lint rule `error-msg`); the gateway's `Fail` turns it into the envelope, and
the front end shows the same text from `x-error-codes`.

### Money with `moneyx`

Money is a decimal amount in the currency's major unit plus the ISO 4217 code: `moneyx.MustParse("12.34", "USD")`. Not an integer of cents, because money crosses every boundary of the system as a decimal (provider callbacks, payments, players, the ledger, reports) and an integer would need a conversion at each one, each knowing the currency's exponent; and not a float, because floats cannot hold 0.1. The arithmetic is shopspring/decimal's, the only dependency; `moneyx` adds the currency, the currency's scale (2 for USD, 0 for JPY, 3 for KWD, 8 for BTC; `RegisterCurrency` for more), the rounding policy and the IDL / JSON / GORM shapes. The package comment has the full reasoning.

The IDL side is `common.Money {string amount, string currency}` (the project's `idl/common/common.thrift`): `m, err := moneyx.Of(req.Stake)` converts a generated struct in and rejects more decimals than the currency has; `a, c := m.Parts()` goes out. JSON is `{"amount":"12.34","currency":"USD"}`, a string so JavaScript never sees a float. Rates (odds, fees, FX) are `common.Decimal`, a string, and `decimal.Decimal` in Go.

`Add`, `Sub`, `Cmp`, `Equal` (never `==`: the decimal's `==` compares internals) are exact and demand the same currency. A fraction appears in one place only: `m.Mul(rate, mode)` rounds once to the currency's scale with an explicit `Rounding` (`RoundHalfUp`, `RoundDown` for payouts, `RoundUp` for fees, `RoundHalfEven`); a multi-step formula keeps decimals in between via `m.Amount` and comes back through `FromDecimal(d, currency, mode)` once. `Split(n)` and `Allocate(70, 20, 10)` give parts that add up exactly (remainder units go only to positive weights by largest remainder; zero-value `Money{}` and JSON `null` unmarshal cleanly; currencies match `^[A-Z0-9]{3,8}$` and integer digits are bounded to 16 to fit `DECIMAL(24,8)` — override the default `CHAR(3)` GORM tag to `VARCHAR(8)` when storing 4–8 character codes like `USDT`). GORM stores a Money as two columns: embed it with a prefix, `Balance moneyx.Money \`gorm:"embedded;embeddedPrefix:balance_"\``, with `balance_amount DECIMAL(24,8)` and `balance_currency CHAR(3)` in the migration. `devkit lint` (rules `money-type`, `rate-type`, `no-float-money`) refuses other types for fields named like money or rates.

### Version

Every record and span carries `version`: `log.version` from the configuration, else `APP_VERSION` (the deployment sets it to the image tag), else the VCS revision compiled into the binary (`-dirty` when the tree was modified at build time, which CI's `go mod tidy` can cause; the environment variable avoids that).

### Login state with `authx`

```yaml
auth:
  enabled: true
  issuer: shop                               # required: the same in the authentication service, gateways and RPC services
  private_key: "${AUTH_JWT_PRIVATE_KEY}"     # the authentication service only: Ed25519 seed (base64), signs EdDSA tokens
  public_keys: ["${AUTH_JWT_PUBLIC_KEY}"]    # gateways: verifying keys (not secret); two while rotating
  # secret: "${AUTH_JWT_SECRET}"             # the legacy shared HS256 key: only while migrating; set, HS256 is signed / accepted
  realm: member                  # a gateway: which principals it serves (member | admin | agent, or a realm of the project's own: lowercase letters, digits, underscores)
  access_ttl: 15m
  refresh_ttl: 720h
  single_session: true           # a new login ends the previous session
```

Access tokens are signed with Ed25519 (EdDSA, a `kid` header): the private
key lives in the authentication service only, gateways hold public keys, so
no gateway taken over can sign a token. `go run
github.com/devkit-infra/devkit-common/cmd/authkey@latest` makes a pair. The legacy
shared HS256 `secret` is for the migration: a gateway with both accepts both;
once the last HS256 token has expired (access_ttl) remove it everywhere.
Refresh tokens are not JWTs, so the switch logs nobody out.

**Required identity settings (devkit-common v0.86.0)**: there is no default
issuer for user tokens. When `auth.enabled` is true, `auth.issuer` is required;
when `identity.mode` is `log` or `enforce`, `identity.issuer` is required. Use
the same value in the authentication service, gateways and RPC services. An
empty value takes `AUTH_JWT_ISSUER`. Surrounding whitespace is removed from
configured issuer values and from the environment variable. When `service_identity.mode` is `log` or
`enforce`, `service_identity.dir` and `service_identity.audience` are required;
empty values take `SERVICE_IDENTITY_DIR` and `SERVICE_IDENTITY_AUDIENCE`.
Explicit configuration wins over these environment variables. Disabled
features need none of them. The cluster issuer `service_identity.issuer`
keeps its Kubernetes default.

Before upgrading to v0.86.0, set these values in every environment's
configuration or in the deployment environment. This includes deployments
that enable checks only through `IDENTITY_CHECK` or `SERVICE_IDENTITY`:
`kitexx.NewRuntime` fails at start when a required value is missing.
Callers that send a service token need `service_identity.dir` (or
`SERVICE_IDENTITY_DIR`) even when their own service identity check is off;
without a directory they send no token. To preserve existing tokens and
mounts, explicitly configure the previous values (`sportsbook`,
`sportsbook-rpc`, `/var/run/secrets/sportsbook`). Changing the issuer
invalidates previously issued access tokens.

**The login a call claims, checked downstream (`identity:`)**: a gateway
puts the login (uid, realm, session) into the call chain's metainfo, which
the caller writes, so anything that can reach a service could claim to be
anyone. The gateway therefore passes the user's access token along too
(`kitexx.Token(ctx)`) and an RPC service checks it with the public keys:
valid, and for the claimed uid, realm and session. `identity.mode`: `off`
(default), `log` (count `rpc_identity_checks_total`, warn, let through) or
`enforce` (refuse with 1004). Empty takes the environment variables
`IDENTITY_CHECK` and `AUTH_JWT_PUBLIC_KEY`, so a deployment can switch
every service without editing confs. Calls that claim no login (jobs,
events, public endpoints) are not checked by `mode`.

**A gateway must carry a login (`identity.require_login`, v0.72.0)**: a
gateway that was broken into could simply claim no login and name any uid
in the request, which the check above never sees. With it on, a call from a
gateway (`identity.gateways`: gateway name → the realm it logs in, e.g.
`{ser-api: member, ser-admin-api: admin}`; empty takes `IDENTITY_GATEWAYS`,
`ser-api=member,ser-admin-api=admin`; the caller's name is the one
service_identity proved when it did) must claim a login unless the method
is in the service's `identity.anonymous` list (registration, the steps of a
login, password recovery, public lookups: what a gateway calls without a
user), and the login it claims must be of that gateway's realm (a member's
token on a back-office method, or the reverse, is `realm_mismatch`). `off`
(default) / `log` / `enforce` (1004); empty takes `IDENTITY_REQUIRE_LOGIN`.
It needs `mode` on (log with log or enforce, enforce with enforce): a claim
that is not verified proves nothing. Calls between services, jobs and
consumers are not gateways and are not affected. The metric stays
`rpc_identity_checks_total`, with the results `no_login` and `realm_mismatch`.

RPC handlers then stop trusting a uid in the request: a method about the
logged-in user takes `kitexx.LoginUID(ctx)` (1004 without a login) and has
no uid field in the IDL; a method members and the back office (or a
service) share, with the target uid in the request, guards it with
`kitexx.CheckMemberUID(ctx, req.Uid)` (a member may only be about itself,
else 1007; services and back-office logins pass); a back-office-only method
may `kitexx.RequireRealm(ctx, authx.RealmAdmin)`. devkit lint's
`rpc-uid-from-ctx` watches the methods a player gateway can reach.

**Callers default (`callers.default`)**: a method in no `callers.rules` rule
follows `allow` (default; everybody), `log` (everybody, counted as
`caller_unlisted_log` and warned) or `deny` (only this service itself, 1007);
empty takes `CALLERS_DEFAULT`. `methods: ["*"]` covers every method,
`allow: ["*"]` any caller; a method only this service calls is listed with
`allow: [<this service>]`. devkit lint (callers-coverage) requires every IDL
method in the rules of every conf profile.

**Service identity (`service_identity:`)**: the caller's service name that
callers: matches is written by the caller in the TTHeader, so it can be
forged. Every pod mounts a projected token the cluster signs for its own
ServiceAccount (audience `service_identity.audience`, stored as
`<service_identity.dir>/rpc-token`, beside `api-token` and `ca.crt` to
read the cluster's keys); the client attaches it to every call (one hop)
and the server checks it locally against the cluster's OIDC keys:
signature, issuer, audience, expiry, an allowed namespace, and a
ServiceAccount named like the caller. callers: then matches the proven
name. `service_identity.mode`: off (default) / log / enforce (refuse, 1007);
empty takes `SERVICE_IDENTITY` and `SERVICE_IDENTITY_NAMESPACES` from the
environment. Metric `rpc_service_identity_total`. In takeover mode the
laptop instance attaches the token devkit keeps beside the marker
(`.devkit/takeover.json.rpc-token`, signed for the taken-over service's
ServiceAccount) and checks nothing itself.

One service authenticates everyone (`ser-auth`): it verifies credentials
through the owning service (members: ser-member) and uses
`authx.NewIssuer(rt.Config.Auth, rt.Redis)` for `Login`, `Refresh` (the old
refresh token is retired; using it again is a leak and revokes every session
of the principal), `Logout` (session ended, access token blacklisted) and
`RevokeAll(ctx, realm, uid, reason)` (password changed, account frozen,
kicked by staff; reason is a word of the project's own, such as `disabled` or
`password_reset`, saying why). Sessions live in its Redis keys (`auth:*`).

A gateway verifies, it does not call ser-auth per request:
`authx.NewVerifier(rt.Config.Auth, rt.Redis)` checks the signature and
claims locally and reads Redis once (session alive, token not blacklisted);
`hertzx.RequireLogin(h, verifier, openAPI, publicPaths...)` installs that on every endpoint
except the ones the IDL marks `// @public` (apidoc leaves those without a
security requirement) and the framework's paths (/ping, /docs, /openapi.*).
A request without a token or with an expired/invalid token is HTTP 401 `{code: 1004}`, a revoked session
`{code: 1005}` with `data.reason` saying why (`replaced`, `logout`, `refresh_replayed`,
or the word passed to `RevokeAll`), and a session-store (Redis) failure is HTTP
503 `{code: 5001}` with an ERROR log so transient outages do not wipe client tokens. The identity travels with the context: `kitexx.UID(ctx)` (or `kitexx.MustUID(ctx)` where the login check already ran, and `kitexx.Realm(ctx)`) in
the gateway handler and in every RPC service it calls, so `uid` is never a
request field. Authorization (what a principal may do) is not here.

### Dynamic tenants

`tenant.dynamic` (default `false`) lets one deployment serve several tenants.
When it is off, every service keeps the static tenant of `TENANT_CODE`, and
`kitexx.TenantID(ctx)` returns that value. Enable it in every gateway and RPC
service of the deployment; switching modes needs a restart.

`hertzx.New` installs `hertzx.Tenant(rt)` in dynamic mode. By default it
resolves the tenant from the HTTP `Host` header alone: lowercase, without port
or trailing dot. Request bodies, query parameters and forwarded headers never
select a tenant. Unknown domains get 403. `/healthz` and `/readyz` remain
accessible without a tenant domain.

Additional gateway capabilities in dynamic mode:

- **Admin gateway (`tenant.admin_hosts` / `tenant.admin_tenant`)**: listing
  `admin_hosts` isolates a back-office gateway to those hosts under the
  platform admin tenant (default `"platform"`, which must not collide with any
  business tenant in `tenant-domains.yaml`). Admin authentication (`RealmAdmin`)
  and `/readyz` on an admin gateway remain available even when consumer brand
  domains are empty (`tenant_domains` reports `degraded` instead of 503);
  member tokens and service-identity calls carrying the platform tenant are
  refused.
- **Trusted edge routes (`tenant.edge_routes`)**: routes matching `path_prefix`
  bypass `Host` lookup and instead require a valid `client.edges` proof
  (preserving multi-key rotation and real client IP rate limiting in `Guard`).
  Without `tenant_header` the route runs tenantless for shared resources; with
  `tenant_header` the verified edge header selects and validates the tenant.
- **Dynamic CORS (`cors.allow_tenant_domains: true`)**: allows browser origins
  whose host is currently present in `tenant-domains.yaml` (or `admin_hosts`)
  without restarting the gateway.

The framework reads the domain mapping itself:

- Local: `tenant.domains` of each service's `conf/local.yaml`, read again every
  second. Give the gateway and the local RPC services the same mapping.
- Deployed environments and takeover mode: the separate Nacos configuration
  `tenant-domains.yaml`, in the namespace and group of the Nacos client.
  The framework listens for changes and also reads it every 5 seconds.

```yaml
# conf/local.yaml
tenant:
  dynamic: true
  # admin_tenant: platform          # optional; default "platform"
  # admin_hosts:                    # optional; enables admin gateway host isolation
  #   - admin.localhost
  # edge_routes:                    # optional; requires client.edges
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

A tenant id is 1 to 64 letters, digits, `_`, `.` or `-`, starting with a letter
or digit. At start, a missing, empty or malformed mapping, or an unavailable
Nacos, stops the service. A valid mapping replaces the in-memory snapshot
atomically.

| Runtime change | Result |
|---|---|
| Empty or deleted | The mapping is cleared; business requests and `/readyz` return 503 until a valid mapping arrives |
| Malformed | Rejected with a warning; the previous valid mapping stays |
| Nacos disconnected | A warning; the last valid mapping stays |

A business backend that stores domains publishes the complete mapping after
saving it:

```go
err := rt.SyncTenantDomains(ctx, map[string]string{
    "a.example.com": "tenant_a",
    "b.example.com": "tenant_b",
})
```

It writes Nacos in deployed environments and rewrites `conf/local.yaml`
locally. Serialize concurrent writers in the backend: the last write replaces
the whole mapping. Publishing an empty mapping makes the services unavailable.
The framework never calls back into business code to look up a tenant.
`nacosx.Client.WatchRaw` and `nacosx.Client.Publish` are the underlying
subscription and write operations. When a change cannot be read back from
Nacos, `WatchRaw` subscribers are notified of the error, while ordinary
`OnChange` subscribers of the same data id still receive the pushed content.

**RPC and authentication.** The tenant travels as the persistent metainfo
`TENANT_ID` (`kitexx.TenantKey`); handlers read `kitexx.TenantID(ctx)`.
After checking the user's credentials, the authentication service issues
tenant-bound tokens:

```go
tokens, err := issuer.LoginTenant(ctx, kitexx.TenantID(ctx), authx.RealmMember, uid)
```

The explicit tenant must equal the context's. In dynamic mode `issuer.Login`
also binds the context's tenant and refuses a context without one. Access
tokens, refresh tokens and Redis sessions carry the tenant; the same UID in two
tenants has separate sessions. The gateway and every RPC server refuse a token
whose tenant is missing or differs from the context, independently of
`identity.mode`. RPC servers need `identity.public_keys` and `identity.issuer`,
or the keys of their `auth:` section.

An anonymous RPC call, including one from a background job or an event
consumer, must come from a calling service verified by `service_identity`.
RPC servers therefore need `service_identity.mode` `log` or `enforce`, and
every caller needs `service_identity.dir`. Tenant checks are enforced in both
modes. Only in the local environment (`APP_ENV=local` or unset) and outside
takeover mode, an RPC server may start without `service_identity`; it logs a
warning, still verifies user tokens, and still refuses calls from unverified
callers that carry no user token. A takeover instance cannot verify calling
services and refuses such calls.

**Background jobs and administrators.** A job started by `rt.RunJob` starts
without a tenant or a user:

```go
err := kitexx.ForEachTenant(ctx, func(ctx context.Context) error {
    tenant := kitexx.TenantID(ctx)
    _ = tenant
    return nil
})
```

`kitexx.JobTenants(ctx)` and `kitexx.WithJobTenant(ctx, id)` work only in such a
job context. For an administrator, load `allowedTenantIDs` from a trusted
permission store:

```go
ctx, err := kitexx.AdminTenantContext(ctx, target, allowedTenantIDs)
```

Every target, including the administrator's own tenant, must be listed in
`allowedTenantIDs`. `kitexx.AdminTenants` lists the allowed tenants that are
currently configured, and `authx.CheckAllowedTenant` checks one target.
Switching to another tenant removes the administrator's user identity and
token, which is bound to the original tenant. The downstream call is then a
service identity call: use it for RPC methods that allow service calls; methods
that require a user login refuse it. `kitexx.AdminAuditFromContext(ctx)` returns
the administrator's id and the original and target tenants, for an audit record
in the current process. This audit information is not forwarded to other
services.

In dynamic mode, `hertzx.PermissionCache.Points` returns an error when the
context has no tenant or when the identity belongs to another tenant.

**Events.** Kafka events and outbox rows carry the request's tenant, and
consumers restore it into the context. Publishing without a tenant fails.
Local and dev add `outbox.tenant_id` automatically; in uat and prod apply
`kafkax.OutboxTenantColumn` to an existing outbox table before enabling dynamic
mode. `kafkax.DynamicOutboxDDL()` creates a new table with the column. Static
mode neither writes nor reads `tenant_id`, so it also works with an older table.
Before switching to dynamic tenants, drain the outbox or backfill `tenant_id`
of every unsent row; dynamic consumers send events without a tenant to the
dead-letter queue. Kafka
topics must only accept writes from trusted services, because consumers trust
the tenant stored in the event.

Database, Redis and Kafka connections are still selected at start-up. Tenants
share those connections, so business queries must filter by
`kitexx.TenantID(ctx)`.

**Delayed tasks (`delayx`) and trusted callbacks.** In dynamic mode `delayx`
stores `tenant_id` on each row (`delayx.DynamicDDL()` / `delayx.TenantColumn`,
checked by `EnsureFrameworkTables`). `Schedule`, `Cancel` and `Abort` require a
tenant in `ctx`; before running a handler, the scheduler validates the stored
tenant and injects a service-only tenant context (user identity cleared). Tasks
for disabled tenants fail immediately; tasks whose tenant mapping is temporarily
unavailable are retried. Static mode omits `tenant_id` so older tables keep
working. For trusted callbacks (such as `webhookx`) that resolve a tenant from
verified business records, use `kitexx.WithServiceTenant(ctx, tenantID)` to
bind a validated tenant with user identity cleared.

### Audit log of a back office with `hertzx.Audit`

A back-office gateway records who did what: `hertzx.Audit(h, openAPI, sink)` (installed after RequireLogin in app.Setup) produces one `AuditEntry` per audited operation, whatever its outcome: time, realm and uid, the operation's title from the IDL, method, path, permission point, the request body and the response body, each as JSON with secret-looking keys redacted at any depth, arrays included (password, token, key, card, ID numbers, bank accounts...; a form body is redacted the same way, any other body is not recorded, only its size; since v0.82.0 JSON that does not parse is such a body and no longer read as a form: a body that starts with `{`, `[` or `"`, or one of whose keys does not look like a field name, keeps only its size, because a key is never redacted and a broken body's fragments, secrets included, became keys; and the 1001 `msg` of `hertzx.Bind` no longer carries the excerpt of the body the JSON decoder prints after its reason, which went into the answer and from there into the entry) and at most 4 KiB, cut at a character boundary and ended with `hertzx.AuditTruncated`, HTTP status and business code, trace id, client IP, user agent and the device id the client sent (`X-Device-Id`, through the Client middleware), duration. Which operations: `// @audit` on the IDL method always (a login), `// @noaudit` never, otherwise every operation with a permission point that is not a `.view`. Handlers write nothing. The sink decides where entries go; `hertzx.NewAsyncSink(store)` turns a batch store (an RPC to the account service, a table) into a sink that never blocks a request: a queue of 1000, flushed every second or 100 entries, one retry of the batch and then entry by entry (one refused entry does not lose the others; three refusals in a row mean the store is down and drop the rest of the batch at once, reason `store_down`), drops logged and counted in `audit_entries_dropped_total{reason}`; close it with kitexx.OnShutdown so the queue is flushed.

### Liveness and readiness probes

Both the metrics listener (`metrics.enabled: true`) and the HTTP server created
by `hertzx.New` serve `/healthz` and `/readyz`.

- `/healthz` reports liveness and never contacts external services. It returns
  200 during startup, while serving and while shutting down, until every
  shutdown hook has finished.
- `/readyz` reports readiness. It returns 503 before the server is listening
  and registered, and from the moment a termination signal arrives. In between,
  it checks the enabled MySQL, Redis and Kafka concurrently; all checks share
  a 500ms timeout. A MySQL or Redis failure returns 503.
- Kafka is checked too, but by default a Kafka failure only marks it
  `degraded` in the response, and the service stays ready. Set
  `kafka.critical: true` when the service cannot serve without Kafka: then a
  Kafka failure returns 503.

The HTTP probes are reserved framework paths and bypass login, rate limiting,
tenant and client checks. `rt.Health()` exposes the lifecycle state to the HTTP
adapter. `metricsx.SetProbeHandlers` connects that state to the metrics listener
without making `metricsx` depend on `kitexx`.

On shutdown, readiness fails before deregistration. The service then keeps
serving for `shutdown.deregister_wait`, with or without Nacos, and even if deregistration fails. The metrics port
closes after all other shutdown hooks.

```yaml
kafka:
  enabled: true
  critical: false   # true: /readyz returns 503 when Kafka does not answer
```

Kubernetes example for an RPC service. An HTTP service can use the same
configuration, or point the probes at its `service.addr` port:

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

### Metrics with `metricsx`

```yaml
metrics:
  enabled: true     # dev / uat / prod; off on a laptop (two services would fight over the port)
  addr: 9091        # the default; the service chart scrapes this port
```

Nothing to write: with `metrics.enabled` the framework serves `/metrics`
(and `/healthz`, `/readyz`) on that port, apart from the service's own port so that it
is never reachable through the ingress, and records

- `rpc_server_requests_total{rpc_service, rpc_method, code}` and
  `rpc_server_duration_seconds`: every RPC handled; `code` takes three kinds
  of value: `ok` (a success); the number of a business code (a call answered
  with a `BizStatusError`, `2001`, `1007`; bounded by the table in the idl
  repository); `error` (any other failure: a plain error or a panic in the
  handler, a timeout, no connection, an open breaker). A business code is
  not an error: an error rate counts `code="error"` only. Kitex keeps a
  business code in the RPCInfo and hands the middlewares nil; the framework
  reads it there (v0.74.0; before, every call answered with a business
  code was counted `ok`)
- `rpc_client_requests_total{rpc_service, rpc_method, code}` /
  `rpc_client_duration_seconds`: the calls this service makes, by the
  service called, `code` as above (read from the RPCInfo here too: Kitex
  hands the caller a business error only after every middleware returned)
- `http_server_requests_total{http_method, http_route, status}` /
  `http_server_duration_seconds` (Hertz): the route is the IDL pattern,
  never the raw path; a request that matched no route is `unmatched`
- `sliding_limit_rejected_total{limiter}` and
  `sliding_limit_degraded_total{limiter,policy}`: requests refused by
  `redisx.SlidingLimiter`, and decisions made while Redis was unavailable
- `stat_buffer_flush_total{buffer,status}`,
  `stat_buffer_flush_duration_seconds{buffer}` and
  `stat_buffer_batch_size{buffer}`: flushes of `redisx.StatBuffer`
- `go_sql_*` (the MySQL pool, by database), `redis_commands_total{cmd,
  status}` / `redis_command_duration_seconds`, `kafka_events_published_total`,
  `kafka_events_handled_total{topic, result}` (`ok`, `retried`, `dlq`),
  `kafka_records_produced_total`, `kafka_records_fetched_total`,
  `kafka_broker_connects_total`, and the Go runtime and process collectors

A metric of the service's own: `promauto.With(metricsx.Registry).NewCounter(...)`
at package level; the default Prometheus registry is not served. A port that
is taken is a warning at start, not a failure.

### Taking a dev service over from a developer's machine (`devroute`) [takeover]

`devkit takeover <service>` lets the instance a developer runs in the IDE, with a breakpoint, serve the development environment for the requests that carry `X-Dev-Tag: <tag>`, while every other request keeps going to the environment's own instances. The framework's part is `devroute`, on only when `APP_ENV` is `dev` (or in takeover mode, below); in uat and prod nothing of it is on the request path, which the tests pin: the gateway ignores the header, no second Nacos client, no custom balancer, timeouts untouched. In dev: `hertzx` reads `X-Dev-Tag` (validated, `^[a-z0-9-]{1,32}$`, comma separated) into the persistent metainfo value `DEV_TAG`, which crosses every hop like the uid; the Kitex resolver merges `DEFAULT_GROUP` with `DEV_TAKEOVER` (a second nacosx client that believes an empty list, and a diff that sees a tag change); `devroute.NewBalancer` sends a request with a tag to the instance whose `dev-tag` metadata matches (first matching tag, round robin among several) and everything else to Kitex's default weighted balancer over the baseline only, never to a takeover instance; a tagged request's RPC timeout and the gateway's `guard.timeout` become `devroute.debug_timeout` (30m), but only while a takeover instance with that tag exists (`devroute.Active`, fed by the balancers of the process): a header alone relaxes nothing. Baseline instances must sit in the cluster networks (`devroute.baseline_cidrs`, default the /16 of the service's own address) and takeover instances on a port in 20000-32000 outside them; anything else in Nacos is refused with a warning. Request logs carry `dev_tag`.

Takeover mode is how the local instance runs against the environment: `devkit takeover` keeps `<service>/.devkit/takeover.json` fresh (a 5-second heartbeat; the service accepts 15 seconds) while it tunnels every cluster address through one ssh connection. A service started with `APP_ENV` unset or `local` (an IDE run configuration, or `make run`) that finds a fresh marker for itself (`config.Takeover`) writes `.devkit/takeover.json.ack` (the tool registers the local instance only once that exists, so a service still on its local middleware never answers the environment's requests), loads `conf/<marker.env>.yaml`, gets the deployment's environment variables, rewrites every address `platform` resolution yields (MySQL, Redis, Kafka brokers and the addresses they advertise, Centrifugo, S3, StarRocks, the OTLP endpoint) to its tunnel (`config.RewriteAddr`), resolves the services it calls to the tunnels of their ClusterIPs, does **not** register, and starts no background worker: no consumers (the dev instance would lose partitions), no outbox relay (the dev instance relays what the local one writes into the shared table), no delayed-task poller, no metrics port, and no schema change (`rt.AutoMigrate` only reports differences, framework tables are never created). The first log line says `TAKEOVER MODE`. `testx` disables the marker, so tests never pick up a live takeover. The optional `devroute:` section (`enabled`, `debug_timeout`) overrides the APP_ENV rule; it is not in the templates.

### Post-deploy verification with `verifyx`

After every release the deployment runs the new image once more as `<binary> --verify` (an ArgoCD PostSync Job): the framework's checks and the service's own run against the live deployment, and a failure fails the Job and raises the failed-Job alert within minutes. The framework checks what the configuration enables: MySQL answers and the migrations are not dirty, Redis answers, the outbox has no event older than two minutes still unpublished, at least one instance of this service is registered in Nacos, and for a gateway `VERIFY_BASE_URL/ping` answers. A service adds its own few in `app/verify.go` (`Checks(cfg, rt) []verifyx.Check`): log in with a test account and read something, call one RPC. Checks must be harmless on a live system: read only, or an idempotent write to a test account's own data. `verifyx.NewGateway(rt.GatewayURL())` is an HTTP client for a gateway's own endpoints (`Get`, `Post` with the envelope, a bearer token after a login). `make verify` runs the same checks on a developer's machine against the local stack. A failing check is retried every 10 seconds for two minutes before it counts as failed (the Job starts the moment the rollout is healthy and the world can be a few seconds behind); each retry is a `verify retrying` record.

Set the optional `VERIFY_HOST` environment variable to send a different HTTP `Host` header on verification requests, for example `VERIFY_HOST=a.example.com` when dynamic tenants are enabled. The connection still goes to `VERIFY_BASE_URL`. When `VERIFY_HOST` is empty, the host comes from the URL. The gateway resolves the tenant only from the HTTP `Host` header; `/ping` is subject to the same tenant check.

### Releases in any order: the dependency gate (`idl.deps`)

A change that spans several services (a new RPC method and the gateway that calls it) used to depend on the order the pipelines finished in: a gateway released before its RPC service answered 5001 and failed its verification. The framework removes the order. `make gen` writes `idl.deps` next to `idl.lock`: the **IDL generation** of this service and of every RPC service it calls, a generation being the number of commits of the IDL repository that touched that service's directory up to the commit the code was generated from (monotonic along main). `main.go` embeds it (`kitexx.SetIDLDeps`). Every instance registers its own generation in Nacos (metadata `idl.gen`, plus `idl.deps`, the names of the services it calls), and before a service listens, `kitexx.WaitIDLDeps` waits until every service it calls has at least one usable instance and all of them register a generation at least as new as the one its clients were generated from. The deployment's startupProbe keeps the waiting pod out of the Service and alive, so the old pods keep serving; when the dependency's release lands the gate opens within seconds, and the verification runs after it (and repeats the check as `idl-deps`). A dependency that never arrives stops the rollout, which the deployment reports after its progress deadline; the log says `deps gate waiting` with the service, the instance and both generations. The gate is off on a developer's machine, without Nacos, and with `DEPS_GATE=off`; an instance built before `idl.deps` (no `idl.gen`) is not waited for, nor is a service that lists this one among its own dependencies (two services waiting for each other would wait forever). `devkit lint` (rule `idl-deps`) fails when `idl.deps` is missing or was not regenerated with `idl.lock`.

### Tests with `testx`

A handler test builds the Runtime the framework would hand `app.Setup`, on infrastructure that lives for that one test: `rt := testx.New(t, "order", testx.WithMySQL(testx.MigrationsDir()), testx.WithTopics("events.order"))` gives Redis in-process (miniredis, `rt.MiniRedis` to look at it), Kafka in-process (kfake), a fake Centrifugo that records what was pushed (`rt.Pushes()`, `rt.WaitPush(channel, timeout)`) and, with `WithMySQL`, a database that is empty when the test starts: no rows, every AUTO_INCREMENT at 1, the framework's tables and the `WithModels` tables in it (when the test ends the pool of `rt.DB` is closed; before v0.74.0 it stayed open, with up to 5 idle connections per test until the process ended, and `go test -count` with a large count ran the local MySQL out of connections, 1040). Since v0.79.0 the tests of one process take turns on one database per service, emptied before each test (rows deleted, AUTO_INCREMENT reset, a table an earlier test dropped created again by the AutoMigrate that follows): creating a database and its tables for every test was a few dozen fsyncs per table, 60 000 for a handler package of 60 tests, minutes of I/O wait on a CI volume. Emptying also drops the triggers, views, routines and events a test created (a test that makes a write fail with a trigger relied on the database being dropped), and a test that altered a table it found (a column changed, an index dropped) gets the shared database dropped when it ends, so the next one starts on a new one instead of an AutoMigrate refusal. A test that asks while another one holds it (`t.Parallel`, a second Runtime in the same test) gets a fresh database dropped when it ends, as does every test with SQL migrations (`WithMySQL(dir)`), whose seed rows emptying would lose, and every test with `testx.WithFreshDatabase()`: the option for a test about the schema itself (AutoMigrate, a table that must not exist yet, the same table name with other columns in another test). A process cannot drop its shared database at exit; the next test process on the same host drops the ones whose process has finished (`test_<service>_<host>_p<pid>`). The database is the one thing not in-process: it comes from `MYSQL_TEST_DSN_ROOT` (the template's Makefile points it at the local stack, CI at a MySQL service container) and the test is skipped, not failed, when no server answers. Then `h, _ := app.Setup(&app.Config{Config: rt.Config}, rt.Runtime)` and call the handler with `testx.Ctx(uid)` (a logged-in member; `CtxAs(realm, uid)` for others; a route test that bypasses the real login puts an identity in with `kitexx.WithIdentity`). `rt.Start()` runs what the server would after Setup (the subscribed consumers, the outbox relay, the delayed-task poller); `rt.RunDue()` runs the delayed tasks that are due without waiting (set a task's `run_at` back first); `rt.WaitEvent(topic, type, timeout)` and `rt.Events(topic, timeout)` read what reached a topic. For a gateway, `testx.Post(t, h, "/v1/x", body, testx.Bearer(token))` and `testx.Get` call a route in-process and return the parsed envelope (`MustCode(t, 200, 0)`, `Decode(t, &out)`); `testx.From(ip)` sets the client IP the guard counts. `devkit lint` (rule `tests`) reminds a service whose handler package has no test at all.

### Scheduled jobs with `jobx`

A job is a function with a name and a cron schedule, listed in the service's
`app/jobs.go` (the only file to touch; the schedule lives next to the code):

```go
func Jobs(rt *kitexx.Runtime) []jobx.Job {
	r := repo.New(rt)
	return []jobx.Job{{
		Name:     "reconcile-bets",
		Schedule: "*/5 * * * *",          // five fields, UTC
		Timeout:  10 * time.Minute,
		Run:      func(ctx context.Context) error { return reconcile.Run(ctx, r) },
	}}
}
```

The generated `main.go` does the rest: `<binary> --list-jobs` prints the list
as JSON (`{"jobs":[{name, schedule, timeout_seconds}]}`) without reading any
configuration, which is what the CI stores next to the image tag and the
deployment turns into one Kubernetes CronJob per job; `<binary> --job=<name>`
is what that CronJob runs: the framework opens what the configuration enables
(the database, Redis, ...), runs the job and exits, without starting the
server, registering in Nacos or starting consumers. The exit code is 1 on
failure, which is how Kubernetes counts a failed run.

What a run gets: a root span `job <name>` (so a slow job is a waterfall in
Grafana, and the queries and calls inside are its children), a logger with
`job`, `run_id` and `trace_id` on every record (`zlog.Ctx(ctx)`), one record
at the end with the result and the duration, a lock `job:<service>:<name>` in
Redis so two runs of one job never overlap (without Redis the run proceeds with
a warning; the CronJob's `concurrencyPolicy: Forbid` still covers the scheduled
runs), a context cancelled at the timeout, and a panic turned into a failure.
Every start validates the list (name as a Kubernetes name, unique, schedule
parseable), so a typo is a start failure, not a surprise at 3 am.

Rules for the function: idempotent and resumable (a run can be retried), work
in chunks and commit each, check `ctx.Err()` between chunks, and never trust
"last run time": read the watermark from the data.

#### Permission audit and ledger reconciliation

`jobx.PermissionAudit` checks cross-database isolation using the service's own
primary MySQL connection. `DB` is called only when the job runs:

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

Only MySQL errors 1044, 1142 and 1143 pass. Successful reads (including empty
tables), missing tables, network errors and an empty target list fail.
The optional `Alert` callback receives the audit error.
The service templates run the audit on the primary and, when `rt.ReadDB` is an
independent replica, on that replica as well. A shared connection is audited once.

`jobx.Reconciliation` calls `Ledger` and `External` for the same half-open time
window, by default the previous complete UTC day. Entries match by `ID`, integer
`Amount` and `Currency`. The optional `Accounts` callback checks account balances
against ledger sums. Discrepancies call the required `Alert` callback and return
`ErrReconciliationMismatch`. `Reconciliation.Job()` returns the daily job.
Entries with an empty `ID` or `Currency` are reported as `invalid_entry` and
excluded from matching, so they do not cause additional missing, duplicate or
mismatch reports for the same ID. They still trigger `Alert` and fail the job.
Use one read-only `REPEATABLE READ` transaction to read account balances and
ledger sums from the same snapshot, as in `readAccountSnapshot` in the templates.
Both jobs are read-only; the service templates include disabled examples in
`app/audit_jobs.go`.

### Logging with `zlog`

```go
zlog.Info("player login", zlog.Int("uid", uid), zlog.Str("ip", ip))
zlog.Error("save failed", zlog.Int("uid", uid), zlog.Err(err))
zlog.Infof("player %d login from %s", uid, zlog.Blue(ip))   // printf style
zlog.Ctx(ctx).Info("saved")                                  // carries trace_id and method of the request

var log = zlog.With(zlog.Str("component", "repo"))           // fine at package level: follows Init
```

- **Fields are typed and checked by the compiler**: `Str`, `Int`, `Float`
  (generic: any integer or float type), `Bool`, `Dur`, `Time`, `Err` (always
  under `err`), `Any`, `Secret` (written as `***`). A missing value or a key
  that is not a string does not compile; `go vet` checks `Infof` calls.
- **Console format for people** (`format: console`): a color per level,
  `file:line` that GoLand's Run window and terminals turn into a link (relative
  to the working directory, absolute for code outside it), `key=value` fields,
  multi-line values and stacks below the record with every frame a link. A
  field or a printf argument can be given a color: `zlog.Int("age", 15).Blue()`,
  `zlog.Blue(uid)` (`Red Green Yellow Blue Purple Cyan Gray`; `err` is red).
  GoLand's *test* window prints the color codes as text; use Run, or
  `go run ./examples/zlog`.
- **JSON format for collectors** (`format: json`): one object per line, RFC 3339
  time with zone offset, short `caller`, and `service`, `env`, `host`, `version`
  on every record (these identity fields are the only content the console
  leaves out). A record never has a key twice: a field named like a key of the
  record (`level`, `time`, `msg`, ...) becomes `fields.level`, and of two
  fields with the same key the later one is kept.
- **One stream.** `Init` also routes the standard library's `log` and
  `log/slog` through zlog, and `kitexx` does the same for Kitex's klog, so what
  dependencies print is in the same format.
- **The start of a service shows how it logs.** The first record of `Init`,
  `logger configured`, lists the settings in effect under the names they have
  in the configuration file: a default where nothing was written (marked
  `(default)` on the console), the fallback where it was a typo. It is written
  whatever the level, and so are the warnings about such typos; in JSON the
  settings are an object, `"config": {...}`. What `kitexx` fills in says where
  it is from: `service: order (from service.name)`, `env: prod (from APP_ENV)`,
  or `env: local (APP_ENV is not set)`; in JSON these remarks are in
  `"config_notes": {...}`.
- **Before `Init`** (a service that cannot read its configuration) the logger
  is configured by `ZLOG_FORMAT`, `ZLOG_LEVEL`, `ZLOG_SERVICE`, `ZLOG_ENV`;
  deployments set `ZLOG_FORMAT=json`.
- **Sampling says what it left out.** With `sampling` on, every second in
  which records were dropped ends with one record per level and message,
  `zlog: records dropped by sampling dropped_msg="redis down" dropped=4213`, at
  the level of what was dropped, so the size of a flood can be read from the
  log. `zlog.Sync()` writes the count of the current second at once.
- `zlog.Enabled(zlog.LevelDebug)` guards records that are expensive to build;
  `zlog.SetLevel("debug")` changes the level at run time; `zlog.Sync()` before
  exit; package `zlog/zlogtest` captures or silences logs in tests.
- A value that implements `zlog.Blocker` (`LogBlock(colored bool) string`) and
  is passed to `zlog.Any` is lines below the record on the console and the
  value itself in JSON; `nacosx` uses it for `changes` and `instances`.

```yaml
log:
  level: info            # debug | info | warn | error
  format: json           # console | json
  stacktrace: error      # attach the call stack from this level up; omit for none
  max_field_bytes: 8192  # cut longer messages and values (containers split lines > 16 KB)
  sampling: {first: 100, thereafter: 100}       # flood protection, per second and message
  buffer: {size: 262144, flush_interval: 1s}    # buffered output, optional
log_level_data_id: order.log-level              # kitexx: the level follows this Nacos configuration
```

Versioning: semantic tags `vX.Y.Z`. Breaking changes bump the minor version
while we are on 0.x; services pin the version in their `go.mod`.

```sh
go test ./...
```

### Per-service accounts (v0.69.0)

- One datasource row per tenant; `${SERVICE}` in its `username` becomes this
  service's name, so the Valkey ACL user and the Kafka SCRAM user are the
  service (`ser-member`), the password still from `password_env`, which the
  service's own Secret sets. `redis.username` is the ACL user of a static
  configuration.
- The outbox has a `service` column: a relay sends only its service's rows,
  so with a shared outbox each service's Kafka account needs to write only its
  own topics. dev adds the column to an old table at start
  (`kafkax.OutboxServiceColumn`). Since v0.73.0 rows from before the column
  (`service = ''`) are sent by no relay (before, any relay took them, so any
  service sharing the database could have an event of another domain sent
  under its account); the relay logs a warning at start while one of them is
  unsent. Before upgrading, check `SELECT COUNT(*) FROM outbox WHERE service = ''
  AND sent_at IS NULL` is 0 in every database with an outbox.
- The S3 start check lists one key under the service's prefix instead of
  HeadBucket (a bucket-wide right): keys limited to the prefix start, a
  missing bucket or keys without the prefix still stop the start.
- Centrifugo: a service holds the API key, the token secret or both; one is
  enough. With the token secret alone Open does not call the server, and
  Publish / History fail.

### Delayed tasks own their kinds (v0.70.0)

A scheduler claims, counts (metrics, post-deploy check) and cleans up only
the kinds its service registered with `Handle`: several services may share
one `delayed_task` table and each one's rows are its own. Before, a service
claimed any due row and put the ones it had no handler for back, so two
services fought over each other's tasks. Any service may still `Schedule`
any kind (the owner runs it).

### A database per service (`mysql.source: service`, v0.71.0)

- Database and account are `<tenant>_<domain>` (tenant from TENANT_CODE, domain
  the service name without `ser-` with `-` as `_`, `mysql.domain` overrides),
  the password from `mysql.password_env` (default `MYSQL_SERVICE_PASSWORD`,
  set by the service's own Secret), the address from `infra.yaml`
  `mysql.<tenant>.addr` in Nacos: no platform-database lookup.
- Dual track: with the password variable or the tenant's address missing the
  runtime falls back to the `source: platform` lookup (the shared tenant
  database) and warns what to set up; inputs present but the database
  refusing the account fails the start, never falls back.
- The `mysql connected` log carries `rule`, `domain`, `fallback_reason`; the
  `mysql` verify check compares `DATABASE()` / `CURRENT_USER()` with the
  service's own under rule service and warns under rule fallback.
- A `source: static` address now goes through the takeover tunnel too.

