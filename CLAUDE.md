# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What this is

The shared Go library imported by every service that `devkit ngs` generates.
Three names to keep straight:

- Go module path: `github.com/devkit-infra/devkit-common`
- GitHub repository: `devkit-infra/devkit-common` (public)
- Local directory: `devkit-common` (sibling of `../devkit` and `../devkit-registry`; renamed from `common` on 2026-10-08)

It is a runtime dependency of production services, which is why it is its own
module rather than part of the devkit CLI or the template registry.

## Commands

```sh
go test ./...
go test ./kitexx/ -run TestLoggingMiddleware    # single test
go vet ./... && test -z "$(gofmt -l .)"         # what CI runs
```

A test that needs a database skips without `MYSQL_TEST_DSN_ROOT`, so a plain
`go test ./...` passes without saying anything about it (23 tests on
2026-12-24; `go test -v ./... | grep -- '--- SKIP'` lists them, and
`TestAgainstNacos`). CI's `mysql` job is the
same command with the variable set, against a `mysql:8.4` service
(`go test -race -count=1 -v ./...`, and `TESTX_REQUIRE_MYSQL=1` so that testx
fails instead of skipping when the server does not answer). On a laptop:
`MYSQL_TEST_DSN_ROOT='root:root@tcp(127.0.0.1:<port>)/' go test -count=1 ./...`
against the project's local stack or a throwaway `mysql:8.4`. Do not turn that
job back into a list of packages or `-run` names. It was one until 2026-12-24,
nobody added to it, and fifteen tests ran nowhere from the day they were
written, while the job stayed green: the six `TestAutoMigrate*` of
`kitexx/migrate_test.go` (they get their database through
`testx.WithFreshDatabase`, so no search for the variable's name finds them),
eight of delayx (`long_test.go`, `TestOwnKindsOnly`) and starrocksx's
`TestAgainstMySQL`. A new database test needs nothing but its skip. The
`nacos` job still names its one test (`-run TestAgainstNacos`): a second test
that needs `NACOS_ADDR` has to be added there by hand, or the job changed the
same way.

## Packages

- `zlog`: the company logger on zap. Design decisions that are easy to undo
  by accident:
  - *Two kinds of `*Logger`.* `zlog.With`, `Default()` and `Ctx(ctx)` follow
    the default, resolving the logger installed by `Init` each time they log
    (`Logger.core`, cached per installed default), because a package-level
    `var log = zlog.With(...)` runs before `main` calls `Init` and would
    otherwise stay on the start-up defaults. Loggers from `New`/`Init` and
    their children own their configuration.
  - *Fields are typed*, `zlog.Info("login", zlog.Int("uid", uid), zlog.Err(err))`.
    The alternating `"key", value` form was dropped on purpose: nothing checks
    it before run time. `Str`, `Int`, `Float` are generic (Thrift mixes int32
    and int64). `Field` is our own struct around `zap.Field`, not an alias,
    because it has methods (`.Blue()`).
  - *Caller.* The number of zlog frames between the caller and zap is fixed,
    and `z2` skips them: the logging function plus `core.log`/`core.logf`.
    `TestCallerOnEveryPath` guards it. The console prints the caller short
    (`callerPath`): relative to the working directory for files inside it,
    which GoLand's run window turns into a link (confirmed by the user); from
    the project directory for a sibling of the working directory
    (`common/nacosx/services.go`, `ser-user/handler/handler.go`); from the
    module on for the module cache (`github.com/cloudwego/kitex@v0.16.3/...`);
    absolute for the rest. The owner asked for the short forms on 2026-09-21
    because absolute paths made every framework record a very wide line.
    Until then everything outside the working directory was absolute, for the
    sake of the link; the owner confirmed on 2026-09-21 that GoLand's run window links the
    new forms too (with the project directory open). JSON uses zap's short form.
  - *No key twice in a record.* zap does not deduplicate; parsers keep the
    last duplicate and Elasticsearch rejects the record. So (1) a field named
    like a key of the record becomes `fields.<key>` (`fieldKey`, logrus's
    convention; `TestEveryRecordKeyIsProtected` and `TestIdentityFields` fail
    when a new record key is not added there), and (2) of two fields with the
    same key the later one wins, which is why the fields of `With` are kept in
    `core.added` and written with every record instead of being handed to
    zap's `With`, where they could no longer be replaced. Fields passed to the
    raw `Zap()`/`L()` logger bypass both.
  - *Two formats, same content*, except `identityFields` (`service`, `env`,
    `host`, `version`), which are JSON-only; that function is the single place
    for JSON-only content. The console encoder is our own (`console.go`):
    `key=value`, dimmed keys, values of several lines and stacks as a block
    below the record so that every frame is a link.
  - *Colors* are on unless `NO_COLOR` is set and deliberately do not test for a
    TTY: the GoLand run window is not one. GoLand's *test* window prints the
    escapes as text; judge the console format with `go run ./examples/zlog`.
    A colored field travels as `zap.Inline(coloredField)`; colored printf
    arguments are a `fmt.Formatter` (`color.go`), taken off in `core.logf` when
    the output is not a colored console. `logf` must not assign to `args`: go
    vet stops treating a function as a printf wrapper when it does.
  - *`Blocker`*: a value passed to `Any` that implements it is a block below
    the record on the console (`AddReflected`) and itself in JSON. `clipField`
    leaves it as it is instead of pre-encoding it to `json.RawMessage`, or the
    console could no longer ask it for its lines. It must not be a Stringer or
    an error: `zap.Any` would write those as a string.
  - *A log call never panics because of a value*, and the limit
    (`max_field_bytes`) changes nothing about that. `clipField` measures a
    value by calling its own `Error`, `String` or `MarshalJSON`, before zap
    and its recover: until 2026-12-24 a nil pointer in an error that is not nil
    was `<nil>` on a laptop (no limit) and a panic in dev, uat and prod (8192).
    It recovers and hands the field on unchanged, so that zap writes what it
    writes without a limit. zap does not recover from a `MarshalJSON`, with or
    without a limit: `reflectedEncoder` (JSON) and `AddReflected` (console) do.
    `TestValueThatPanics` has every case in both formats, with and without the
    limit. Every kind of value is cut (`TestMaxFieldBytesCutsEveryKind`): bytes
    as base64 that still decodes, arrays and objects measured with zap's JSON
    encoder (`fieldJSON`) and handed on as they came when they fit, because the
    console writes those its own way, and the `errVerbose` zap adds.
  - *Cost.* `core.log` checks the level before converting fields, so a call
    below the level allocates nothing; otherwise cost equals raw zap
    (benchmarks in the test file).
  - `Init` also redirects `log/slog` (and with it the std `log`) through
    `slogHandler`, which resolves the default logger per record and passes
    `testing/slogtest`. Before `Init` the logger is configured by `ZLOG_*`
    environment variables (`envOptions`): a service that cannot read its
    config logs before `Init`, and that line must be JSON in production.
  - `Init` (not `New`) announces the settings in effect as its first record,
    "logger configured" (`describe`, `core.announce`): a block below the record
    on the console with `(default)` behind what was not set, an object
    `"config": {...}` in JSON so that its keys cannot clash with the record's.
    It and the typo warnings of `New` go to the zap core directly
    (`core.write`), past the level: at `level: error` a warning about a typo
    would otherwise hide itself. Tests that count records after `Init` reset
    their buffer first. `Options.ServiceNote`/`EnvNote` (not from YAML) let the
    code that fills in those two values say where they are from; `kitexx` does
    ("from service.name", "from APP_ENV", "APP_ENV is not set"), because zlog
    can only tell "default" for what it defaults itself. In JSON the remarks
    are `config_notes`, placed before the `config` namespace, which swallows
    every field after it.
  - Sampling reports what it drops (`sampling.go`, zap's `SamplerHook`): per
    second, level and message one record "zlog: records dropped by sampling"
    at the level of the dropped records, written to the core *behind* the
    sampler so that it is never sampled itself, with the identity fields. No
    goroutine while nothing is dropped: the first drop of a window arms a
    one-shot timer. `sync` and `stop` flush the pending count and stop that
    timer, which is also why a test that samples must `Sync` before it reads
    its buffer (the timer would write into it later, a data race). At most
    `maxDropKeys` messages are tracked per window, the rest counts as "(other
    messages)".
  - `Sync` drops EINVAL/ENOTTY/EBADF: stdout as a terminal or pipe cannot be
    synced. `Options.JSON` is the deprecated key of the old `log` package,
    still read so that an upgraded service does not silently turn to console
    output. `zlog/zlogtest` captures or silences the default logger in tests.
  - Deliberately not done: JSON keys stay in zap's order (`level` before
    `time`; changing it means writing a JSON encoder of our own, and collectors
    do not care), and a message of several lines stays as it is on the console
    (JSON is one line regardless). There is no limit on the size of a whole
    record, only per value (`max_field_bytes`).
- `config`: `Load(dir, &cfg)` reads `<dir>/<APP_ENV>.yaml` (default `local`: a developer's machine; the
  deployed environments are `dev`, `uat` and `prod`), parses into `yaml.Node`
  first, and expands `${VAR}`, `${VAR:-default}` and `${VAR:?message}` inside
  scalar values only (preserving bare `$` literals and quotes/backslashes in
  environment values; unknown `${...}` forms are errors). `TakeoverMarker`
  includes `Version` (`config.TakeoverVersion = 1`, pinned by
  `config/testdata/takeover_marker.json`).
- `kitexx` shutdown design, which is easy to get wrong: Kitex's `Stop()` runs
  its own shutdown hooks, then deregisters, then closes the listener and
  drains, and `svr.Run()` returns only after all that. Therefore (1)
  `delayedRegistry` wraps the Nacos registry and sleeps *after* the real
  `Deregister`, because callers still hold the instance in their cache;
  (2) shutdown hooks run in four explicit stages (`StageIngress` ->
  `StageWorkers` -> `StageService` -> `StageInfra`, LIFO within each stage,
  with per-hook and total timeout budgets) so callback listeners, Kafka
  consumers, delayed-task pollers and the outbox relay stop before service
  `OnShutdown` hooks and before Kafka/ID/Redis/MySQL/tracing close;
  `NewRuntime` and `Runtime.Run` roll back registered hooks on start-up
  failures, and `SignalContext` forwards `SIGINT`/`SIGTERM` (plus `SIGHUP`
  unless ignored) into `WaitIDLDepsContext`, `RunJob`, `RunVerify`, and
  `RunDLQ`;
  (3) `shutdown.deregister_wait` is a `*config.Duration` so an explicit `0s`
  differs from "unset" (default 3s), and applies with or without Nacos.
  (4) `kitexx/health.go` holds readiness: `/readyz` is 503 until the server
  listens and registers, and from the first termination signal. `kitexx.Run`
  only observes signals alongside Kitex's own handler and unsubscribes after
  the first one, so Kitex still stops the server and a second Ctrl-C still
  kills the process. `Runtime.Run` watches for a signal during start-up
  (`signalContext` with `health.BeginShutdown`) and hands over to Kitex with
  `stop()` followed by `health.Draining()`: `stop()` waits for the watching
  goroutine, which may hold a signal it has taken out of the channel and not
  reported yet (`TestStartupSignalIsNotLostAtTheHandoff`); without the wait
  the server started with the signal already consumed, never ready and never
  stopping. The metrics listener closes after every other shutdown
  hook; `metricsx` receives the probe handlers through `SetProbeHandlers` and
  imports no other devkit-common package.

- `nacosx/services.go`: `WatchServices`, the owner's requirement that every service logs who came,
  who went and everything that is alive (name, number of instances). It needs a naming client of
  its own with `UpdateCacheWhenEmpty`: measured against Nacos 2.4.3, the default client is never
  pushed the departure of a service's last instance and `SelectAllInstances` keeps returning it.
  Do not "simplify" it onto the shared client, and do not turn the protection off for the calling
  path. Nacos keeps a service name in its list after the last instance is gone, so the overview
  counts instances, not names. New names are polled (`serviceListInterval`, 3s), instances pushed.
- `nacosx`: one `Client` per process (`Shared`, reached from services through
  `kitexx.Nacos`) for registration, discovery and configuration. What it is
  built around are facts of nacos-sdk-go v2.3.5 that are easy to forget:
  - *`Probe` runs in `New` before the SDK client is created*: the SDK does not
    fail on an unreachable server, it retries in the background and the first
    call fails with "client not connected, current status:STARTING". Nacos 2.x
    needs the main port and main port + 1000 (gRPC); both are dialled, any one
    reachable server is enough. `kitexx.Nacos` adds the `registry_disabled:
    true` hint, because only it knows that setting.
  - *SDK log* (`sdklog.go`): `logger.SetLogger` before the first SDK client
    exists is kept, because the SDK's `InitLogger` returns when a logger is
    there. One logger per process, so the level of the first client counts. Default threshold warn: at
    info the SDK prints the content of every configuration it receives.
    `sdkFrames` works like `klogFrames`; `TestSDKLogGoesThroughZlog` guards it.
  - *Configuration listeners* (`config.go`, type `watch`): the SDK runs a
    listener as `go listener(...)`, with no recover, no order between two quick
    changes, and once right after `ListenConfig` when the snapshot file differs.
    So there is one SDK listener per configuration, ours; it serializes,
    deduplicates by md5, recovers, and fetches the content from the server
    instead of trusting the pushed one (of two pushes that overtook each other
    the older would win). A deleted configuration arrives as "".
  - *`DisableUseSnapShot(true)`*: otherwise `GetConfig` silently answers from
    the cache directory when the server does not. Decided with the user: no
    Nacos at start means no start.
  - *`Value[T]`* (`value.go`): every change decodes into a new `T` and swaps an
    `atomic.Pointer`; never decode into the `T` in effect (data race, and a
    failed decode would leave half of it). Strict decode first, lenient second:
    unknown keys are a WARN naming them, not a rejection. The record of a
    change is written before the hooks run. Lock order is `Value.mu` then
    `watch.mu` in `Watch`, the reverse in a change; that is safe only because
    the Value is not a subscriber before `follow` returns.
  - *Diff and masking* (`diff.go`): the two documents are flattened to
    `a.b.c` and compared as strings, lists as one value. Keys that look like
    secrets are masked in "config loaded" and in changes (`isSecret`); a list
    that contains such a key is masked as a whole. `Changes`, `settings` and
    `InstanceChanges` are `zlog.Blocker`s: lines on the console, values in JSON.
  - *Naming* (`naming.go`): `Subscribe` of the SDK calls the callback from
    inside the call, on the same goroutine, hence `service.subMu` apart from
    `service.mu`. The SDK does not process a pushed empty instance list
    (`updateCacheWhenEmpty` false, its protection against a Nacos that lost its
    data), so the last instance of a service never "leaves" for callers;
    `observe` therefore ignores an empty look-up. Instances are registered in
    cluster "DEFAULT" because kitex-contrib/registry-nacos did, and services on
    common <= v0.3 still do; look-ups do not filter by cluster.
  - *Connection state* can only be polled (`ServerHealthy`): listeners exist
    on the SDK's internal rpc client only. After a reconnect the SDK redoes
    registrations and subscriptions itself (seen with a restarted server).
  - *Outage* (`outage.go`, process-wide like the SDK's logger): measured
    against a stopped server the SDK wrote 119 warn/error records in 25 s. Now
    the first record that matches `lostSigns` starts the outage at once (the
    poll would be up to 2 s late), "nacos connection lost" carries it as
    `cause`, everything the SDK says at warn or above until the clients report
    healthy again is counted instead of written (`sdk_records_hidden`), with a
    reminder every 30 s. `sdk_log_level: debug` switches all of that off.
    `routine` in `sdklog.go` is the other filter: warn records the SDK writes
    with every read of a configuration (no failover file, no encrypted-data-key
    file, "config data not exist"), taken down to debug. Both lists are
    substrings of SDK messages: check them when the SDK is upgraded, against a
    real server (`docker stop nacos` while `examples/nacosx` runs).
  - *One instance per service and client*: Nacos 2.x ties an ephemeral instance
    to the gRPC connection, a second `Register` for the same service replaces
    the first (the integration test first got this wrong).
  - Fields are `name=`, not `service=`: `service` is a key of the record and
    would come out as `fields.service`.
  - *Offline client* (`Offline`, what `kitexx.Nacos` returns with
    `registry_disabled`): configurations are files `<conf dir>/nacos/<data id>`,
    polled once a second, through the same `watch` as the real thing.
  - Tests put fakes underneath (`fake_test.go`; `NewFrom` for other packages).
    `TestAgainstNacos` needs `NACOS_ADDR` and runs in the CI job `nacos`
    against a real server. Since 2026-09-21 the user's Mac has Docker Desktop
    and a container `nacos` (nacos-server v2.4.3, standalone, 8848 + 9848):
    `docker start nacos`, then `NACOS_ADDR=127.0.0.1:8848 go test ./nacosx/`.
- `kitexx/nacos.go`: registry and resolver of our own on top of `nacosx`
  (kitex-contrib/registry-nacos is no longer a dependency; it logged nothing).
  Resolve returns an error for an empty list, or Kitex would cache it.
- `kitexx/klog.go` routes Kitex's klog through zlog, using the raw zap logger
  with `AddCallerSkip(klogFrames)` so that `caller` is the line of Kitex that
  logged, and so that the panic stack keeps the key `stack` (a zlog field of
  that name would become `fields.stack`). A multi-line message is split into
  message + `stack` so it stays one record.
- `kitexx` trace_id: `LoggingMiddleware` reads the persistent metainfo value
  `TRACE_ID` or creates one, puts it back into the context and into the logger
  of the request (`zlog.Ctx(ctx)`). It only crosses the wire because
  `ClientOptions` selects the TTHeader transport and `Options` adds the server
  meta handler; verified with two real Kitex services, not only unit tests.
  `log_level_data_id` makes the level follow a Nacos configuration
  (`loglevel.go`, through `Client.Get` and `Client.OnChange`); failing to set that up is a warning, not a start failure.
- *A business answer reaches no middleware as an error* (Kitex v0.16.3): the
  server's `invokeHandleEndpoint` moves the BizStatusError a handler returns
  into the RPCInfo and returns nil (`BizError` does the same for our
  middlewares, or the client would see a transport error); on the client the
  TTHeader meta handler puts the response's code into the RPCInfo and only
  `Call` returns it, after every middleware. Every middleware that judges
  the outcome after `next` must read `bizCode(ctx, err)` (validate.go):
  Idempotency (v0.73.1), ServerMetrics / ClientMetrics, LoggingMiddleware and
  ClientRequestID (v0.74.0; until then they took a business answer for
  a success). `realkitex_test.go` checks this against real Kitex (generic
  JSON server and client over TTHeader), not against our idea of it. The
  request log writes the code, never the message: thrift-gen-validator puts
  the refused value ("current value: <value>") in a pattern rule's message,
  passwords included; since v0.74.1 `FriendlyValidation` (validate.go,
  `echoedValue`) also strips it from the 1001 message the client gets for the
  rules that echo the field's text. Level: INFO, WARN for 5000-5999 (`serviceFault`).
- `hertzx`: kitexx for API services on Hertz (`devkit nas`, template `hertz-service`).
  `hertzx.Config` is an alias of `kitexx.Config` on purpose (one set of conf files and docs, and
  `kitexx.ClientOptions(cfg)` for the RPC services behind the API). It reuses, not copies,
  `kitexx.Bootstrap`, `ListenAddr`, `Registration`, `DeregisterWait`, `DrainTimeout`,
  `RunShutdownHooks`, `NewTraceID`, `TraceIDKey`. `Run` replaces Hertz's `Spin` because Spin runs
  the shutdown hooks, the deregistration and the transport shutdown concurrently and its registry
  registers one second after start regardless of the listener (read in Hertz v0.10.6); Hertz also
  panics when the port is taken, so `run` probes the port first and recovers. The trace_id enters
  as `X-Trace-Id` (validated by `looksLikeID`) and is stored as the same metainfo persistent value
  kitexx reads, which is what makes it reach the RPC services. `hlog.go` is `kitexx/klog.go` for
  the other logging package. Verified on a real Nacos: HTTP -> API -> RPC with one trace_id, the
  stop order, registration with `protocol=http`.
- `kitexx`: the glue a service's `main` uses. `Options(cfg)` returns Kitex
  server options (basic info, listen address, logging middleware, meta
  handler, Nacos registry unless `registry_disabled`) and installs the logger.
  It refuses, before anything starts, a developer's machine that would
  register in a Nacos that is not on it (`nacosx.Config.CheckRegistration`:
  `config.IsLocal()` and a Nacos address that is not loopback; the owner's
  rule, since a laptop in the shared Nacos receives everybody's requests);
  `nacos.register: false` is the way to work against such a Nacos, and the
  planned "dev takeover" relies on it. `service.advertise` is registered
  instead of the listener's address (containers behind a mapped port).
  `Nacos(cfg)` returns the client of the process, `WatchConfig[T](cfg)` the
  configuration that refreshes itself (data id `config_data_id`, default
  `<service.name>.yaml`),
  `ClientOptions(cfg)` returns TTHeader transport, caller name and the Nacos
  resolver (no resolver with `registry_disabled`), `Run` starts the server and
  syncs the logger on exit. `kitexx.Config` is meant to be embedded
  inline in the service's own config struct; the `kitex-service` template in
  `../devkit-registry` depends on its field names and YAML keys.
- `otelx`: OpenTelemetry for the process, deliberately on the official SDK and
  not on kitex-contrib/hertz-contrib `obs-opentelemetry` (built against Kitex
  0.11 / Hertz 0.9, and they drag metrics along). `Init` installs the W3C
  propagator always and a real provider only when `otel.endpoint` is set
  (empty = off: no-op provider, nothing recorded, old trace_id behaviour);
  `kitexx.Bootstrap` calls it and registers the flush as an `OnShutdown` hook.
  The resource is built `NewSchemaless`: merging a schema'd resource with
  `resource.Default()` fails on a schema version mismatch, and the semconv
  package has to be the one of the SDK version (`v1.43.0` for otel 1.47; it
  no longer has `RPCSystemKey`/`RPCService`, hence the literal `rpc.system`
  and `rpc.service` keys in `kitexx/tracing.go`). `WithRemoteTraceID` is how
  a caller that sends only a 32-hex id (X-Trace-Id, TRACE_ID) ends up in the
  same trace: a remote parent with that trace id, a span id made from its
  second half, sampled.
- `kitexx/tracing.go`, `hertzx/tracing.go`: the spans. Server span first in
  the middleware chain (`Options` adds `ServerTracing` before
  `LoggingMiddleware`; `hertzx.New` uses `Tracing(), RequestLog(),
  Recovery()`), so that `ensureTraceID` / `RequestLog` log the span's trace id
  and the clients a handler calls make child spans. The propagator reads and
  writes *transient* metainfo values through `metainfoCarrier` (the TTHeader
  carries them one hop, the life of a traceparent; `Set` must replace the
  context, hence the pointer), and HTTP headers through `headerCarrier`. The
  trace_id precedence is: span's trace id, else TRACE_ID / X-Trace-Id, else
  new; and whatever wins is written back as TRACE_ID so older services still
  get it. `tracing_test.go` in both packages runs against an in-memory span
  recorder (`tracetest.SpanRecorder`); `recordSpans` restores the no-op
  provider, because the provider is process-global.
- `mysqlx` and `kitexx.Runtime` (`runtime.go`): the owner's rule is that the
  framework code of every service is the same and configuration decides what
  is used, and that a colleague never writes "get the database": `NewRuntime`
  (Bootstrap + whatever `mysql.enabled` asks for, before Nacos registration,
  so a service without its database never takes traffic) fills `Runtime{Config,
  DB}`, the generated `main.go` passes it to `app.Setup`, the generated
  `repo.New(rt)` stores `rt.DB`, and handlers call repo methods. `Options(cfg)`
  stays as `NewRuntime` + `rt.Options()`; `hertzx.New` takes the Runtime
  (breaking, hence v0.9.0). `mysql.source platform` reads the platform
  database's address from `infra.yaml` in Nacos (`mysql.platform.{addr, db,
  user, password_env}`), its password from that variable, then the tenant's row
  (`TENANT_CODE`) from `platform.datasource` (`mysqlx.Resolve`, plain
  database/sql); every password is an environment variable named by data, never
  in data. GORM: `SkipDefaultTransaction`, `NowFunc` UTC, the DSN pins
  parseTime/loc=UTC/time_zone/utf8mb4 and timeouts, `zlogger` bridges GORM's
  logger to `zlog.Ctx(ctx)` (debug / slow warn / error, `ErrRecordNotFound` is
  not an error), `traceStatements` (tracing.go) makes each statement a span,
  named `<operation> <table>`, with the statement and never its values. It
  replaced `gorm.io/plugin/opentelemetry` on 2026-12-24, whose names and
  attributes it kept (compared span by span on 20 kinds of statement): that
  plugin imports the ClickHouse and PostgreSQL drivers unconditionally, which
  linked 52 packages into every service and had pgx and ch-go to be raised
  for their vulnerabilities. Do not bring it back for a feature: it is six
  pairs of callbacks. `gorm.Open` dials by itself, so a
  database that is down fails at "connect to", not at the ping; both carry the
  same `hint`. `TestAgainstMySQL` needs `MYSQL_TEST_DSN_ROOT` on any TCP
  address and account, which it parses (ParseDSN) and writes into its
  datasource rows (it assumed `127.0.0.1:13306` and root until the next
  version): CI's container is `root:root@tcp(127.0.0.1:13306)/` (job
  `mysql`), a laptop uses the project's local stack (3306) or `docker run -d
  --name mysqlx-test -e MYSQL_ROOT_PASSWORD=root -p 13306:3306 mysql:8.4`.
  `ResolveKind` joins host and port with `net.JoinHostPort` (an IPv6 host
  came out as `::1:3306`). `Runtime` must not grow service-specific fields; the next
  infrastructure (Redis, Kafka) gets the same shape: a config section with
  `enabled`, opened in `NewRuntime`, a field on `Runtime`.
  *SQL records carry no bound values* (v0.82.0; until then every
  environment's ERROR records, and dev's DEBUG ones, held callback bodies
  with their signatures, payer names, authenticator seeds): `zlogger`
  implements `gorm.ParamsFilter`, and that alone is NOT enough: for
  `Raw(...).Scan` / `Model(...).Scan` GORM (v1.31.2) swaps in its own
  recorder logger, whose filter is the package variable
  `logger.RecorderParamsFilter` (default: keep the values), and hands our
  `Trace` a statement with the values already in it. mysqlx sets that
  variable once in `init`, steered by the atomic `recorderValues` (assigning
  it in `Open` would be a data race between handles opened and used side by
  side under `-race`), the number of open handles with log_values: `Open`
  counts one, `Close` takes it back. `mysql.log_values` puts the values back only when
  `config.IsLocal()` and not in takeover mode (the `httpx` `debug` rule),
  with a WARN either way. `maskValues` replaces the value MySQL quotes in
  1062 / 1366 / 1292 texts in the *logged copy* of the error (greedy
  regexes, the value may hold quotes) and in the span's; the error returned to the caller is
  never touched, services match on its text. `MaskValues(text)` is the same
  for code that has only the text, and `kitexx` (`LoggingMiddleware`,
  `ServerTracing`, `ClientTracing`, `klog.go`) applies it to unhandled errors
  leaving a handler so quoted SQL bound values never reach RPC logs, spans, or
  calling services while handlers inside the server still see the raw driver
  error. `logvalues_test.go` runs every
  statement shape on a DryRun handle; the duplicate-key case is a subtest of
  `TestAgainstMySQL` (from the time CI's mysql job picked its tests by name;
  it runs every test now, see Commands).
  *`Tx`* (v0.83.0, `tx.go`): a transaction that reruns after a deadlock;
  several services had each written their own. Only 1213, not 1205: the statement has already
  waited 50 s by then. The random wait before a rerun is needed, see
  `retryDeadlock`. Nested (`ConnPool` is a `gorm.TxCommitter`) it must run
  once: a deadlock ends the whole transaction, not the savepoint, so an inner
  rerun would commit without what the outer one had written. The subtest in
  `TestAgainstMySQL` first proves that its two transactions do deadlock
  under plain `db.Transaction`.
- `mysqlx/replica.go`: optional `mysql.read_addr` opens a separate pool for
  `Runtime.ReadDB`; every connection sets `transaction_read_only`. Without it
  `ReadDB` is a read-only handle on the primary's pool (`WrapReadOnly`), where
  the GORM guard is all there is: `readStatementAllowed` therefore scans the
  statement like MySQL does (`readTokens`) and judges the statement, not its
  first word: `WITH ... DELETE`, a second statement behind `;` and the
  executable comments (`/*! ... */`) are refused. A configured replica never
  falls back to the primary. `closeMySQL` closes both pools once.
- `redisx/statbuffer.go`, `kitexx/statbuffer.go`: statistics only, never
  financial ledgers. Lua moves increments into a pending batch; MySQL records
  the batch id and writes counters in one transaction; only then is the pending
  batch deleted. The final flush runs at the beginning of `StageInfra`.
  `mysqlx` and `redisx` do not import each other.
- `redisx`: the `mysqlx` shape for Redis / Valkey (`Config` with enabled /
  source / role, `Target`, `Open` with `redisotel` tracing, `New` for programs
  that are not services). `source platform` reuses `mysqlx.ResolveKind` with
  kind `valkey` (`db_name` is the database index, `TargetFromRow`); the
  platform database lookup is `platformDatabase` in `kitexx/runtime.go`, shared
  with MySQL. Tests run on miniredis (`RunT`, `RequireAuth`).
- `kitexx/migrate.go` (v0.55.2): `migratePlan` reads the models' tables in ONE snapshot (two
  information_schema queries filtered by table name; `snapshot`) and compares in memory, keys
  lowercase. Plan kinds: create, addColumns, addIndexes, alterColumns (type / nullability /
  default differ; `normalizeType` strips integer display widths, maps bool to tinyint(1)) and
  `narrowing` (`narrows`: shorter sized string, smaller int rank or signed->unsigned, fewer decimal
  digits, text->sized, smaller text kind) which `refuseNarrowing` turns into a start-up error.
  No change -> return before the lock; otherwise lock, re-plan, `DB.AutoMigrate(only the changed
  models)` and log what the database shows afterwards (`tablePlan.applied`), so a planner false
  positive costs one GORM pass and a `checked, nothing to change` line, never a spurious ALTER.
  Before: HasColumn / HasIndex per column, planned twice -> ~800 queries for ser-admin's 20
  tables, 2.6s per start and per test (the owner asked why a handler package took 60s).
- `mysqlx/migrate.go`, `kitexx/migrate_sql.go`: explicit `--migrate`, before
  `NewRuntime` and `app.Setup`. One dedicated connection holds `GET_LOCK`
  throughout and is discarded afterwards; every statement uses that connection.
  The history is per service (`MigrationOptions.Service`, kitexx passes
  `service.name`): services that share a database (`mysql.source platform`,
  nine of sportsbook's) each migrate the tables they own, so both record
  tables carry a `service` column, the lock is `<database>/<service>`, and
  only creating or converting the record tables takes the database's lock
  (`createTables`). It was per database until the review of 2026-12-29: the
  second service was told the first one's files had changed or were missing.
  `schema_migrations` keeps `version` and `dirty`, one row per service, for
  `--verify` (`migrationsClean`, its own row); a table without the service
  column is another tool's (golang-migrate), adopted by a baseline, which
  adds the column. A service that finds tables and no records of its own is
  asked for a baseline, `0` included: nothing says whose the tables are.
  `schema_migrations_audit` records attempts. MySQL DDL commits implicitly, so a
  failure stays dirty until `--migrate-resolve`. Never run in takeover mode.
  `rt.AutoMigrate` remains the read-only drift check in uat and prod.
- `kitexx/idldeps.go`: the dependency gate. `make gen` writes `idl.deps` (IDL generation =
  `git rev-list --count <idl.lock> -- <service>/`, for the service and each IDLS dependency; the
  template copies it to `cmd/<svc>/idl.deps`, main.go embeds it, `SetIDLDeps`). Instances register
  `idl.gen` / `idl.deps` in Nacos (Kitex: `EndpointBasicInfo.Tags`; hertzx: the registration
  metadata); `WaitIDLDeps` runs before listening in `hertzx.run` and at the top of `Runtime.Run`
  and waits (poll 2s, log every 30s, give up after 10m with exit 1 so the deployment restarts the
  pod and the startupProbe keeps waiting) until every dependency has usable instances at
  `idl.gen >= need`. Rules decided with the owner (2026-10-18): off on local / registry_disabled /
  `DEPS_GATE=off`; an instance without `idl.gen` is *not* waited for (transition), neither is a
  dependency whose `idl.deps` names this service (cycle), and a dependency that has zero instances
  registered from the start opens with a cold-start WARN after a bounded wait (`depsGateZeroInstanceWait`,
  60s) so mutually dependent services starting from zero do not deadlock; `--verify` has the same check
  (`idl-deps`). `verifyx.Run` retries a failing check for `RetryFor` (RunVerify: 2m every 10s).
  Tests fake the lookup (`waitIDLDeps(d, lookup, ...)`), nothing needs a Nacos.
- `kitexx/idempotency.go`: the owner's API rule "money and state-changing
  requests carry a request_id" made automatic. A method is idempotent when its
  Req has a `request_id` field (Kitex getter `GetRequestId`, max 256 bytes);
  the middleware unwraps the `*Args` (`GetFirstArgument`), claims a collision-free
  key (`idem:<service>:<method>:u:<realm>:<uid>:<hash>` for logged-in calls,
  `idem:<service>:<method>:s:<from>:<hash>` otherwise) under a short renewed
  lease (`internal/lease`, 60s), keeps the JSON of the `*Result`'s `Success`
  (pointers, slices, maps, values, or void) alongside a SHA-256 request
  fingerprint for 24h, replays matching repeats, and refuses parameter
  mismatches on the same `request_id` with 1001. Fail closed:
  no Redis or Redis down is 5002, never a second execution; a handler error or
  business error releases the lease (and an abandoned lease expires in ~60s).
  Codes 1001 / 1002 / 1003 / 5002 are in the idl repository's
  errors/common.thrift. It is installed by `rt.Options()` unconditionally (count it in
  `TestOptionsWithoutRegistry`); tests use the generated shapes as hand-written
  structs on miniredis.
- `starrocksx`: database/sql on the go-sql-driver connector (StarRocks is
  MySQL-protocol), `prepare` scans the SQL respecting quotes, backslash escapes,
  and `--` / `#` / `/* */` comments, rewrites `:tenant` placeholders outside
  strings/comments to `?`, and refuses multi-statement `;`, non-SELECT writes
  (`WITH` DML, `INTO OUTFILE` included), or statements without a real `:tenant`
  filter; `scanRows` maps columns to struct fields by `db`
  tag / snake_case (error on an unmapped column) or scalars; MaxRows cap.
  Runtime.Report via `openReport` (infra.yaml `starrocks` block for source
  platform; static assumes tenant_a when TENANT_CODE is empty). Tests run
  against MySQL (MYSQL_TEST_DSN_ROOT).
- `EgressConfig` (`egress:`): the provider-namespace rule in openProviders
  is `check` (default true) + `namespace_suffix` (default "-provider"); the
  constant stays as the default. Nothing else in kit-common names a
  deployment convention of one project; keep it that way (project facts
  live in idl/devkit.yaml, conf and infra).
- `kafkax` dedupe: `SetDedupe(rdb)` (runtime: when rt.Redis and
  kafka.dedupe.enabled != false; testx too). Two phases since v0.82.0 (the
  key used to be written as handled *before* the handler, so a consumer
  killed mid-handler lost the event to "duplicate"; found in a review of a
  payment consumer). In `process`, after the envelope decodes, `claim`: SETNX
  `dedupe:<svc>:<topic>:<id>` = `p:<instance uuid>` PX `inflight_ttl` (60s,
  floor 5s; `minInFlightTTL` is a var for the tests), renewed every ttl/3 by
  `hold` (compare-and-pexpire script, like redisx's lock); `confirm` after
  the handler returned nil: SET `1` EX `ttl` (24h, unconditional);
  `release` on a handler error (compare-and-del: never another's claim, never
  a `1`), so the dlq park / replay path is as before. Any value without the
  `p:` prefix is "handled" (the old versions' `1` too) -> result "duplicate",
  return (offset committed). A claim of another consumer is waited for
  (poll 500ms; the wait ends on the *caller's* ctx, because the ctx the
  handler gets is the record's span context, which nothing cancels) and
  taken over after 2 x ttl with a WARN. Redis error -> handle anyway (warn),
  no claim. `dedupe_test.go` simulates the kill by closing the dead
  consumer's Redis client and stopping it before its handler returns.
- `kafkax.DLQ` (the `--dlq` tool, `kitexx.DLQFlag` / `RunDLQ`, run after
  app.Setup so `c.subs` names the dlq topics): kadm on the producer client
  for ListEndOffsets / FetchOffsets (GroupIDNotFound = never committed) /
  CommitOffsets of the tool group `<service>-dlq`; pending = committed..end,
  read with a group-less kgo client via ConsumePartitions; replay strips the
  park headers (error, source-topic, consumer) and adds replayed-from. Lag
  gauge `kafka_consumer_lag{topic}` is HighWatermark - last offset - 1 per
  poll (max over partitions). Test TestDLQTool on kfake.
- `kitexx.Limits` (first middleware in Options): in-flight counter (atomic)
  and a fixed 100ms-window QPS counter, refusing through `BizError(ctx,
  NewBizStatusError(CodeBusy 5003))`; `connectionLimit` adds Kitex's
  `WithLimit{MaxConnections}` + a reporter for the metric. Probed: Kitex's
  QPS limiter closes the connection ("EOF peer close" at the client, not an
  ErrOverlimit), which is why QPS is ours. Metric rpc_server_rejected_total.
- `idx`: 53-bit snowflake: 41 time bits from Epoch 2026-01-01 above 12 low
  bits split by `id.instance_bits` (default 5 + 7; `Instance(id, bits)` to
  decode). 53 so the id is exact as a JSON / JavaScript number: no string form
  at the gateway (the user asked for this over 64 + string after weighing the
  trade-offs; capacity is 32 replicas x 128/ms per service by default). `Next`
  waits out a full sequence and a clock at most 5 s back; anything else it
  cannot be sure of is a panic (`NextContext`: an error), because a duplicate
  id is worse. Instance lease in Redis (`idx:<svc>:<n>`, TTL 90s, renewed
  every 5s, not certain any more 80s after the last renewal was sent). Since
  v0.84.0 the lease has a protocol, for the case that Redis loses its data:
  the holders learn of it at their next renewal, and until then a new replica
  saw their numbers as free (two replicas, one number, the same ids). Now
  Close leaves a note `idx:<svc>:<n>:released` with the last millisecond used;
  a number with the note is taken at once and goes on after that millisecond;
  a free number *without* it is claimed (`new/<value>`), and the claimer waits
  `settle` (10 s) before the first id; a holder that finds its key gone or
  claimed sets it again, and the claimer tries another number. So only the
  first start of a service in an environment, and a start after data loss,
  waits. Lowering `renewEvery` or raising `settle` together is fine, letting
  `settle` fall below two renewals is not. No Redis: INSTANCE_ID; else only
  `Options{Local}` (config.IsLocal, not in takeover mode) allows the
  fnv(hostname) fallback, a deployment gets a generator whose Next panics with
  ErrNoInstance. Runtime.ID is made in NewRuntime after Redis; testx makes one
  too (Local, so that no test waits).
- `testx`: builds `kitexx.Runtime` by hand (exported fields) on miniredis,
  kfake, an httptest Centrifugo API (`/api/<method>`, records publish), and
  for `WithMySQL(dir)` a `test_<svc>_<n>` database on MYSQL_TEST_DSN_ROOT
  (go-sql-driver ParseDSN; multiStatements for the `*.up.sql` files; t.Skip
  when the server does not answer) opened with mysqlx.Open, plus
  `delayx.New` (poll 50ms). Cleanups run last first: the handle's pool is
  closed, then the database dropped, then the admin connection closed (the
  pool was never closed until v0.74.0: 5 idle connections per test
  until the process ended, 1040 under a large `-count`;
  `TestRuntimeMySQLClosesItsPool`). `Start` = Kafka.Start +
  StartOutbox + Delay.Start (if handlers); `RunDue` = Delay.RunOnce
  (exported for this). Gateway helpers wrap ut.PerformRequest. Its MySQL
  test runs in CI's mysql job like the outbox's.
- `hertzx.Guard` (installed by New after the request log, before
  RequireLogin): `kitexx.GuardConfig` (`guard:`), `Rate` parses "N/s|m|h" /
  "off" (empty string stays unset so `PerIP()` keeps its 600/m default).
  Fixed-window counters (IPv6 addresses grouped by `/64`): Redis INCR+PEXPIRE
  pipeline bounded by a 150ms timeout and 5s outage cooldown when `rt.Redis` is
  set, else an O(1) two-generation in-memory map capped at 10,000 keys per
  generation. Per-route limits, body caps, `@perm`, `@audit` and `@public`
  normalize Hertz `:param`/`*param` patterns via `openapiPath` to match OpenAPI
  `{param}` paths, and HTTP method labels/spans normalize to a closed set
  (`GET`..`OPTIONS` or `other`, unmatched routes as `unmatched`). `hertzx.Run`
  / `Serve` also execute `rt.OnStart` starters and `rt.Kafka.Start` before
  accepting traffic.
- `redisx` lock and cache: `Open` takes an optional service name kept as the
  connection's ClientName; `Namespace(rdb)` reads it back and `keyOf` builds
  `lock:<svc>:<name>` / `cache:<svc>:<name>:<id>`. `WithLock` is a lease
  (`internal/lease`, below) under a random token; losing it cancels fn's ctx
  (ErrLockLost), and it is given back in a defer, because a handler's panic
  is recovered further up and the process lives on with whatever fn left
  behind (until v0.84.0: a lock renewed for good, a cache key blocked for
  good). `Wait` retries every 50ms. `Cache[T]`: GET / JSON, one loader per key
  and process (sync.Map of calls; a waiter leaves at its own deadline, and
  loads itself when the one that was loading gave up because *its* ctx
  ended), SET with ±10% jitter, `Negative` stores a tombstone ("\x00nf") for
  the not-found error, Redis errors fall back to the loader (warned once a
  minute), nil client = loader only. `Open` sets `ContextTimeoutEnabled`:
  without it go-redis ignores the deadline of a command's ctx, and a Redis
  that accepts connections and answers nothing holds a request for 40 s.
  Tests on miniredis (it supports CLIENT SETNAME).
- `redisx/sliding.go`, `hertzx/sliding.go`: optional sliding window limits per
  custom dimension, in addition to the per-IP limits of `hertzx.Guard`. One
  Lua script and one hashed key per decision use Redis `TIME`; Redis failures
  are fail-closed unless `FailOpen` is set. Metrics use the fixed limiter name,
  never the dimensions.
- `internal/lease`: a key in Redis held by this process (SET NX PX, renewed
  every ttl/3, compare-and-delete), used by `redisx.WithLock` and by whatever
  else must have one holder. The point of having it once is the second way to
  lose a lease: Redis answering "gone" is one, Redis *not answering* until the
  key may have run out is the other, and a ticker that only logs a failed
  renewal misses it: two replicas then settle the same match. A watchdog
  timer ends the lease a tenth of the ttl before the key can run out, counted
  from when the last successful renewal was sent. It is a timer of its own
  because the renewal itself may hang.
- `delayx`: run-once-at-a-time tasks in the service's MySQL (`delayed_task`,
  `delayx.DDL`), the same shape as the outbox: `Schedule` inside the business
  transaction, a poller per process (`Start` from the runtime's OnStart, only
  when `Handlers() > 0`, so a service that schedules nothing never polls a
  table it does not have) claims due rows with `FOR UPDATE SKIP LOCKED`, marks
  them `running`, runs the handler with the kind's timeout (`Timeout(d)`
  option, else `delay.timeout`), then `done` / `pending` with backoff (1m <<
  n, cap 1h) / `failed` after `max_attempts`. Since v0.54.0 (the sportsbook
  export, 2026-10-17): every running task heartbeats `locked_at` every
  `delay.heartbeat` (30s) and the stale rule is "no heartbeat for 3
  intervals" (was timeout + 1m), so a long run is not reclaimed; a kind
  registered with `Long()` runs in a pool of `delay.long_workers` (default 1)
  goroutines, claimed only up to the pool's room (`kind IN` / `NOT IN` split
  in `RunOnce`), short kinds still run inline in the poller; `Abort(kind,
  key)` flips pending and running rows to `cancelled` with no schema change:
  the local run is cancelled through the `running` map (cause `ErrAborted`),
  a run elsewhere notices when its heartbeat UPDATE `... WHERE status =
  'running'` touches no row; every outcome write carries `WHERE status =
  'running'` so an aborted or reclaimed row is never overwritten; `Stop`
  cancels runs with cause `ErrShutdown` *before* stopping the poller (the
  runs descend from the poller ctx, cancelling it first would give them
  plain `Canceled`), and an interrupted run goes back to pending at once
  without an attempt (before: the outcome write used the cancelled ctx and
  silently failed, leaving the row `running` until stale). Bookkeeping
  writes use `context.WithoutCancel` + 10s. `Running()` is an inflight
  counter incremented at claim, which `testx.RunDue` waits on. Gauges
  `delay_tasks_pending/failed/overdue_seconds`, counter
  `delay_tasks_run_total{kind,result}` (ok, retry, failed, no_handler,
  aborted, requeued). The post-deploy `delay` check uses `Overdue` and
  `FailedCount`. Tests `TestScheduler` and `long_test.go` need
  `MYSQL_TEST_DSN_ROOT` (CI's mysql job runs them).
- `kafkax`: franz-go (Redpanda's recommendation), tracing through
  `kotel` (`kgo.WithHooks`; the produce span's parent is `Record.Context`, the
  consumer side `tracer.WithProcessSpan(r)` extracts the parent from the
  headers, which is what keeps producer and consumer in one trace). One
  producer client, one consumer client per subscribed topic, group = service
  name, `DisableAutoCommit` + `CommitUncommittedOffsets` after each poll's
  records are handled, `BlockRebalanceOnPoll` and therefore `defer
  cl.AllowRebalance()` in the poll loop, or `Close` hangs (found the hard
  way). The envelope is `Event`; a handler error is retried `max_retries`
  times (backoff attempt*200ms) and the record then copied to `<topic>.dlq`
  with `error` / `source-topic` / `consumer` headers; a panic is an error. The
  datasource row for kind kafka: host (comma-separated hosts allowed), port,
  username, password_env; `mysqlx.ResolveKind` now treats an empty
  password_env as "no password" (dev Redpanda has no SASL). Tests run on
  `kfake` (in-process cluster, `SeedTopics`).
- `centrifugox`: Centrifugo's HTTP API (`POST /api/<method>`, `X-API-Key`),
  three methods used (`info` as the Open check, `publish`, `history`),
  errors in the `error` object of the response; `ConnectionToken` is an HS256
  JWT with `sub` = user id (golang-jwt v5). `source platform` reads
  `centrifugo.{api_addr, api_key_env, token_hmac_env}` from infra.yaml
  (`infraDocument` in `kitexx/runtime.go`, shared with the platform
  database). Tests use an httptest fake of the API.
- `Runtime` now: `Config, DB, Redis, Kafka, Centrifugo`, opened in that
  order in `NewRuntime`; `rt.Run(svr)` starts the Kafka consumers after the
  server is up and `Run(svr, cfg)` is the no-consumer form the old template
  used. The kitex-service template calls `rt.Run`.
- `jobx` and `kitexx/jobs.go`: scheduled work, the owner's rule applied
  again (one framework, colleagues write only the function; the schedule is
  code, not infra). `Job{Name, Schedule, Timeout, Description, Run}`;
  `Validate` (DNS-1123 name, unique, five-field cron via robfig/cron's
  parser, has Run) runs at every start (`rt.SetJobs`) and before the list.
  `Execute` makes a root span (`trace.WithNewRoot`: a CronJob has no caller),
  a logger with job/run_id/trace_id, takes the lock `job:<service>:<name>`
  with SETNX (TTL = timeout + 1 min; `Locker` is the two methods of
  `*redis.Client` so tests use miniredis and nil means "no Redis", a warn and
  run), `context.WithTimeout`, recovers a panic, returns the error = exit 1.
  `kitexx.JobFlags` reads `--list-jobs` / `--job=<name>` from os.Args before
  the configuration is loaded, so the CI can list the jobs of a freshly built
  binary with no Nacos; `ListJobs` prints `{"jobs":[...]}` (JSON is YAML, the
  deployment reads it as a values file); `rt.RunJob` runs one and then the
  shutdown hooks and `nacosx.CloseShared`, never `Options`/`Run` (no
  registration, no consumers). The templates' `app/jobs.go` is the once file
  with `Jobs(rt)`, called with an empty Runtime for the list, so it must only
  register, never connect.
- `metricsx`: Prometheus on client_golang, one process registry
  (`metricsx.Registry`, Go + process collectors; never the default
  registry), served by `Serve` on `metrics.addr` (default 9091, `Serve` opens
  the listener so a taken port is its error; `Runtime.serveMetrics` turns
  that into a WARN and goes on). Middlewares: `kitexx.ServerMetrics` /
  `ClientMetrics` (after the tracing middleware in `Options` /
  `ClientOptions`; `resultCode` is ok / biz code / error, never an error
  string, label cardinality; the biz code comes from the RPCInfo through
  `bizCode`, see "A business answer reaches no middleware as an error"; the
  infra alert SportsbookHighErrorRate and the dashboard's error-rate panel
  count `code="error"` over all codes, so business codes are not errors),
  `hertzx.Metrics` (route = `c.FullPath()` or
  `unmatched`). `mysqlx` pool via `collectors.NewDBStatsCollector` in
  `openMySQL` (`metricsx.Register` tolerates a duplicate), `redisx`
  `metricsHook` (go-redis Hook, added in `Open`), `kafkax` `metricsHook`
  (own franz-go hook; kprom was tried and dropped: it registers its vectors
  in `OnNewClient`, so a second client in one process panics with a
  duplicate registration) plus event counters in `Publish` / `handle`.
  Tests use `prometheus/testutil`. The option counts in
  `TestOptionsWithoutRegistry` / `TestClientOptions` include the metrics
  middlewares.
- `httpx`: resty v2 (v3 was still a release candidate on 2026-10-07; the
  owner chose resty over imroc/req: standard transport, larger user base)
  with `otelhttp.NewTransport` for the client span and the traceparent
  (which needs the global propagator, `otelx.Init` installs it; the test
  sets `propagation.TraceContext{}` itself). Retries: our own
  `retryCondition` only (network error / 429 / 5xx, idempotent methods
  only; resty's defaults would retry a POST on a network error). JSON is
  decoded by us, not `SetResult`, because resty only decodes a JSON
  content type and vendors forget it. Log and metrics come from
  `OnAfterResponse` + `OnError` (the final attempt; `Attempt` tells), path
  without query (tokens live there), never headers or bodies.
  `deny_private_hosts` (v0.80.0) is a `net.Dialer.Control` hook
  (`denyPrivateHosts` in guard.go) judging the resolved address: loopback,
  private, CGNAT 100.64/10, link-local, multicast, unspecified → `ErrPrivateHost`
  before anything is sent; when enabled, environment proxies (`Proxy: nil`) are
  disabled so the target host itself is always resolved and checked.
  `max_response_bytes` defaults to 10 MiB (`< 0` unlimited, `ErrResponseTooLarge`),
  client timeouts count toward the circuit breaker while caller `context.Canceled`
  is excluded, redirects are disabled on non-`GET`/`HEAD` and strip auth/static
  headers across hosts or `https->http`, `auth:` signs only the provider's own
  `scheme+host`, cookie jars are off by default, and `Client.Redact(err)` masks
  URLs on raw `R()` errors. `Config.Providers
  map[string]httpx.Provider`, built in `Runtime.openProviders`, which also
  enforces the deployment rule: `POD_NAMESPACE` set and not ending in
  `-provider` with providers configured is a start failure (the chart sets
  POD_NAMESPACE; a laptop has none). `rt.Provider(name)` panics on an unknown
  name: it is called in `app.Setup`, so that is a start failure too. `guard.go` is a RoundTripper between resty and otelhttp (so retries and
  raw R() calls pass through it): a semaphore for `max_concurrent` (waits on
  the request ctx, which resty's timeout bounds) and sony/gobreaker v2
  (consecutive failures, MaxRequests 1 in half-open). A 5xx/429 response is
  made a failure for the breaker by wrapping it in `failedStatus` and
  unwrapped again on the way out, so the caller still sees the status;
  `ErrCircuitOpen` is excluded from retries. `newTransport` sets
  MaxIdleConnsPerHost 100 (Go default 2) and 5s dial/TLS timeouts. `debug`
  is honoured only when `config.IsLocal()`. `auth.go` is another RoundTripper, first in the chain (resty → auth →
  guard → otelhttp → pool) so every attempt is signed afresh: bearer, basic,
  oauth2 (x/oauth2 clientcredentials + ReuseTokenSource; the token endpoint
  uses the pooled transport through `oauth2.HTTPClient` in the ctx),
  hmac-sha256 over a payload template, or custom (`Signer`, set with
  `UseSigner`, stored in an atomic.Pointer; before it is set every call is
  `ErrNoSigner`). `readBody` reads the body for signing and restores Body
  and GetBody so the request can still be sent and retried. Owner's model
  (decided 2026-10-07): one tenant = one complete deployment, so vendor
  credentials are the deployment's environment (Secret `provider-secrets`),
  no per-tenant lookup; `TENANT_CODE` and the "platform" database were kept
  with their comments re-characterised as this deployment's registry.
  `redact.go` (v0.53.1): query parameter values are masked (`key=***`) in
  everything httpx logs or returns — the record's `err`, the resty logger
  bridge, `do`'s wrapped error, `StatusError.Path/Body` — because vendors
  put API keys in the query and net/http quotes the full URL in its errors;
  found on 2026-10-16 when a Juhe key reached the dev logs. The cause stays
  reachable through Unwrap (`redactedError`). v0.54.1: `Client.Secret(values...)`
  registers secrets that live elsewhere in the URL (Telegram's
  `/bot<token>/sendMessage`); they are masked in the same places, and a
  mask/unmask transport pair around otelhttp gives the span (name, `url.full`,
  which also carried the query) a masked URL while the wire gets the real
  one. Found on 2026-10-17 when the dev bot token showed up in ser-vendor's
  `http call` records.
- `webhookx` (inbound callbacks) and `httpx.Callback` (its config under
  the provider): `Handle(rt, h, provider, path, handler, opts...)` registers
  POST and PUT on the Hertz engine; order in `serve` is cidr → size →
  verify → event id → Kafka archive → Redis SETNX → handler, each step a
  distinct `result` label and status. Archive failure and Redis failure are
  500 on purpose (the provider retries; never handle what was not kept),
  duplicate is the route's reply without the handler, handler error deletes
  the SETNX key so the retry runs. hmac verify tolerates a `scheme=` prefix
  on the header and compares case-insensitively in constant time; `{timestamp}`
  in the payload enables the skew window. Panics in Handle (unknown
  provider, no callback entry, custom without WithVerifier) are start-time
  on purpose. `Event.ClientIP` (v0.80.0) is `c.ClientIP()` as `serve` saw
  it, for a custom verifier that judges a whitelist kept as data (the
  sportsbook payment providers, whose callback IPs the finance back office
  edits); `allow_cidrs` stays the configured form. Tests: hertz `ut`, miniredis, kfake (`archive_test.go`). `webhookx.Server(rt)` (server.go) is the listener for a Kitex service:
  one Hertz engine per Runtime (sync.Map keyed by *Runtime), the hertzx
  middlewares, started through `rt.OnStart` (new: `Runtime.starters`, run
  by `rt.Run` before Kafka and the RPC server; `RunStarters` for tests) and
  stopped by an OnShutdown hook; the port is probed first because Hertz
  panics on a taken port. `callbacks.enabled` false makes `Server` panic on
  purpose. The owner's decision (2026-10-07): one vendor-integration
  service, `ser-vendor`, Kitex for internal RPC plus this listener for
  callbacks, in the provider namespace; no separate proxy service (the
  namespace policy is the egress, the Ingress is the entry). The ingress of
  that service must not carry the office-only middleware.
  v0.82.0: `callbacks.max_body_bytes` / `callbacks.read_timeout`
  (`kitexx.CallbacksConfig`) become `WithMaxRequestBodySize` (+
  `WithMaxKeepBodySize(min(n, 64 KiB))`) / `WithReadTimeout` in `Server`.
  Hertz (v0.10.6) allocates the body by Content-Length and reads it before
  routing, so the route's `max_body` check comes after the memory is taken;
  the listener had no limit of its own (Hertz's 4 MiB), unlike `hertzx.New`.
  The default is deliberately *not* tightened (unset = 4 MiB + a WARN at
  start): the same engine carries routes services mount directly
  (`cb.POST(...)`), with no size check of their own and bodies whose largest
  legitimate size the framework cannot know; a 413 there would stall a
  vendor's settlement. `Handle` panics when a provider's `max_body` exceeds
  the listener's limit. A body over the limit is refused by Hertz at the
  protocol layer: no middleware, no request log, no metric. `Handle` also
  presets every `result` series of `callbacks_received_total` at 0
  (`results`): `increase()` needs a sample before the first increment, or an
  alert never sees the first refused callback after a restart.
  `ErrUnavailable` (v0.82.0): every error of a custom verifier used to be a
  401 counted as `bad_signature`, also when the verifier could not read its
  own data (a database blip), so a provider got "not you" for our outage and
  the metric could not be alerted on. A verifier that returns it (`errors.Is`,
  so wrapped is fine; `route.verify` passes it through instead of wrapping it
  in `ErrNotFromProvider` with `%v`, which would lose the chain) gets 503 +
  `verify_unavailable`, before the archive and the SETNX: an unverified
  request is neither kept nor remembered, and the provider's retry runs.
  `UseClientRule(h, cfg.Client)` (v0.82.0) is the lines of `Server` that
  install the source rule, exported, and `Server` calls it (after its
  `h.Use(Tracing, Metrics, RequestLog, Recovery)`, so a request the edges
  refuse is still a log record): the engine's ClientIP function, a
  middleware that sets the same function on each request, and `hertzx.Edge`
  when edges are configured. The per-request middleware is what a test needs:
  `engine.ServeHTTP` (ut.PerformRequest) never installs the engine's
  function, and without edges nothing else did, so a service's callback
  tests on a bare `server.New()` judged a source whitelist by Hertz's rule
  (leftmost X-Forwarded-For) while production used ours (rightmost
  untrusted, or the edge's header), and passed requests production refuses.
  Exported so that such a test runs the production rule, with the `client:`
  section of each of the service's conf files.
- `s3x`: aws-sdk-go-v2 s3 with direct OTel client spans (`s3.<op>`, `otelaws`
  removed), BaseEndpoint + UsePathStyle (SeaweedFS), static credentials. `Get`
  bounds both response headers and per-read body idle time by `s3.timeout` and
  `ctx`, `GetBytes` bounds the whole download, and `List` handles the root `""`
  prefix and paginates up to `limit` (default 1000). `Open` does HeadBucket (the
  bucket must exist; the chart's createBuckets makes them). Since v0.52.0 a
  second, public bucket (`public_bucket`, anonymous-read in the deployment)
  is a second `Client` on the same api/prefix with `baseURL` set (`URL(key)`
  builds `<public_url | public_endpoint/bucket>/<prefix>/<key>`, path
  segments escaped); presigning uses a second SDK client on
  `public_endpoint` when it differs from the in-cluster endpoint, because a
  SigV4 URL is bound to the host it was signed for. The public bucket must
  differ from the private one (refused at Open). The datasource row carries
  all three as params (`public_bucket`, `public_endpoint`, `public_url`).
  The rule the owner set on 2026-10-15: the database stores keys, responses
  carry URLs built at write time, clients never concatenate. `Client.full`
  prefixes every key with the service's prefix (default service name); all
  methods go through `do` (timeout, metric `s3_requests_total{op,status}`
  with status ok / not_found / error, debug or error record). `Get` uses
  `context.WithoutCancel` for the body because the caller reads it after
  `do` returns. `mapErr` turns NotFound / NoSuchKey / HTTP 404 into
  `ErrNotFound`. `source platform` reuses `mysqlx.ResolveKind` with kind
  "s3": the row's password_env holds the ACCESS KEY's variable (so
  `row.Password` is the access key) and params carry
  `secret_env=...&path_style=...&insecure=...&region=...` (`TargetFromRow`);
  the seed row of dev is shaped that way. Tests use gofakes3 (in-memory
  S3, including presigned URLs). `multipart.go`: optional `PutOption`s on
  Put / PutBytes / PresignPut and InitMultipart; multipart parts are uploaded
  directly by the client through PresignUploadPart, and ListParts resumes.
  `run` refuses `.` and `..` key segments for every operation. `sign.go` and
  `cdn.go`: `s3.cdn.lines` issues path-prefix HMAC URLs (HLS children inherit
  the token) or query URLs; the CDN edge or origin must verify them and strip
  the path token before fetching from S3. The default mode is query; a
  path line needs `WithDirectory`. `CDN.SignAll` skips a line that cannot sign
  the object (a path line and an object at the root of the service) and
  returns `ErrDirectoryRequired` for a path line that only lacks the
  directory: skipping it sent every request of a caller that forgot the
  option to the backup line, silently. `TestSeaweedFS` runs when
  `S3X_TEST_ENDPOINT` is set.
- `kitexx/rpcclient.go`: the protections of `ClientOptions` (owner asked
  2026-10-07 why third-party calls had them and internal calls did not):
  `WithRPCTimeout` 3s, `WithConnectTimeout` 1s, `WithFailureRetry` with
  `retryOnlyUnsent` (ErrGetConnection / ErrNoConnection / ErrNoDestAddress /
  ErrNoDestService only: never a timeout or a handler error, the call may
  have run), and a `circuitbreak.CBSuite` per *client* keyed by
  `RPCInfo2Key` (caller + service + method): `breakerPerClient` is an option
  whose F makes the suite when it is applied, because one ClientOptions
  slice serves several clients (a gateway's deps). Kitex closes a client's
  suite in `Close` and in the finalizer of a collected client (kitex v0.16.3
  client/client.go) and points it at the client's event queue, and kitex's
  `NewCBSuite` asks for one per client; the process-wide suite of up to the
  v0.74.0 (closed by an OnShutdown hook) was closed by any client's
  finalizer under the clients still using it, a data race with the next
  client's `initServiceCB` that `go test -race` found in ser-bet's handler
  tests (`TestClientsComeAndGoWithoutARace`, `TestEveryClientHasItsOwnBreaker`).
  Section `rpc_client:` (`RPCClientConfig`) changes them. `TestClientOptions`
  counts these options.
- `cmd/apidoc` + `hertzx/docs.go`: OpenAPI from the IDL. The CloudWeGo plugin
  `thrift-gen-http-swagger` documents only annotated fields and emits
  `responses: {}` for a response struct without `api.body` on its fields, so
  `Annotate` adds `api.body="<name>"` to every bare field of a temp copy
  (`fieldLine` regex: "N: [optional|required] type name" with no "(" on the
  line) before running thriftgo; `Patch` edits info via yaml.Node to keep
  key order, then `Localize` (docs.go): tag = second path segment mapped
  through `// @docs tag <key>: <名>` directives (else the key; /ping → 系统),
  summary = first sentence of the plugin's description (`splitSummary` on
  newline / 。 / ". " / ：), "Successful response" → Chinese, top-level
  `tags` list in directive order. `// @docs group: <名>` in a method's comment
  (v0.81.0; `Directives.Groups` / `GroupOrder`, per file: runDir hands each
  file its own) makes the operation's tag the child `<domain>/<名>` and adds
  `{name, x-displayName, parent}` after the domain in `tags`: Scalar (1.73.0
  verified) nests on the OpenAPI 3.2 `parent` field even in a 3.0.3 document,
  openapi-typescript ignores it; x-tagGroups was not used because Scalar then
  drops every tag outside a group. `hertzx.PermissionPoints` maps a child tag
  back to its parent. v0.81.1: Scalar (1.73.0 and 1.78.0 alike) marks a tag
  whose children are all tags `isGroup` = a fixed sidebar heading, the groups
  level with the other domains; the owner wants the domain to open and close
  with the groups inside. `hertzx/docs.go` cuts that one statement
  (`scalarGroupHeading`) from the served copy (`patchScalar`; the embedded
  file stays upstream's) and the page loads `/docs/scalar.js?v=<hash>`
  (the route is cacheable for a day, dev sits behind Cloudflare).
  `TestScalarNestedTags` guards the cut across Scalar upgrades. Cutting the
  statement without leaving `0;` breaks the enclosing `for`. v0.81.2 (owner's
  request): the sidebar starts closed, `defaultOpenAllTags:false` +
  `defaultOpenFirstTag:false` (without the second Scalar opens the first
  tag); `customCss` hides `nav.context-bar`, Scalar's breadcrumb that shows
  up once any tag is nested and falls back to the document's FIRST nested
  pair wherever the chain is shorter than two ("会员 › 个人资料" while reading
  登录); needs `!important`, the bar carries the `flex` utility class. v0.81.3: the plugin drops the comment of a struct-typed field (bare `$ref`: Money, PageInfo, list<Item>), so
  `Describe` (required.go) fills every property without a description from the Thrift field comment
  (`field.doc`: trailing `//` outside quotes, else the `//` lines just above), wrapping a bare `$ref` in
  `allOf`; `gatewayStructs` (dir.go) lets the gateway's own directory win over the rest of the IDL repo:
  ser-finance-admin-api also has `namespace deposit` + `struct Method`/`OrderList`, and the walk reached it
  after ser-api, so ser-api's deposit.Method got the finance struct's `required`. The owner wants the docs in Chinese like
  the Casual Casino page; the UI (Scalar) itself stays English. `ServeDocs(h, cfg, spec)`: /openapi.yaml, /docs → redirect,
  /docs is a page loading the embedded Scalar bundle (`hertzx/docs/scalar.js`,
  4.4 MB, version in docs/README.md; the owner wanted the same look as the
  Casual Casino docs, which use Scalar), /openapi.json is the yaml converted;
  only with `docs.enabled` (`kitexx.Config.Docs`). hertz-contrib/swagger
  was used first and dropped. The hertz-service template
  (0.15.0) installs the plugin in `make tools`, runs apidoc in `make gen`
  into cmd/<svc>/openapi.yaml (gitignored, embedded with go:embed by
  main.go) and calls ServeDocs after hertzx.New.
- `kitexx/client.go` + `hertzx/client.go` (v0.56.0, owner's decision 2026-10-19 for
  sportsbook): the caller's device type, device id and IP are properties of the client,
  not of an operation, so they are request headers (`X-Device-Type`, `X-Device-Id`) and
  `c.ClientIP()`, carried as persistent metainfo (`DEVICE`, `DEVICE_ID`, `CLIENT_IP`)
  exactly like UID / DEV_TAG, read with `kitexx.Device/DeviceID/ClientIP(ctx)`; request
  bodies must not carry them. The allowed types are configuration (`client.device.types`,
  a project fact), the mechanism is here. `hertzx.Client` sits after `Guard` (a client
  without the header is still rate limited) and refuses with the 1001 envelope like
  `Bind`; framework paths are exempt. The request log learns the device through
  `c.Set(deviceCtxKey)` because `RequestLog` runs before and logs after. `ServeDocs`
  patches the served OpenAPI (yaml.Node, order kept) with the header parameters, since
  apidoc does not see the configuration; the docs page sends the first type by default.
- `client.edges` (v0.77.0, sportsbook TY-282, 2026-10-31): the client IP behind CDNs. The
  owner's requirement is that the origin never judges trust by the source address (CDN
  ranges go stale, several CDNs and many domains are coming): each CDN *sets* a key header
  and a client-IP header on the way to the origin, `kitexx.EdgeSet` (compiled from
  `ClientConfig.Edges`, errors at start: short / shared / missing key, bad names) matches
  the key in constant time, and `hertzx.ClientIP(trusted, edges)` takes the IP from that
  edge's header, falling back to the X-Forwarded-For rule. `edgeOf` memoises the outcome in
  the RequestContext (`edgeCtxKey`) because several middlewares ask `c.ClientIP()`.
  `hertzx.Edge(trusted, edges)` (after RequestLog, before Guard) counts
  `http_edge_requests_total{edge,result}`, warns, deletes the key header, refuses with
  403 / 1011 under `required` (framework paths exempt) and sets the ClientIP function on
  the request itself, because `engine.ServeHTTP` (ut.PerformRequest, testx) never installs
  the engine's function, only `Serve` does: without that line the middleware would see
  Hertz's default (leftmost X-Forwarded-For) in every in-process test. A valid key with a
  bad IP header is refused too (fail closed). `peer_cidrs` only count and warn
  (`peer_outside`), never refuse. The webhookx listener installs the same pair so a key
  never reaches the callback archive. Tests: `hertzx/edge_test.go`, `kitexx/client_test.go`.
  v0.77.1 (2026-11-02): the default header names became `X-CDN-Key` / `X-CDN-Client-IP`, because
  CloudFront refuses custom origin headers named `X-Edge-*`, `X-Amz-*` or `X-Real-Ip` ("HeaderName :
  X-Edge-Key is not allowed" at CreateDistribution); `edgeHeaderUnsettable` makes `EdgeSet` refuse
  those names, and names a CDN writes itself (`CF-*`, `CloudFront-*`, `X-Forwarded-*`), for the key
  header and the shared IP header. An edge's own `ip_header` is not checked.
  v0.77.2 (same day): the verify Job's checks call the gateway through the Service, with no
  CDN in front, so under `required` every business path answered 403 / 1011 and the ArgoCD
  PostSync hook never passed (seen on ser-api's `version` check). `NewRuntime` now calls
  `verifyx.SetDefaultHeaders(edges.SelfHeaders())` (the first edge's key, loopback in its IP
  header) and `Gateway.setHeaders` writes those defaults underneath `Headers` on every request
  (v0.77.3; v0.77.2 copied them into `Headers`, which every gateway's app/verify.go then
  replaced wholesale with `gw.Headers = map[string]string{X-Device-Type: ...}`, so the fix never
  reached the wire). app/verify.go changes nothing.
- `authx` (v0.25.0; owner's design decisions 2026-10-08: a dedicated
  ser-auth, authentication for every realm, authorization elsewhere; members
  single-session, no guest login; access 15m, refresh 30d): Ed25519 (EdDSA,
  `kid` header) JWTs by default (with optional legacy HS256 `secret` during
  migration) carrying claims sub/typ(realm)/sid/jti; `Login` replaces single
  sessions atomically via Lua, `Refresh`/`RevokeAll`/`Logout` propagate Redis
  errors without corrupting session sets, `Refresh` extends `auth:sid:<sid>`,
  `HashPasswordContext`/`VerifyPasswordHashContext` bound waiters
  (`ErrPasswordBusy`), and `DummyHash` is precomputed so `init` runs no argon2;
  `hertzx.RequireLogin` answers 503/5001 when Redis fails so temporary outages
  never log users out; Redis keys `auth:sess:<realm>:<uid>` (current
  sid), `auth:sessions:<realm>:<uid>` (set), `auth:sid:<sid>` (alive marker,
  what Verify and Refresh check), `auth:rt:<sha256(token)>` (refresh record),
  `auth:rtused:<hash>` (retired, for replay detection), `auth:bl:<jti>`
  (logout before expiry). Issuer (ser-auth) and Verifier (gateways) share
  the package; nobody else touches the keys. `kitexx/identity.go` carries
  UID/REALM/SID as persistent metainfo (like TRACE_ID); `UID(ctx)` is how
  handlers get the member, `MustUID` panics to catch a wrongly @public
  endpoint. `hertzx.RequireLogin` reads the embedded OpenAPI: apidoc's
  `Secure` gives every operation `security: [{bearerAuth: []}]` except the
  methods whose comment has `// @public` (`security: []`), so the IDL is the
  single source of what is public; the docs page gets a bearer scheme and a
  script that remembers `data.access_token` from responses and attaches it.
- `hertzx/audit.go` `Redact` and `hertzx/bind.go` (v0.82.0, two ways one
  malformed request put a secret into the audit log). (1) `Redact` fell back
  to `parseForm` when the JSON did not parse, and `parseForm` only asked for
  a "=" and valid UTF-8: `url.ParseQuery` cuts at the first "=", the JSON
  before it became a *key*, and `redactValue` redacts values by key name,
  never keys. Now a body starting with `{` `[` `"` is no form, and neither
  is one with a key outside `formKey`; such a body keeps only its size. Not
  decided by Content-Type on purpose: `curl -d '{...}'` without `-H` says
  form-urlencoded. (2) sonic's errors end with an excerpt of the body around
  the position (`reason\n\n\t<~60 bytes of body>\n\t...^`), quoted with %q
  for a syntax error and inside "Mismatch type T with value  %q" for a wrong
  type, so *valid* JSON with one field of the wrong type echoed the
  neighbouring field's value in the 1001 `msg`, which the audit entry keeps
  in `Response` and `Msg` (a msg is not redacted). `bindReason` cuts at the
  first line break, real or the two characters `\n`, strips the quotes and
  caps at 120 bytes. `TestBindErrorDoesNotEchoBody` runs the real decoder
  through `Bind` + `Audit`, so a sonic upgrade that changes the format shows.
- `tenantx` and `tenant.mode` (2026-12-29, not released yet): the owner decided to support shared
  compute, several tenants served by one set of processes. Until then the model was one tenant,
  one complete deployment (2026-10-07, under `httpx` above); that stays the default
  (`tenant.mode: deployment`) and nothing changes for it: no key, no token, no table. The proposal
  that started it asked for four forms at once; what was built is the first, logical isolation
  (tenants share the database, the service's queries carry a tenant column). A database per tenant
  chosen per request is a different runtime (`rt.DB` is one handle opened at start, and the
  migrations, the outbox relay, the delayed tasks, the read replica are built on it) and is not
  started. Rules that are easy to undo by accident:
  - *Two questions, two functions.* `tenantx.ID(ctx)` is the tenant the request names, "" in a
    deployment that is one tenant's: everything that must not change there (the framework's Redis
    keys, the token's claim) asks it. `kitexx.TenantID(ctx)` falls back to `TENANT_CODE`, for what
    means the same in both modes (a log field, a limit's dimension). Keying by the fallback would
    rename every session key of every existing deployment at the upgrade.
  - *Mode deployment drops a tenant it is handed.* `TenantCheck` serves a call that names this
    deployment's tenant, refuses another's, and removes the name from the context, so that no key
    here is by tenant for some requests only.
  - *The tenant is a claim, like the login.* For a call with a user's token `identity:` compares
    the token's `tid` with it (`tenant_mismatch`); for a call without one it is as trustworthy as
    the calling service. A start in mode request without `identity.mode: enforce` warns.
  - *Fail closed at every entry*: HTTP (no resolver: no start; no tenant: 400 / 1001), RPC
    (1001), event (dead letter), delayed task (fails), `Publish` / `PublishTx` / `Schedule` / a
    report query without a tenant in the context (an error). Nothing is done "for nobody".
  - *Keys named after a principal carry the tenant*: authx `auth:sess` / `auth:sessions`
    (`t:<tenant>:<realm>:<uid>`), the permission cache, the idempotency key. The last one was not
    in the proposal's list of gaps; neither were `hertzx.Guard` (per IP, left shared) or the keys
    a service names itself (`redisx.Cache`, `WithLock`, `StatBuffer`, `SlidingLimiter`), which stay
    the service's to qualify.
  - *`delayx.Cancel` / `Abort` are by tenant*: they name tasks by kind and key, and two tenants
    number their orders independently.
  - *The tenant columns are optional*: `outbox.tenant_id` and `delayed_task.tenant_id` are
    omitted from the INSERT in mode deployment, so tables from before them need no change;
    `EnsureFrameworkTables` asks for them only in mode request.
  - Not built, on purpose: any resolver (host, header, path are the project's), any topology
    (platform tenant, cross-tenant administration), SQL rewriting, and a machine check that a
    service's queries name the tenant, which is devkit lint's to do before a project relies on
    this.
- `etcdx` was removed in v0.20.0: nothing in the stack runs etcd.

- `kitexx.VersionEnv` (`APP_VERSION`, v0.24.0): `Bootstrap` fills `cfg.Log.Version`
  from it when the configuration leaves it empty; the chart sets it to the
  image tag. Found by the acceptance-test agent on 2026-10-07: the VCS
  revision in CI builds came out `-dirty`.

## Versioning rules

- Tags are plain semver (`v0.1.0`). Once a tag is pushed, proxy.golang.org
  caches that version forever: never move or re-push a tag, publish the next
  version instead. `v0.1.0` is already cached.
- A release is made with `scripts/tag.sh vX.Y.Z` (`-m "<message>"` for an annotated tag, as the
  recent releases have; `--dry-run` to see what it would push), never with `git tag` and
  `git push` by hand. Push the commit to a branch first: CI runs on every branch, the script
  waits for it and only on a green run pushes main and the tag, in one atomic push. It refuses a
  version that is not newer than every release, a working tree with changes, a HEAD that does
  not contain origin/main, and a commit whose CI is red or never ran. That used to be a rule
  somebody had to remember: of the fourteen releases from v0.74.0 to v0.79.0 (2026-10-27 to
  11-06), nine sit on a commit with a failed job (`mysql` in eight, with a test known to be
  flaky; `test` in two), and a red job hides the next real failure. The script was tested
  against a scratch origin and a fake `gh`.
- While on 0.x, a breaking change bumps the minor version.
- Both service templates pin `CommonVersion` (and `KitexVersion` / `HertzVersion`). After a
  release here, raise them, and the literals in the `post_update` hooks, in
  `../devkit-registry/components/kitex-service/component.json` and
  `.../hertz-service/component.json`, and publish new versions of both templates; otherwise new
  services keep getting the old library.
- The Kitex version in `go.mod` and the template's `KitexVersion` (which also
  selects the `kitex` code generator version) must match.

## Gotchas

- `go mod tidy` needs `google.golang.org/genproto` at a recent version;
  nacos-sdk-go pulls an old monolithic genproto that collides with the split
  modules ("ambiguous import"). If that error comes back after a dependency
  bump, `go get google.golang.org/genproto@latest` fixes it.
- Docs come in pairs: `README.md` and `README.zh-CN.md`, same structure.
- Known vulnerabilities: `go run golang.org/x/vuln/cmd/govulncheck@latest ./...`
  (CI job `vuln`, on the newest Go patch). A finding in a dependency is fixed
  here with `go get <module>@<fixed version> && go mod tidy`; a finding in the
  standard library is the Go patch version of the machine, not this module.
  v0.83.1 (2026-12-18) raised x/net, brotli, klauspost/compress, pgx and ch-go
  for that reason, after a project found them on its own services.
