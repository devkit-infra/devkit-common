package kitexx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/mysqlx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// MigrationExecutorEnv overrides the executor recorded in the migration audit table.
const MigrationExecutorEnv = "MIGRATION_EXECUTOR"

type migrationCommand struct {
	active bool
	dir    string
	opts   mysqlx.MigrationOptions
}

func parseMigrationArgs(args []string) (migrationCommand, error) {
	var c migrationCommand
	var firstErr error
	fail := func(format string, a ...any) {
		if firstErr == nil {
			firstErr = fmt.Errorf("kitexx: "+format, a...)
		}
	}
	seen := map[string]bool{}
	conflict := ""
	for i := 0; i < len(args); i++ {
		a := args[i]
		name, value, hasValue := strings.Cut(a, "=")
		switch name {
		case "--migrate", "--migrate-dir", "--migrate-baseline", "--migrate-resolve", "--migrate-lock-timeout":
		default:
			if strings.HasPrefix(name, "--migrate") {
				c.active = true
				fail("unknown migration flag %s", name)
			}
			if a == "--verify" || a == "--list-jobs" || a == "--dlq" || strings.HasPrefix(a, "--job=") {
				conflict = a
			}
			continue
		}
		c.active = true
		if seen[name] {
			fail("%s is given more than once", name)
		}
		seen[name] = true
		if name == "--migrate" {
			if hasValue {
				fail("--migrate takes no value")
			}
			continue
		}
		if !hasValue {
			if i+1 < len(args) && !strings.HasPrefix(args[i+1], "--") {
				i++
				value = args[i]
			}
		}
		if strings.TrimSpace(value) == "" {
			fail("%s needs a value", name)
			continue
		}
		switch name {
		case "--migrate-dir":
			c.dir = value
		case "--migrate-baseline":
			v, err := mysqlx.ParseMigrationVersion(value)
			if err != nil {
				fail("--migrate-baseline: %v", err)
				continue
			}
			c.opts.Baseline = &v
		case "--migrate-resolve":
			ver, action, ok := strings.Cut(value, ":")
			v, err := mysqlx.ParseMigrationVersion(ver)
			if !ok || err != nil || v == 0 || (action != string(mysqlx.ResolveApplied) && action != string(mysqlx.ResolveRetry)) {
				fail("--migrate-resolve=%s: use <version>:applied or <version>:retry", value)
				continue
			}
			c.opts.ResolveVersion = v
			c.opts.Resolve = mysqlx.MigrationResolution(action)
		case "--migrate-lock-timeout":
			d, err := time.ParseDuration(value)
			if err != nil || d <= 0 {
				fail("--migrate-lock-timeout=%s: use a positive duration such as 60s", value)
				continue
			}
			c.opts.LockTimeout = d
		}
	}
	if !c.active {
		return c, nil
	}
	commands := 0
	for _, n := range []string{"--migrate", "--migrate-baseline", "--migrate-resolve"} {
		if seen[n] {
			commands++
		}
	}
	if commands != 1 {
		fail("use exactly one of --migrate, --migrate-baseline=<version> and --migrate-resolve=<version>:applied|retry")
	}
	if conflict != "" {
		fail("migration flags cannot be combined with %s", conflict)
	}
	return c, firstErr
}

// MigrateFlag reports whether the process was started with a migration
// command. main calls RunMigrate before NewRuntime and exits; invalid
// migration flags also return true, so that RunMigrate reports them instead
// of starting the service.
func MigrateFlag() bool {
	c, _ := parseMigrationArgs(os.Args[1:])
	return c.active
}

func defaultMigrationDir() string {
	if info, err := os.Stat("migrations"); err == nil && info.IsDir() {
		return "migrations"
	}
	if exe, err := os.Executable(); err == nil {
		if real, err := filepath.EvalSymlinks(exe); err == nil {
			exe = real
		}
		base := filepath.Dir(exe)
		for _, d := range []string{filepath.Join(base, "migrations"), filepath.Join(base, "..", "migrations")} {
			if info, err := os.Stat(d); err == nil && info.IsDir() {
				return filepath.Clean(d)
			}
		}
	}
	return "migrations"
}

// RunMigrate runs the migration command of the process and returns its exit
// code. It opens only the service's MySQL database (and, for mysql.source
// platform or service, Nacos and the platform database to find it): no
// Runtime, no Redis, no Kafka, no registration and no app.Setup.
func RunMigrate(cfg Config) int {
	defer zlog.Sync()
	c, err := parseMigrationArgs(os.Args[1:])
	if err == nil {
		ctx, stop := SignalContext(context.Background())
		defer stop()
		err = runMigration(ctx, cfg, c)
	}
	if err != nil {
		zlog.Error("migrate", zlog.Err(errors.New(mysqlx.MaskValues(err.Error()))))
		return 1
	}
	return 0
}

func runMigration(ctx context.Context, cfg Config, c migrationCommand) error {
	if takeover() != nil {
		return errors.New("kitexx: migrations are refused in takeover mode") // [takeover]
	}
	if !cfg.MySQL.Enabled {
		return errors.New("kitexx: migrations need mysql.enabled: true")
	}
	if cfg.Service.Name == "" {
		return errors.New("kitexx: migrations need service.name: the history of a database is kept per service")
	}
	if err := cfg.MySQL.Validate(); err != nil {
		return err
	}
	dir := c.dir
	if dir == "" {
		dir = defaultMigrationDir()
	}
	// A missing or malformed directory fails before any connection is opened.
	if _, err := mysqlx.LoadMigrations(dir); err != nil {
		return err
	}
	if cfg.Log.Service == "" {
		cfg.Log.Service = cfg.Service.Name
	}
	if cfg.Log.Env == "" {
		cfg.Log.Env = config.Env()
	}
	zlog.Init(cfg.Log)

	if cfg.MySQL.SourceName() != mysqlx.SourceStatic {
		defer nacosCloseShared()
	}
	resolveCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	res, err := resolveMySQLTarget(resolveCtx, cfg, true)
	cancel()
	if res.rule == mysqlRuleFallback {
		return fmt.Errorf("kitexx: migration refused: mysql.source service is missing %s; configure the service's own database, or explicitly set mysql.source: platform to migrate the shared tenant database", res.reason)
	}
	if err != nil {
		return err
	}
	opts := c.opts
	// The history is the service's own: services that share the tenant
	// database (mysql.source platform) each migrate their own tables.
	opts.Service = cfg.Service.Name
	opts.Dir = dir
	opts.Executor = strings.TrimSpace(os.Getenv(MigrationExecutorEnv))
	if res.rule == mysqlRuleService {
		opts.VerifyAccount = true
	}
	opts.OnApplied = func(a mysqlx.AppliedMigration) {
		zlog.Info("migration applied", zlog.Int("migration_version", a.Version), zlog.Str("file", a.File),
			zlog.Str("checksum", a.Checksum), zlog.Dur("took", a.Duration))
	}
	zlog.Info("migrate starting", zlog.Str("db", res.target.DB), zlog.Str("history_of", opts.Service),
		zlog.Str("source", cfg.MySQL.SourceName()), zlog.Str("dir", dir))
	out, err := mysqlx.Migrate(ctx, res.target, opts)
	if err != nil {
		return err
	}
	zlog.Info("migrate finished", zlog.Str("db", res.target.DB), zlog.Int("migration_version", out.Version), zlog.Int("applied", len(out.Applied)))
	return nil
}
