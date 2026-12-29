package kitexx

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/devkit-infra/devkit-common/kafkax"
	"github.com/devkit-infra/devkit-common/nacosx"
	"github.com/devkit-infra/devkit-common/verifyx"
	"github.com/devkit-infra/devkit-common/zlog"
)

// VerifyFlag reports whether the process was started with --verify: run
// the post-deploy checks (app/verify.go plus the framework's own) and
// exit; no server, no registration. The deployment runs it as a PostSync
// Job after every release; `make verify` runs it on a developer's machine.
func VerifyFlag() bool {
	for _, a := range os.Args[1:] {
		if a == "--verify" {
			return true
		}
	}
	return false
}

// RunVerify runs the framework's checks and the service's (app.Checks) and
// returns the exit code: 0 when every check passed, 1 otherwise. The
// shutdown hooks run afterwards.
//
// Framework checks, each only when the configuration enables the thing:
// mysql (ping, and the migrations table is not dirty), redis (ping), kafka
// (connected at start-up; the outbox has no row older than two minutes
// still unsent), nacos (at least one instance of this service is
// registered, i.e. the release is serving), gateway (VERIFY_BASE_URL/ping
// answers 200).
func (rt *Runtime) RunVerify(checks []verifyx.Check) int {
	defer zlog.Sync()
	all := append(rt.frameworkChecks(), checks...)
	zlog.Info("verify starting", zlog.Str("service", rt.Config.Service.Name), zlog.Int("checks", int64(len(all))))
	ctx, stop := SignalContext(context.Background())
	defer stop()
	// A failing check is retried for two minutes: the Job starts the moment
	// the rollout is healthy and the world can be a few seconds behind.
	err := verifyx.Run(ctx, all, verifyx.Options{Timeout: 30 * time.Second, RetryFor: 2 * time.Minute, RetryEvery: 10 * time.Second})
	RunShutdownHooks()
	nacosCloseShared()
	if err != nil {
		zlog.Error("verify", zlog.Err(err))
		return 1
	}
	return 0
}

func (rt *Runtime) frameworkChecks() []verifyx.Check {
	cfg := rt.Config
	var out []verifyx.Check
	if rt.DB != nil {
		out = append(out, verifyx.Check{Name: "mysql", Description: "the database answers and the migrations are clean", Run: func(ctx context.Context) error {
			sqlDB, err := rt.DB.DB()
			if err != nil {
				return err
			}
			if err := sqlDB.PingContext(ctx); err != nil {
				return err
			}
			// source service: the connection must be on the service's own database with its own account
			switch rt.mysql.rule {
			case mysqlRuleService:
				var db, user string
				if err := rt.DB.WithContext(ctx).Raw("SELECT DATABASE(), CURRENT_USER()").Row().Scan(&db, &user); err != nil {
					return err
				}
				if db != rt.mysql.target.DB || !strings.HasPrefix(user, rt.mysql.target.User+"@") {
					return fmt.Errorf("connected to database %q as %s, want the service's own %q as %s", db, user, rt.mysql.target.DB, rt.mysql.target.User)
				}
			case mysqlRuleFallback:
				zlog.Warn("verify mysql: the service still runs on the shared tenant database (mysql.source service, inputs missing)", zlog.Str("missing", rt.mysql.reason))
			}
			return migrationsClean(ctx, rt.DB, cfg.Service.Name)
		}})
	}
	if rt.Redis != nil {
		out = append(out, verifyx.Check{Name: "redis", Description: "redis answers", Run: func(ctx context.Context) error {
			return rt.Redis.Ping(ctx).Err()
		}})
	}
	if rt.Kafka != nil && rt.DB != nil && cfg.Kafka.Outbox.EnabledOrDefault() {
		out = append(out, verifyx.Check{Name: "outbox", Description: "no event older than two minutes is still unpublished", Run: func(ctx context.Context) error {
			var n int64
			err := rt.DB.WithContext(ctx).Model(&kafkax.OutboxRow{}).Where("service = ? AND sent_at IS NULL AND created_at < ?", rt.Config.Service.Name, time.Now().Add(-2*time.Minute)).Count(&n).Error
			if err != nil {
				return nil // no outbox table: the service does not use it
			}
			if n > 0 {
				return fmt.Errorf("%d events older than two minutes are still unpublished", n)
			}
			return nil
		}})
	}
	// --verify runs before app.Setup, so handlers are not registered here;
	// a service without the delayed_task table is one that does not use it.
	if rt.Delay != nil {
		out = append(out, verifyx.Check{Name: "delay", Description: "no delayed task is more than two minutes overdue or failed for good", Run: func(ctx context.Context) error {
			late, err := rt.Delay.Overdue(ctx)
			if err != nil {
				return nil // no delayed_task table: the service does not use it
			}
			if late > 2*time.Minute {
				return fmt.Errorf("the oldest due task has waited %s", late.Round(time.Second))
			}
			n, err := rt.Delay.FailedCount(ctx)
			if err != nil {
				return err
			}
			if n > 0 {
				return fmt.Errorf("%d delayed tasks failed for good (status failed): fix and reschedule", n)
			}
			return nil
		}})
	}
	if d := idlDeps; !cfg.RegistryDisabled && !d.Empty() && len(d.Deps) > 0 {
		out = append(out, verifyx.Check{Name: "idl-deps", Description: "every RPC service this release calls is registered at an IDL generation at least as new as the clients it was built with (idl.deps)", Run: func(ctx context.Context) error {
			cli, err := nacosx.Shared(cfg.Nacos)
			if err != nil {
				return err
			}
			unmet, warnings := d.unmet(cli.Lookup)
			if len(warnings) > 0 {
				zlog.Ctx(ctx).Warn("idl-deps: not judged", zlog.Any("instances", warnings))
			}
			if len(unmet) > 0 {
				return errors.New(strings.Join(unmet, "; "))
			}
			return nil
		}})
	}
	if !cfg.RegistryDisabled && cfg.Nacos.Registers() {
		out = append(out, verifyx.Check{Name: "nacos", Description: "this release is registered and serving", Run: func(ctx context.Context) error {
			cli, err := nacosx.Shared(cfg.Nacos)
			if err != nil {
				return err
			}
			deadline := time.Now().Add(20 * time.Second)
			for {
				list, err := cli.Instances(cfg.Service.Name)
				if err == nil && len(list) > 0 {
					zlog.Ctx(ctx).Info("instances", zlog.Int("count", int64(len(list))))
					return nil
				}
				if time.Now().After(deadline) {
					if err != nil {
						return err
					}
					return errors.New("no healthy instance registered in Nacos")
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-time.After(2 * time.Second):
				}
			}
		}})
	}
	if base := os.Getenv(verifyx.BaseURLEnv); base != "" {
		out = append(out, verifyx.Check{Name: "gateway-ping", Description: base + "/ping answers", Run: func(ctx context.Context) error {
			// The hook starts the moment the rollout is healthy; the Service's
			// endpoints may switch to the new pods a few seconds later.
			gw := verifyx.NewGateway("")
			var err error
			for attempt := 0; attempt < 15; attempt++ {
				if _, err = gw.Get(ctx, "/ping"); err == nil {
					return nil
				}
				select {
				case <-ctx.Done():
					return err
				case <-time.After(2 * time.Second):
				}
			}
			return err
		}})
	}
	return out
}

// GatewayURL is the gateway's own URL for app/verify.go: VERIFY_BASE_URL
// when the deployment set it, else the configured listen port on
// localhost (a developer's machine).
func (rt *Runtime) GatewayURL() string {
	if base := os.Getenv(verifyx.BaseURLEnv); base != "" {
		return base
	}
	addr, err := ListenAddr(rt.Config.Service.Addr)
	if err != nil {
		return "http://127.0.0.1:8080"
	}
	return "http://127.0.0.1:" + strconv.Itoa(addr.Port)
}

// migrationsClean is the post-deploy check on the migration records: none of
// this service's migrations stopped half way. The record table is shared by
// the services of a database (mysqlx/migrate.go), so the question is asked of
// this service's record; a table without the service column is another
// tool's (golang-migrate's version and dirty), where any dirty record counts.
// No table: nothing to say.
func migrationsClean(ctx context.Context, db *gorm.DB, service string) error {
	var hasDirty, hasService int
	if err := db.WithContext(ctx).Raw("SELECT COALESCE(SUM(COLUMN_NAME = 'dirty'), 0), COALESCE(SUM(COLUMN_NAME = 'service'), 0) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'schema_migrations'").Row().Scan(&hasDirty, &hasService); err != nil {
		return err
	}
	if hasDirty == 0 {
		return nil
	}
	q, args := "SELECT COALESCE(MAX(dirty), 0) FROM schema_migrations", []any(nil)
	if hasService != 0 {
		q, args = q+" WHERE service = ?", []any{service}
	}
	var dirty int
	if err := db.WithContext(ctx).Raw(q, args...).Row().Scan(&dirty); err != nil {
		return err
	}
	if dirty != 0 {
		return errors.New("schema_migrations is dirty: a migration failed half way")
	}
	return nil
}
