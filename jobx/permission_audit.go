package jobx

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	driver "github.com/go-sql-driver/mysql"
)

var (
	// ErrPermissionAudit means the audit could not prove that every configured
	// table is inaccessible to the service.
	ErrPermissionAudit = errors.New("jobx: cross-database permission audit failed")
)

// DatabaseTable names a table in a database that belongs to another service.
type DatabaseTable struct {
	Database string `json:"database"`
	Table    string `json:"table"`
}

// PermissionAudit checks that the service's own MySQL account cannot read
// tables of other databases. Only an explicit MySQL permission denial passes.
type PermissionAudit struct {
	// DB returns the primary connection opened with the service's own
	// credentials. It is called when the job runs; the job does not close it.
	DB func(ctx context.Context) (*sql.DB, error)
	// Targets are the tables to probe. An empty list fails the job.
	Targets []DatabaseTable
	// Alert is optional and is called once when the audit fails.
	Alert func(ctx context.Context, err error) error
}

var mysqlIdentifier = regexp.MustCompile(`^[A-Za-z0-9_$-]{1,64}$`)

// Job returns the daily permission audit job.
func (a PermissionAudit) Job() Job {
	a.Targets = append([]DatabaseTable(nil), a.Targets...)
	return Job{
		Name:        "permission-audit",
		Schedule:    "0 2 * * *",
		Timeout:     5 * time.Minute,
		Description: "check that the service cannot read other databases",
		Run:         a.Run,
	}
}

// Run probes every target and joins the failures. A successful read, even of
// an empty table, is a failure.
func (a PermissionAudit) Run(ctx context.Context) error {
	err := a.run(ctx)
	if err != nil {
		err = fmt.Errorf("%w: %w", ErrPermissionAudit, err)
		if a.Alert != nil {
			alertCtx, cancel := alertContext(ctx)
			defer cancel()
			if aerr := a.Alert(alertCtx, err); aerr != nil {
				err = errors.Join(err, fmt.Errorf("jobx: permission audit alert: %w", aerr))
			}
		}
	}
	return err
}

func (a PermissionAudit) run(ctx context.Context) error {
	if a.DB == nil {
		return errors.New("no database callback")
	}
	if len(a.Targets) == 0 {
		return errors.New("no tables configured")
	}
	for _, t := range a.Targets {
		if !mysqlIdentifier.MatchString(t.Database) || !mysqlIdentifier.MatchString(t.Table) {
			return fmt.Errorf("invalid table %q.%q: use 1 to 64 letters, digits, _, $ or -", t.Database, t.Table)
		}
	}
	db, err := a.DB(ctx)
	if err != nil {
		return fmt.Errorf("database: %w", err)
	}
	if db == nil {
		return errors.New("database is not enabled")
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close()

	var current sql.NullString
	if err := conn.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&current); err != nil {
		return fmt.Errorf("current database: %w", err)
	}
	if !current.Valid || current.String == "" {
		return errors.New("the connection has no current database")
	}

	var errs []error
	for _, t := range a.Targets {
		if err := ctx.Err(); err != nil {
			errs = append(errs, err)
			break
		}
		name := t.Database + "." + t.Table
		if strings.EqualFold(t.Database, current.String) {
			errs = append(errs, fmt.Errorf("%s is in the service's own database", name))
			continue
		}
		// SELECT 1 needs access to any column, so a column-level grant is
		// detected too, and no column value is returned.
		q := "SELECT 1 FROM `" + t.Database + "`.`" + t.Table + "` LIMIT 1"
		rows, err := conn.QueryContext(ctx, q)
		if err == nil {
			err = rows.Err()
			closeErr := rows.Close()
			if err == nil {
				err = closeErr
			}
			if err == nil {
				errs = append(errs, fmt.Errorf("%s is readable by this service", name))
				continue
			}
		}
		if !permissionDenied(err) {
			errs = append(errs, fmt.Errorf("%s: expected MySQL to deny access: %w", name, err))
		}
	}
	if err := ctx.Err(); err != nil {
		errs = append(errs, err)
	}
	return errors.Join(errs...)
}

// permissionDenied recognises MySQL's database (1044), table (1142) and
// column (1143) access errors. Other errors, including unknown databases and
// missing tables, do not prove isolation.
func permissionDenied(err error) bool {
	var me *driver.MySQLError
	if !errors.As(err, &me) {
		return false
	}
	switch me.Number {
	case 1044, 1142, 1143:
		return true
	}
	return false
}

// alertContext lets an alert be delivered when the job itself timed out.
func alertContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx.Err() != nil {
		return context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	}
	return context.WithCancel(ctx)
}
