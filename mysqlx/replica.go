package mysqlx

import (
	"context"
	"errors"
	"fmt"
	"net"
	"regexp"
	"strconv"
	"strings"
	"time"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

// ErrReadOnly is returned when a write is attempted through a read replica.
var ErrReadOnly = errors.New("mysqlx: the read replica is read-only; use the primary database for writes")

func (c Config) validateRead() error {
	addr := strings.TrimSpace(c.ReadAddr)
	if addr == "" {
		return nil
	}
	if err := checkReadAddr(addr); err != nil {
		return err
	}
	if c.ReadMaxOpen < 0 || c.ReadMaxIdle < 0 || c.ReadConnMaxLifetime < 0 {
		return errors.New("mysqlx: mysql.read_max_open, mysql.read_max_idle and mysql.read_conn_max_lifetime must not be negative")
	}
	return nil
}

func checkReadAddr(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	n, perr := strconv.Atoi(port)
	if err != nil || host == "" || perr != nil || n < 1 || n > 65535 || strings.ContainsAny(host, "()/?@ \t\r\n") {
		return fmt.Errorf("mysqlx: mysql.read_addr %q must be host:port", addr)
	}
	return nil
}

// OpenRead opens a separate pool to cfg.ReadAddr. The database, account and
// parameters are those of primary. Every connection of the pool is read-only.
// A failure is returned; the primary is never used instead.
func OpenRead(ctx context.Context, primary Target, cfg Config) (*gorm.DB, error) {
	addr := strings.TrimSpace(cfg.ReadAddr)
	if addr == "" {
		return nil, errors.New("mysqlx: mysql.read_addr is required to open a read replica")
	}
	if err := cfg.validateRead(); err != nil {
		return nil, err
	}
	t := primary
	t.Addr = addr
	var params []string
	for _, p := range strings.Split(strings.TrimSpace(primary.Params), "&") {
		if p == "" {
			continue
		}
		key, _, _ := strings.Cut(p, "=")
		k := strings.ToLower(strings.ReplaceAll(key, "`", ""))
		k = strings.TrimPrefix(k, "@@")
		k = strings.TrimPrefix(k, "session.")
		k = strings.TrimPrefix(k, "local.")
		switch k {
		case "transaction_read_only", "tx_read_only", "rejectreadonly", "multistatements":
			continue
		}
		params = append(params, p)
	}
	params = append(params, "transaction_read_only=1", "rejectReadOnly=false", "multiStatements=false")
	t.Params = strings.Join(params, "&")

	rc := cfg
	rc.MaxOpen = cfg.ReadMaxOpen
	rc.MaxIdle = cfg.ReadMaxIdle
	rc.ConnMaxLifetime = cfg.ReadConnMaxLifetime
	db, err := Open(ctx, t, rc)
	if err != nil {
		return nil, fmt.Errorf("mysqlx: read replica (mysql.read_addr): %w", err)
	}
	if err := guardReadOnly(db); err != nil {
		_ = Close(db)
		return nil, fmt.Errorf("mysqlx: read replica: %w", err)
	}
	sqlDB, err := db.DB()
	if err != nil {
		_ = Close(db)
		return nil, fmt.Errorf("mysqlx: read replica: %w", err)
	}
	var readOnly int
	if err := sqlDB.QueryRowContext(ctx, "SELECT @@session.transaction_read_only").Scan(&readOnly); err != nil || readOnly != 1 {
		_ = Close(db)
		if err == nil {
			err = errors.New("the connection is not read-only")
		}
		return nil, fmt.Errorf("mysqlx: read replica (mysql.read_addr): %w", err)
	}
	return db, nil
}

var readLeading = regexp.MustCompile(`^[\s(]*(?:(?:/\*[^*]*\*+(?:[^/*][^*]*\*+)*/|--[^\n]*(?:\n|$)|#[^\n]*(?:\n|$))[\s(]*)*`)
var readWord = regexp.MustCompile(`^[A-Za-z]+`)

// readStatementAllowed accepts the statements a reporting query uses. The
// server enforces read-only transactions as well; this also refuses statements
// that would change the session back to read-write.
func readStatementAllowed(query string) bool {
	rest := query[len(readLeading.FindString(query)):]
	switch strings.ToLower(readWord.FindString(rest)) {
	case "select", "with", "show", "describe", "desc", "explain", "table", "values":
		return true
	}
	return false
}

// WrapReadOnly returns a read-only GORM handle sharing the underlying *sql.DB
// pool of primary. Writes (Create, Update, Delete, or non-read raw SQL) fail
// with ErrReadOnly so environments without mysql.read_addr enforce the same
// contract as deployments with a read replica.
func WrapReadOnly(primary *gorm.DB) (*gorm.DB, error) {
	if primary == nil {
		return nil, nil
	}
	sqlDB, err := primary.DB()
	if err != nil {
		return nil, fmt.Errorf("mysqlx: read-only handle: %w", err)
	}
	db, err := gorm.Open(mysql.New(mysql.Config{
		Conn:                      sqlDB,
		SkipInitializeWithVersion: true,
	}), &gorm.Config{
		Logger:                 primary.Logger,
		SkipDefaultTransaction: true,
		PrepareStmt:            false,
		NowFunc:                func() time.Time { return time.Now().UTC() },
	})
	if err != nil {
		return nil, fmt.Errorf("mysqlx: read-only handle: %w", err)
	}
	if err := traceStatements(db); err != nil {
		return nil, fmt.Errorf("mysqlx: read-only tracing: %w", err)
	}
	if err := guardReadOnly(db); err != nil {
		return nil, fmt.Errorf("mysqlx: read-only guard: %w", err)
	}
	return db, nil
}

func guardReadOnly(db *gorm.DB) error {
	deny := func(tx *gorm.DB) { tx.AddError(ErrReadOnly) }
	check := func(tx *gorm.DB) {
		if tx.Statement != nil && tx.Statement.SQL.Len() > 0 && !readStatementAllowed(tx.Statement.SQL.String()) {
			tx.AddError(ErrReadOnly)
		}
	}
	cb := db.Callback()
	return errors.Join(
		cb.Create().Before("gorm:before_create").Register("mysqlx:read_only", deny),
		cb.Update().Before("gorm:setup_reflect_value").Register("mysqlx:read_only", deny),
		cb.Delete().Before("gorm:before_delete").Register("mysqlx:read_only", deny),
		cb.Raw().Before("gorm:raw").Register("mysqlx:read_only", check),
		cb.Query().Before("gorm:query").Register("mysqlx:read_only", check),
		cb.Row().Before("gorm:row").Register("mysqlx:read_only", check),
	)
}
