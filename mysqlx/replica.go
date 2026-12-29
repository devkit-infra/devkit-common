package mysqlx

import (
	"context"
	"errors"
	"fmt"
	"net"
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

// readToken is one thing a statement says outside parentheses, quotes and
// comments.
type readToken struct {
	kind byte   // 'w' word, 'g' a parenthesised group, 'q' quoted, ',' ';' or 'o' any other character
	word string // of a word, in lower case
}

// readTokens scans a statement the way MySQL does: quotes with backslash and
// doubled-quote escapes, `--` comments only when a space follows (`1 --1` is
// arithmetic), `#` and `/* */` comments. ok is false for what cannot be judged:
// an unclosed quote, comment or parenthesis, and the executable comments
// (`/*! ... */`, `/*M! ... */`), whose content the server runs.
func readTokens(q string) (toks []readToken, ok bool) {
	depth := 0
	add := func(t readToken) {
		if depth == 0 {
			toks = append(toks, t)
		}
	}
	for i := 0; i < len(q); {
		c := q[i]
		switch {
		case c == ' ' || (c >= '\t' && c <= '\r'):
			i++
		case c == '#', c == '-' && strings.HasPrefix(q[i:], "--") && (i+2 == len(q) || q[i+2] <= ' '):
			n := strings.IndexByte(q[i:], '\n')
			if n < 0 {
				return toks, depth == 0
			}
			i += n + 1
		case c == '/' && strings.HasPrefix(q[i:], "/*"):
			if strings.HasPrefix(q[i:], "/*!") || strings.HasPrefix(q[i:], "/*M!") {
				return nil, false
			}
			n := strings.Index(q[i+2:], "*/")
			if n < 0 {
				return nil, false
			}
			i += 2 + n + 2
		case c == '\'' || c == '"' || c == '`':
			i++
			for closed := false; !closed; {
				if i >= len(q) {
					return nil, false
				}
				switch {
				case q[i] == '\\' && c != '`':
					i += 2
				case q[i] == c && i+1 < len(q) && q[i+1] == c:
					i += 2
				case q[i] == c:
					i++
					closed = true
				default:
					i++
				}
			}
			add(readToken{kind: 'q'})
		case c == '(':
			add(readToken{kind: 'g'})
			depth++
			i++
		case c == ')':
			if depth == 0 {
				return nil, false
			}
			depth--
			i++
		case isReadWordByte(c):
			start := i
			for i < len(q) && isReadWordByte(q[i]) {
				i++
			}
			add(readToken{kind: 'w', word: strings.ToLower(q[start:i])})
		case c == ',' || c == ';':
			add(readToken{kind: c})
			i++
		default:
			add(readToken{kind: 'o'})
			i++
		}
	}
	return toks, depth == 0
}

func isReadWordByte(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 || (c >= '0' && c <= '9') || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
}

// readStatementAllowed accepts the statements a reporting query uses: one
// statement that begins with a reading keyword. The server enforces read-only
// transactions on a replica as well; without a replica (WrapReadOnly) this is
// all there is, so that a write through rt.ReadDB fails on a laptop the way it
// fails where there is a replica. It judges the statement itself, not its
// first word: `WITH ... DELETE` begins with a reading keyword and writes, and
// a comment the server executes can hold a statement in front of a SELECT.
func readStatementAllowed(query string) bool {
	toks, ok := readTokens(query)
	if !ok {
		return false
	}
	for i, t := range toks {
		if t.kind == ';' {
			if i != len(toks)-1 {
				return false // a second statement
			}
			toks = toks[:i]
		}
	}
	if len(toks) == 0 {
		return false
	}
	if toks[0].kind == 'g' {
		return true // (SELECT ...) UNION (SELECT ...)
	}
	if toks[0].kind != 'w' {
		return false
	}
	switch toks[0].word {
	case "select", "show", "describe", "desc", "explain", "table", "values":
		// EXPLAIN ANALYZE of a DELETE or UPDATE changes nothing (MySQL 8.4).
		return true
	case "with":
		return readsAfterWith(toks[1:])
	}
	return false
}

// readsAfterWith reports whether the statement behind a list of common table
// expressions (`[RECURSIVE] name [(columns)] AS (...) [, ...]`) reads.
func readsAfterWith(toks []readToken) bool {
	i := 0
	is := func(kind byte, word string) bool {
		return i < len(toks) && toks[i].kind == kind && (word == "" || toks[i].word == word)
	}
	if is('w', "recursive") {
		i++
	}
	for {
		if !is('w', "") && !is('q', "") {
			return false
		}
		i++
		if is('g', "") && i+1 < len(toks) && toks[i+1].kind == 'w' && toks[i+1].word == "as" {
			i++ // the column list
		}
		if !is('w', "as") {
			return false
		}
		i++
		if !is('g', "") {
			return false
		}
		i++
		if !is(',', "") {
			break
		}
		i++
	}
	return is('g', "") || is('w', "select") || is('w', "table") || is('w', "values")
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
