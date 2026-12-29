// Package starrocksx is the read side for reports: a service's handle on
// the StarRocks database `report`, where CDC keeps a copy of the business
// tables (MySQL binlog → Canal → Redpanda → Routine Load, a few seconds
// behind). It is for reports, statistics, back-office lists over large
// ranges and exports, and only for those: it is a copy, eventually
// consistent, so nothing that decides anything (is the balance enough, was
// the bet settled) reads it; that reads MySQL through the service that owns
// the table.
//
// The handle is query only: Query scans a SELECT into a slice of structs,
// QueryRow one row. Every query names the tenant with the `:tenant`
// placeholder (`WHERE tenant_id = :tenant`), which the handle fills with
// this deployment's tenant and refuses to run without; the user is the
// read-only `report` account; a query has a deadline (report.timeout, 30s)
// and a row cap (report.max_rows, 10000: page or aggregate beyond that).
// StarRocks speaks the MySQL protocol, so the driver is the MySQL one.
//
// starrocksx 是报表的读端：服务对 StarRocks `report` 库的句柄，CDC 在那里维护业务表的副本
// （MySQL binlog → Canal → Redpanda → Routine Load，延迟几秒）。只给报表、统计、大范围的后台
// 列表和导出用：它是最终一致的副本，任何要据此做判断的读（余额够不够、注单结没结）都不能用它，
// 那些读走拥有该表的服务查 MySQL。只能查询：Query 把 SELECT 扫进结构体切片，QueryRow 一行。
// 每条查询必须用 `:tenant` 占位符写租户（`WHERE tenant_id = :tenant`），句柄填本部署的租户，
// 没写的拒绝执行；只读账号；有时限（report.timeout，30s）和行数上限（report.max_rows，10000）。
package starrocksx

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	gomysql "github.com/go-sql-driver/mysql"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/devkit-infra/devkit-common/config"
	"github.com/devkit-infra/devkit-common/metricsx"
	"github.com/devkit-infra/devkit-common/tenantx"
	"github.com/devkit-infra/devkit-common/zlog"
)

const tracerName = "github.com/devkit-infra/devkit-common/starrocksx"

// Config is the `report:` section.
type Config struct {
	// Enabled opens the report database as rt.Report. Only the report
	// service turns it on (devkit lint, rule report-only).
	Enabled bool `yaml:"enabled"`
	// Source: "platform" (default) reads addr / db / user / password_env
	// from the starrocks section of infra.yaml in Nacos; "static" uses the
	// fields below (a laptop).
	Source   string `yaml:"source"`
	Addr     string `yaml:"addr"`
	DB       string `yaml:"db"`
	User     string `yaml:"user"`
	Password string `yaml:"password"`
	// Timeout of one query. Default 30s.
	Timeout config.Duration `yaml:"timeout"`
	// MaxRows a Query may return; more is an error (page it, or aggregate).
	// Default 10000.
	MaxRows int `yaml:"max_rows"`
	// MaxOpenConns to the FE. Default 8: reports are few and heavy.
	MaxOpenConns int `yaml:"max_open_conns"`
}

const (
	SourceStatic   = "static"
	SourcePlatform = "platform"
)

// SourceName is source or its default, platform.
func (c Config) SourceName() string { return cmp.Or(strings.TrimSpace(c.Source), SourcePlatform) }

// Validate checks the section.
func (c Config) Validate() error {
	switch c.SourceName() {
	case SourceStatic:
		if c.Addr == "" || c.DB == "" || c.User == "" {
			return errors.New("report.source static needs report.addr, report.db and report.user")
		}
	case SourcePlatform:
	default:
		return fmt.Errorf("report.source %q: static or platform", c.Source)
	}
	return nil
}

func (c Config) timeout() time.Duration { return c.Timeout.Or(30 * time.Second) }
func (c Config) maxRows() int {
	if c.MaxRows <= 0 {
		return 10000
	}
	return c.MaxRows
}
func (c Config) maxOpen() int {
	if c.MaxOpenConns <= 0 {
		return 8
	}
	return c.MaxOpenConns
}

// Target is where the report database is.
type Target struct {
	Addr, DB, User, Password string
}

// Static is the target of a static configuration.
func (c Config) Static() Target {
	return Target{Addr: c.Addr, DB: c.DB, User: c.User, Password: c.Password}
}

// Client is the report database handle.
type Client struct {
	db      *sql.DB
	tenant  string
	timeout time.Duration
	maxRows int
	dbName  string
	// perRequest: `:tenant` is the tenant of the query's ctx (tenant.mode request).
	perRequest bool
}

// Open connects (MySQL protocol), pings, and returns the handle bound to
// tenant: what `:tenant` becomes in every query.
func Open(ctx context.Context, t Target, cfg Config, tenant string) (*Client, error) {
	if tenant == "" {
		return nil, errors.New("starrocksx: the tenant is required (TENANT_CODE): every report query is filtered by it")
	}
	return open(ctx, t, cfg, tenant)
}

// OpenPerRequest is Open for a deployment that serves several tenants
// (tenant.mode request): the handle is bound to no tenant, `:tenant` is the
// tenant of each query's ctx (tenantx.ID), and a query whose ctx names none
// is refused (ErrNoRequestTenant).
func OpenPerRequest(ctx context.Context, t Target, cfg Config) (*Client, error) {
	c, err := open(ctx, t, cfg, "")
	if err != nil {
		return nil, err
	}
	c.perRequest = true
	return c, nil
}

func open(ctx context.Context, t Target, cfg Config, tenant string) (*Client, error) {
	if t.Addr == "" || t.DB == "" || t.User == "" {
		return nil, fmt.Errorf("starrocksx: target is incomplete: addr=%q db=%q user=%q", t.Addr, t.DB, t.User)
	}
	mc := gomysql.NewConfig()
	mc.User, mc.Passwd, mc.Net, mc.Addr, mc.DBName = t.User, t.Password, "tcp", t.Addr, t.DB
	mc.ParseTime = true
	// Placeholders are filled in on the client. StarRocks' server-side
	// prepared statements do not accept a parameter as LIMIT / OFFSET (nor in
	// a few other places); interpolated, `LIMIT ? OFFSET ?` is plain SQL.
	mc.InterpolateParams = true
	mc.Timeout = 5 * time.Second
	mc.ReadTimeout = cfg.timeout() + 5*time.Second
	conn, err := gomysql.NewConnector(mc)
	if err != nil {
		return nil, fmt.Errorf("starrocksx: %w", err)
	}
	db := sql.OpenDB(conn)
	db.SetMaxOpenConns(cfg.maxOpen())
	db.SetMaxIdleConns(2)
	db.SetConnMaxLifetime(30 * time.Minute)
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := db.PingContext(pctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("starrocksx: ping %s/%s: %w (is StarRocks up, is the report account right?)", t.Addr, t.DB, err)
	}
	return &Client{db: db, tenant: tenant, timeout: cfg.timeout(), maxRows: cfg.maxRows(), dbName: t.DB}, nil
}

// Close closes the pool.
func (c *Client) Close() error { return c.db.Close() }

// Tenant is the value `:tenant` stands for in a deployment that is one
// tenant's; "" for a handle of OpenPerRequest, where it is the tenant of each
// query's ctx.
func (c *Client) Tenant() string { return c.tenant }

// ErrNoRequestTenant: every request names its tenant (tenant.mode request)
// and this query's ctx names none: a report for nobody would be a report over
// everybody.
var ErrNoRequestTenant = errors.New("starrocksx: no tenant: with tenant.mode request `:tenant` is the tenant of the request (tenantx.With)")

// tenantOf is what `:tenant` becomes for a query made with ctx.
func (c *Client) tenantOf(ctx context.Context) (string, error) {
	if !c.perRequest {
		return c.tenant, nil
	}
	if id := tenantx.ID(ctx); id != "" {
		return id, nil
	}
	return "", ErrNoRequestTenant
}

// ErrNoTenant: the query does not name the tenant.
var ErrNoTenant = errors.New("starrocksx: the query has no `tenant_id = :tenant`: every report query is filtered by the tenant")

// ErrNotReadOnly: the statement is not a SELECT.
var ErrNotReadOnly = errors.New("starrocksx: only SELECT (or WITH ... SELECT) runs on the report database")

// ErrTooManyRows: the result exceeds report.max_rows.
var ErrTooManyRows = errors.New("starrocksx: too many rows: page the query (LIMIT/OFFSET) or aggregate")

type tokenKind uint8

const (
	tokWord tokenKind = iota + 1
	tokSymbol
	tokLiteral
)

type sqlToken struct {
	kind  tokenKind
	text  string
	depth int
}

// prepare scans the statement (aware of single/double/backtick quotes,
// backslash and doubled-quote escapes, and -- / # / /* */ comments), verifies
// it is a single read-only SELECT (or WITH ... SELECT), and rewrites each
// `:tenant` outside strings and comments into `?` with the deployment's tenant
// inserted at the matching argument position.
func (c *Client) prepare(query string, args []any) (string, []any, error) {
	return c.prepareFor(c.tenant, query, args)
}

// prepareFor is prepare with the tenant `:tenant` stands for.
func (c *Client) prepareFor(tenant, query string, args []any) (string, []any, error) {
	var sb strings.Builder
	sb.Grow(len(query))
	out := make([]any, 0, len(args)+2)
	ai := 0
	tenants := 0

	var tokens []sqlToken
	depth := 0
	afterSemi := false

	for i := 0; i < len(query); {
		ch := query[i]

		if ch == ' ' || ch == '\t' || ch == '\n' || ch == '\r' {
			sb.WriteByte(ch)
			i++
			continue
		}

		// Line comments: -- ... \n and # ... \n. Stripped so any `?` or
		// `:tenant` inside a comment neither consumes arguments nor confuses
		// client-side parameter interpolation.
		if ch == '#' || (ch == '-' && i+1 < len(query) && query[i+1] == '-') {
			for i < len(query) && query[i] != '\n' {
				i++
			}
			continue
		}

		// Block comments: /* ... */.
		if ch == '/' && i+1 < len(query) && query[i+1] == '*' {
			end := strings.Index(query[i+2:], "*/")
			if end < 0 {
				return "", nil, fmt.Errorf("%w: unclosed block comment", ErrNotReadOnly)
			}
			sb.WriteByte(' ')
			i += 2 + end + 2
			continue
		}

		if afterSemi {
			return "", nil, fmt.Errorf("%w: multiple statements are not allowed", ErrNotReadOnly)
		}

		// Quoted string literals ('...', "...") and quoted identifiers (`...`).
		if ch == '\'' || ch == '"' || ch == '`' {
			quote := ch
			sb.WriteByte(ch)
			i++
			closed := false
			for i < len(query) {
				b := query[i]
				if (quote == '\'' || quote == '"') && b == '\\' {
					if i+1 >= len(query) {
						return "", nil, fmt.Errorf("%w: unclosed string literal", ErrNotReadOnly)
					}
					sb.WriteByte(b)
					sb.WriteByte(query[i+1])
					i += 2
					continue
				}
				if b == quote {
					sb.WriteByte(b)
					i++
					if i < len(query) && query[i] == quote {
						sb.WriteByte(query[i])
						i++
						continue
					}
					closed = true
					break
				}
				sb.WriteByte(b)
				i++
			}
			if !closed {
				return "", nil, fmt.Errorf("%w: unclosed quoted literal", ErrNotReadOnly)
			}
			tokens = append(tokens, sqlToken{kind: tokLiteral, depth: depth})
			continue
		}

		if ch == ';' {
			afterSemi = true
			sb.WriteByte(ch)
			i++
			continue
		}

		if ch == '?' {
			if ai >= len(args) {
				return "", nil, fmt.Errorf("starrocksx: the query has more ? than arguments (%d)", len(args))
			}
			out = append(out, args[ai])
			ai++
			sb.WriteByte('?')
			i++
			tokens = append(tokens, sqlToken{kind: tokSymbol, text: "?", depth: depth})
			continue
		}

		if ch == ':' {
			if strings.HasPrefix(query[i:], ":tenant") && (i+7 == len(query) || !isWord(query[i+7])) && (i == 0 || query[i-1] != ':') {
				out = append(out, tenant)
				tenants++
				sb.WriteByte('?')
				i += 7
				tokens = append(tokens, sqlToken{kind: tokSymbol, text: "?", depth: depth})
				continue
			}
			sb.WriteByte(ch)
			i++
			tokens = append(tokens, sqlToken{kind: tokSymbol, text: ":", depth: depth})
			continue
		}

		switch ch {
		case '(':
			tokens = append(tokens, sqlToken{kind: tokSymbol, text: "(", depth: depth})
			depth++
			sb.WriteByte(ch)
			i++
			continue
		case ')':
			if depth == 0 {
				return "", nil, fmt.Errorf("%w: unexpected ')'", ErrNotReadOnly)
			}
			depth--
			tokens = append(tokens, sqlToken{kind: tokSymbol, text: ")", depth: depth})
			sb.WriteByte(ch)
			i++
			continue
		case ',':
			tokens = append(tokens, sqlToken{kind: tokSymbol, text: ",", depth: depth})
			sb.WriteByte(ch)
			i++
			continue
		}

		if isWord(ch) {
			start := i
			for i < len(query) && isWord(query[i]) {
				i++
			}
			w := query[start:i]
			sb.WriteString(w)
			tokens = append(tokens, sqlToken{kind: tokWord, text: strings.ToUpper(w), depth: depth})
			continue
		}

		sb.WriteByte(ch)
		i++
	}

	if depth != 0 || !isReadOnlySelect(tokens) {
		return "", nil, ErrNotReadOnly
	}
	if tenants == 0 {
		return "", nil, ErrNoTenant
	}
	if ai != len(args) {
		return "", nil, fmt.Errorf("starrocksx: the query has %d ? but %d arguments", ai, len(args))
	}
	return sb.String(), out, nil
}

func isReadOnlySelect(tokens []sqlToken) bool {
	if len(tokens) == 0 {
		return false
	}
	for i, tok := range tokens {
		if tok.kind != tokWord {
			continue
		}
		if tok.text == "INTO" && i+1 < len(tokens) && tokens[i+1].kind == tokWord &&
			(tokens[i+1].text == "OUTFILE" || tokens[i+1].text == "DUMPFILE") {
			return false
		}
		if tok.depth == 0 {
			switch tok.text {
			case "INSERT", "UPDATE", "DELETE", "REPLACE", "DROP", "ALTER", "TRUNCATE",
				"CREATE", "RENAME", "GRANT", "REVOKE", "CALL", "LOAD", "SET", "USE", "HANDLER", "DO":
				return false
			}
		}
	}

	i := 0
	for i < len(tokens) && tokens[i].kind == tokSymbol && tokens[i].text == "(" {
		i++
	}
	if i >= len(tokens) || tokens[i].kind != tokWord {
		return false
	}
	switch tokens[i].text {
	case "SELECT":
		return true
	case "WITH":
		baseDepth := tokens[i].depth
		// Walk top-level CTE definitions: after each `AS ( ... )`, a comma
		// continues to the next CTE; otherwise the main query must begin with SELECT.
		for j := i + 1; j < len(tokens); j++ {
			if tokens[j].depth != baseDepth {
				continue
			}
			if tokens[j].kind == tokWord && tokens[j].text == "AS" {
				// Advance past the CTE body `(...)` at baseDepth.
				k := j + 1
				if k >= len(tokens) || tokens[k].kind != tokSymbol || tokens[k].text != "(" {
					return false
				}
				for k++; k < len(tokens); k++ {
					if tokens[k].depth == baseDepth && tokens[k].kind == tokSymbol && tokens[k].text == ")" {
						break
					}
				}
				if k >= len(tokens) {
					return false
				}
				next := k + 1
				if next < len(tokens) && tokens[next].depth == baseDepth && tokens[next].kind == tokSymbol && tokens[next].text == "," {
					j = next
					continue
				}
				for next < len(tokens) && tokens[next].kind == tokSymbol && tokens[next].text == "(" {
					next++
				}
				return next < len(tokens) && tokens[next].kind == tokWord && tokens[next].text == "SELECT"
			}
		}
		return false
	default:
		return false
	}
}

func isWord(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// Query runs a SELECT and scans the rows into dest, a pointer to a slice
// of structs (columns matched to fields by `db:"col"` tags or the
// snake_case of the field name) or of scalars (one column).
//
//	var rows []struct{ Status int `db:"status"`; N int64 `db:"n"` }
//	err := rt.Report.Query(ctx, &rows, "SELECT status, COUNT(*) AS n FROM member WHERE tenant_id = :tenant GROUP BY status")
func (c *Client) Query(ctx context.Context, dest any, query string, args ...any) error {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.Elem().Kind() != reflect.Slice {
		return errors.New("starrocksx: Query scans into a pointer to a slice")
	}
	tenant, err := c.tenantOf(ctx)
	if err != nil {
		return err
	}
	q, a, err := c.prepareFor(tenant, query, args)
	if err != nil {
		return err
	}
	ctx, span := otel.Tracer(tracerName).Start(ctx, "report.query", trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system", "starrocks"), attribute.String("db.name", c.dbName), attribute.String("db.statement", clip(q, 500))))
	defer span.End()
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	start := time.Now()
	rows, err := c.db.QueryContext(ctx, q, a...)
	if err != nil {
		return c.fail(ctx, span, start, q, err)
	}
	defer rows.Close()
	n, err := scanRows(rows, rv.Elem(), c.maxRows)
	if err != nil {
		return c.fail(ctx, span, start, q, err)
	}
	metricsx.ReportQueries.WithLabelValues("ok").Inc()
	metricsx.ReportQueryDuration.Observe(time.Since(start).Seconds())
	zlog.Ctx(ctx).Debug("report query", zlog.Str("sql", clip(q, 300)), zlog.Int("rows", n), zlog.Dur("latency", time.Since(start)))
	return nil
}

// QueryRow runs a SELECT expected to return one row and scans it into
// dest, a pointer to a struct or to a scalar. No row is sql.ErrNoRows.
func (c *Client) QueryRow(ctx context.Context, dest any, query string, args ...any) error {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer {
		return errors.New("starrocksx: QueryRow scans into a pointer")
	}
	slice := reflect.New(reflect.SliceOf(rv.Elem().Type()))
	if err := c.Query(ctx, slice.Interface(), query, args...); err != nil {
		return err
	}
	if slice.Elem().Len() == 0 {
		return sql.ErrNoRows
	}
	rv.Elem().Set(slice.Elem().Index(0))
	return nil
}

func (c *Client) fail(ctx context.Context, span trace.Span, start time.Time, q string, err error) error {
	span.RecordError(err)
	span.SetStatus(codes.Error, err.Error())
	metricsx.ReportQueries.WithLabelValues("error").Inc()
	zlog.Ctx(ctx).Error("report query failed", zlog.Str("sql", clip(q, 300)), zlog.Dur("latency", time.Since(start)), zlog.Err(err))
	return fmt.Errorf("starrocksx: %w", err)
}

// scanRows appends each row to the slice; structs by column name, scalars
// by position.
func scanRows(rows *sql.Rows, slice reflect.Value, maxRows int) (int, error) {
	cols, err := rows.Columns()
	if err != nil {
		return 0, err
	}
	elem := slice.Type().Elem()
	isStruct := elem.Kind() == reflect.Struct && elem != reflect.TypeOf(time.Time{})
	var fieldIdx [][]int
	if isStruct {
		fieldIdx = make([][]int, len(cols))
		byName := map[string][]int{}
		var walk func(t reflect.Type, prefix []int)
		walk = func(t reflect.Type, prefix []int) {
			for i := 0; i < t.NumField(); i++ {
				f := t.Field(i)
				if !f.IsExported() {
					continue
				}
				idx := append(append([]int{}, prefix...), i)
				if f.Anonymous && f.Type.Kind() == reflect.Struct {
					walk(f.Type, idx)
					continue
				}
				name := f.Tag.Get("db")
				if name == "" {
					name = snake(f.Name)
				}
				if name == "-" {
					continue
				}
				byName[strings.ToLower(name)] = idx
			}
		}
		walk(elem, nil)
		for i, col := range cols {
			idx, ok := byName[strings.ToLower(col)]
			if !ok {
				return 0, fmt.Errorf("column %q has no field in %s (tag it `db:\"%s\"`)", col, elem, col)
			}
			fieldIdx[i] = idx
		}
	} else if len(cols) != 1 {
		return 0, fmt.Errorf("%d columns into a slice of %s: scan into structs", len(cols), elem)
	}
	n := 0
	for rows.Next() {
		if n >= maxRows {
			return n, ErrTooManyRows
		}
		item := reflect.New(elem).Elem()
		targets := make([]any, len(cols))
		if isStruct {
			for i := range cols {
				targets[i] = item.FieldByIndex(fieldIdx[i]).Addr().Interface()
			}
		} else {
			targets[0] = item.Addr().Interface()
		}
		if err := rows.Scan(targets...); err != nil {
			return n, err
		}
		slice.Set(reflect.Append(slice, item))
		n++
	}
	return n, rows.Err()
}

func snake(s string) string {
	var sb strings.Builder
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 && (s[i-1] < 'A' || s[i-1] > 'Z') {
				sb.WriteByte('_')
			}
			r += 'a' - 'A'
		}
		sb.WriteRune(r)
	}
	return sb.String()
}

func clip(s string, n int) string {
	if len(s) > n {
		return s[:n] + "…"
	}
	return s
}
